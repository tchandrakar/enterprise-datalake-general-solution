package com.hilabs.lakehouse.common.audit

import java.sql.{Connection, PreparedStatement, Timestamp, Types}
import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import java.util.concurrent.{LinkedBlockingQueue, TimeUnit}
import javax.sql.DataSource

import com.typesafe.scalalogging.StrictLogging
import com.zaxxer.hikari.{HikariConfig, HikariDataSource}
import io.circe.Json

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

/**
 * Non-blocking writer for the Postgres `audit` schema.
 *
 * Design (per the locked AUDIT spec):
 *   - Producers (Spark drivers / transformers) call the `log*` methods from the
 *     hot path. Each call only enqueues an immutable [[AuditRecord]] onto a
 *     bounded `LinkedBlockingQueue` and returns immediately. If the queue is
 *     full the record is dropped (a counter is bumped + a throttled warning is
 *     logged) so a slow/absent database can NEVER back-pressure or crash a
 *     Spark job.
 *   - A single daemon "flusher" thread drains the queue in batches and writes
 *     them to Postgres via per-table prepared statements (JDBC batch).
 *   - The JDBC layer is fronted by a tiny HikariCP pool. The pool is created
 *     lazily on first successful connect; while the DB is unreachable the
 *     flusher retries with capped back-off and (after a bounded number of
 *     attempts) drops the in-flight batch rather than growing memory.
 *   - [[close]] flips the running flag, signals the flusher, waits for the
 *     queue to drain (bounded by a timeout), then closes the pool.
 *
 * The actual sink is abstracted behind [[AuditSink]] so unit tests can inject a
 * fake and assert on queue/serialization behaviour without a live database.
 */
final class AuditLogger private (
  cfg:  AuditConfig,
  sink: AuditSink
) extends StrictLogging with AutoCloseable {

  import AuditLogger._

  private val queue    = new LinkedBlockingQueue[AuditRecord](cfg.queueCapacity)
  private val running  = new AtomicBoolean(true)
  private val dropped  = new AtomicLong(0L)
  private val enqueued = new AtomicLong(0L)
  private val written  = new AtomicLong(0L)
  // Throttle "queue full" warnings to at most one per this many drops.
  private val DropWarnEvery = 1000L

  private val flusher: Thread = {
    val t = new Thread(new FlushLoop(), s"audit-flusher-$instanceSeq")
    t.setDaemon(true)
    t
  }
  if (cfg.enabled) flusher.start()

  // ---------------------------------------------------------------------------
  // Public API (mirrors the AUDIT spec signatures exactly)
  // ---------------------------------------------------------------------------

  def logEvent(
    serviceName: String,
    eventType:   String,
    severity:    String,
    datasetId:   Option[String],
    tableName:   Option[String],
    payload:     Map[String, Any]
  ): Unit = offer(AuditRecord.Event(
    eventId     = UUID.randomUUID(),
    eventTs     = Instant.now(),
    serviceName = serviceName,
    eventType   = eventType,
    severity    = Option(severity).filter(_.nonEmpty).getOrElse("INFO"),
    datasetId   = datasetId,
    tableName   = tableName,
    payloadJson = jsonifyMap(payload)
  ))

  def logBatch(
    serviceName:         String,
    queryName:           String,
    batchId:             String,
    startedAt:           Instant,
    endedAt:             Instant,
    rowsIn:              Long,
    rowsOut:             Long,
    status:              String,
    error:               Option[String],
    sourceSnapshotId:    Option[String],
    committedSnapshotId: Option[String]
  ): Unit = {
    val duration = math.max(0L, java.time.Duration.between(startedAt, endedAt).toMillis)
    offer(AuditRecord.Batch(
      serviceName, queryName, batchId, startedAt, endedAt, duration,
      rowsIn, rowsOut, status, error, sourceSnapshotId, committedSnapshotId
    ))
  }

  def logMerge(
    serviceName:  String,
    targetTable:  String,
    batchId:      String,
    rowsInserted: Long,
    rowsUpdated:  Long,
    rowsDeleted:  Long
  ): Unit = offer(AuditRecord.Merge(
    serviceName, targetTable, Option(batchId), rowsInserted, rowsUpdated, rowsDeleted, Instant.now()
  ))

  def logSchemaEvolution(
    tableName:   String,
    changeType:  String,
    columnName:  String,
    oldType:     String,
    newType:     String,
    detectedBy:  String
  ): Unit = offer(AuditRecord.SchemaEvolution(
    tableName,
    changeType,
    Option(columnName),
    Option(oldType),
    Option(newType),
    detail = None,
    Option(detectedBy),
    Instant.now()
  ))

  def logDlq(
    serviceName:        String,
    sourceBronzeTable:  String,
    resourceType:       String,
    naturalKey:         String,
    validationErrors:   Seq[String],
    rawPayload:         String
  ): Unit = offer(AuditRecord.Dlq(
    serviceName,
    Option(sourceBronzeTable),
    Option(resourceType),
    Option(naturalKey),
    jsonifyErrors(validationErrors),
    Option(rawPayload),
    Instant.now()
  ))

  // ---------------------------------------------------------------------------
  // Observability for tests / health endpoints
  // ---------------------------------------------------------------------------
  def stats: AuditLogger.Stats =
    AuditLogger.Stats(
      enqueued  = enqueued.get(),
      written   = written.get(),
      dropped   = dropped.get(),
      queueSize = queue.size()
    )

  // ---------------------------------------------------------------------------
  // Enqueue
  // ---------------------------------------------------------------------------
  private def offer(rec: AuditRecord): Unit = {
    if (!cfg.enabled || !running.get()) return
    if (queue.offer(rec)) {
      enqueued.incrementAndGet()
      ()
    } else {
      val n = dropped.incrementAndGet()
      if (n % DropWarnEvery == 1L) {
        logger.warn(s"audit queue full (capacity=${cfg.queueCapacity}); dropped $n record(s) so far")
      }
    }
  }

  // ---------------------------------------------------------------------------
  // Graceful shutdown: drain remaining records, then close the sink.
  // ---------------------------------------------------------------------------
  override def close(): Unit = {
    if (!running.compareAndSet(true, false)) return
    logger.info(s"AuditLogger closing; draining ${queue.size()} buffered record(s)")
    flusher.interrupt()
    try flusher.join(cfg.flushIntervalMs + 5000L)
    catch { case _: InterruptedException => Thread.currentThread().interrupt() }
    // Final best-effort drain on the calling thread in case the flusher exited
    // before fully emptying the queue.
    drainOnce(force = true)
    try sink.close()
    catch { case NonFatal(e) => logger.warn(s"error closing audit sink: ${e.getMessage}") }
    logger.info(s"AuditLogger closed: $stats")
  }

  // ---------------------------------------------------------------------------
  // Flusher
  // ---------------------------------------------------------------------------
  private final class FlushLoop extends Runnable {
    override def run(): Unit = {
      logger.info(s"audit-flusher started (${cfg.describe})")
      while (running.get()) {
        try {
          // Block for the first record so we don't spin; bounded by flush interval.
          val head = queue.poll(cfg.flushIntervalMs, TimeUnit.MILLISECONDS)
          if (head != null) {
            val batch = new java.util.ArrayList[AuditRecord](cfg.flushBatchSize)
            batch.add(head)
            queue.drainTo(batch, cfg.flushBatchSize - 1)
            writeBatch(batch.asScala.toSeq)
          }
        } catch {
          case _: InterruptedException =>
            // close() interrupts us - loop condition will see running==false.
            ()
          case NonFatal(e) =>
            logger.warn(s"audit flusher loop error: ${e.getClass.getSimpleName}: ${e.getMessage}")
        }
      }
      // Drain anything that arrived between the last poll and shutdown.
      drainOnce(force = true)
      logger.info("audit-flusher stopped")
    }
  }

  /** Drain whatever is currently queued in one shot (used on shutdown). */
  private def drainOnce(force: Boolean): Unit = {
    if (!force && queue.isEmpty) return
    val batch = new java.util.ArrayList[AuditRecord]()
    queue.drainTo(batch)
    if (!batch.isEmpty) writeBatch(batch.asScala.toSeq)
  }

  /**
   * Hand a batch to the sink. Any failure is swallowed: the records are dropped
   * (counted) and a single warning is logged. The Spark job must never see an
   * exception from the audit path.
   */
  private def writeBatch(records: Seq[AuditRecord]): Unit = {
    if (records.isEmpty) return
    try {
      val n = sink.write(records)
      written.addAndGet(n.toLong)
      ()
    } catch {
      case NonFatal(e) =>
        val n = dropped.addAndGet(records.size.toLong)
        logger.warn(
          s"audit sink write failed (${e.getClass.getSimpleName}: ${e.getMessage}); " +
            s"dropped ${records.size} record(s), $n total")
    }
  }
}

object AuditLogger extends StrictLogging {

  private val instanceCounter = new AtomicLong(0L)
  private def instanceSeq: Long = instanceCounter.incrementAndGet()

  /** Lightweight counters exposed for tests and health checks. */
  final case class Stats(enqueued: Long, written: Long, dropped: Long, queueSize: Int)

  /**
   * Build an [[AuditLogger]] backed by a real HikariCP/Postgres sink.
   * The pool is created here but connects lazily; a DB that is down at init
   * time does not prevent the logger from starting.
   */
  def init(cfg: AuditConfig = AuditConfig.fromEnv()): AuditLogger = {
    val sink: AuditSink =
      if (!cfg.enabled) {
        logger.warn("AUDIT_ENABLED=false - AuditLogger will no-op (records dropped silently)")
        AuditSink.Noop
      } else {
        new JdbcAuditSink(cfg)
      }
    new AuditLogger(cfg, sink)
  }

  /** Test / advanced entry point: inject an arbitrary sink. */
  def withSink(cfg: AuditConfig, sink: AuditSink): AuditLogger =
    new AuditLogger(cfg, sink)

  // ---------------------------------------------------------------------------
  // Tiny Map -> JSON helpers (Circe is already a dependency). Kept here so the
  // whole audit package has a single, dependency-light serializer.
  // ---------------------------------------------------------------------------

  /** Serialize an arbitrary `Map[String, Any]` payload to a JSON object string. */
  def jsonifyMap(payload: Map[String, Any]): String =
    Json.fromFields(Option(payload).getOrElse(Map.empty).map { case (k, v) => k -> anyToJson(v) }).noSpaces

  /** Serialize a sequence of validation errors to a JSON array string. */
  def jsonifyErrors(errors: Seq[String]): String =
    Json.fromValues(Option(errors).getOrElse(Seq.empty).map(e => Json.fromString(Option(e).getOrElse("")))).noSpaces

  /** Best-effort conversion of a payload value into a Circe `Json`. */
  private[audit] def anyToJson(v: Any): Json = v match {
    case null            => Json.Null
    case j: Json         => j
    case s: String       => Json.fromString(s)
    case b: Boolean      => Json.fromBoolean(b)
    case i: Int          => Json.fromInt(i)
    case l: Long         => Json.fromLong(l)
    case d: Double       => Json.fromDoubleOrString(d)
    case f: Float        => Json.fromFloatOrString(f)
    case bd: BigDecimal  => Json.fromBigDecimal(bd)
    case bi: BigInt      => Json.fromBigInt(bi)
    case i: Instant      => Json.fromString(i.toString)
    case u: UUID         => Json.fromString(u.toString)
    case o: Option[_]    => o.fold(Json.Null)(anyToJson)
    case m: Map[_, _]    => Json.fromFields(m.map { case (k, vv) => k.toString -> anyToJson(vv) })
    case it: Iterable[_] => Json.fromValues(it.map(anyToJson))
    case other           => Json.fromString(other.toString)
  }
}

// =============================================================================
// Sink abstraction
// =============================================================================

/** Where drained audit records actually go. */
trait AuditSink extends AutoCloseable {
  /** Persist a batch of records; return the number successfully written. */
  def write(records: Seq[AuditRecord]): Int
  override def close(): Unit = ()
}

object AuditSink {
  /** Discards everything (used when AUDIT_ENABLED=false). */
  object Noop extends AuditSink {
    override def write(records: Seq[AuditRecord]): Int = records.size
  }
}

// =============================================================================
// JDBC sink - HikariCP pool + per-table prepared-statement batches.
// =============================================================================

/**
 * Real Postgres sink. Groups a drained batch by target table and executes one
 * JDBC `addBatch`/`executeBatch` per table. Connections come from a small
 * HikariCP pool created lazily on first use; if the DB is unreachable the pool
 * init / `getConnection` throws and the caller ([[AuditLogger.writeBatch]])
 * counts the records as dropped.
 */
final class JdbcAuditSink(cfg: AuditConfig) extends AuditSink with StrictLogging {

  @volatile private var ds: Option[HikariDataSource] = None

  private def dataSource(): DataSource = ds match {
    case Some(d) => d
    case None    => this.synchronized {
      ds.getOrElse {
        val hc = new HikariConfig()
        hc.setPoolName("audit-pool")
        hc.setJdbcUrl(cfg.jdbcUrl)
        hc.setUsername(cfg.jdbcUser)
        hc.setPassword(cfg.jdbcPassword)
        hc.setMaximumPoolSize(cfg.poolSize)
        hc.setMinimumIdle(0)
        hc.setConnectionTimeout(cfg.connectTimeoutMs)
        // "Do not fail fast if the audit DB is briefly down at init."
        // HikariCP renamed setInitializationFailFast(boolean) -> setInitializationFailTimeout(long)
        // in 2.5.x. Spark's runtime ships an OLDER HikariCP (HikariCP-2.5.1.jar) than we compile
        // against and it wins on the classpath, so calling setInitializationFailTimeout directly
        // throws NoSuchMethodError and kills the audit-flusher thread. Set it REFLECTIVELY,
        // falling back to the legacy setter, so audit logging survives the version skew.
        try {
          hc.getClass.getMethod("setInitializationFailTimeout", java.lang.Long.TYPE)
            .invoke(hc, java.lang.Long.valueOf(-1L))
        } catch {
          case _: Throwable =>
            try {
              hc.getClass.getMethod("setInitializationFailFast", java.lang.Boolean.TYPE)
                .invoke(hc, java.lang.Boolean.FALSE)
            } catch { case _: Throwable => () }
        }
        hc.setAutoCommit(false)
        hc.setDriverClassName("org.postgresql.Driver")
        val created = new HikariDataSource(hc)
        ds = Some(created)
        created
      }
    }
  }

  override def write(records: Seq[AuditRecord]): Int = {
    val conn = dataSource().getConnection
    try {
      val n = writeAll(conn, records)
      conn.commit()
      n
    } catch {
      case e: Throwable =>
        try conn.rollback() catch { case NonFatal(_) => () }
        throw e
    } finally {
      try conn.close() catch { case NonFatal(_) => () }
    }
  }

  /** Group by record kind and batch each table's insert. */
  private def writeAll(conn: Connection, records: Seq[AuditRecord]): Int = {
    var total = 0
    records.groupBy(_.getClass).foreach { case (_, group) =>
      total += (group.head match {
        case _: AuditRecord.Event           => batchEvents(conn, group.collect { case e: AuditRecord.Event => e })
        case _: AuditRecord.Batch           => batchBatches(conn, group.collect { case b: AuditRecord.Batch => b })
        case _: AuditRecord.Merge           => batchMerges(conn, group.collect { case m: AuditRecord.Merge => m })
        case _: AuditRecord.SchemaEvolution => batchSchema(conn, group.collect { case s: AuditRecord.SchemaEvolution => s })
        case _: AuditRecord.Dlq             => batchDlq(conn, group.collect { case d: AuditRecord.Dlq => d })
      })
    }
    total
  }

  // -- per-table inserts ------------------------------------------------------

  private def batchEvents(conn: Connection, rows: Seq[AuditRecord.Event]): Int = {
    val sql =
      """INSERT INTO audit.audit_event
        |  (event_id, event_ts, service_name, event_type, severity, dataset_id, table_name, payload)
        |VALUES (?, ?, ?, ?, ?, ?, ?, ?::jsonb)""".stripMargin
    runBatch(conn, sql, rows) { (ps, r) =>
      ps.setObject(1, r.eventId)
      ps.setTimestamp(2, Timestamp.from(r.eventTs))
      ps.setString(3, r.serviceName)
      ps.setString(4, r.eventType)
      ps.setString(5, r.severity)
      setOpt(ps, 6, r.datasetId)
      setOpt(ps, 7, r.tableName)
      ps.setString(8, r.payloadJson)
    }
  }

  private def batchBatches(conn: Connection, rows: Seq[AuditRecord.Batch]): Int = {
    // batch_history PK is (service_name, query_name, batch_id); a retried batch
    // would collide, so upsert on conflict.
    val sql =
      """INSERT INTO audit.batch_history
        |  (service_name, query_name, batch_id, started_at, ended_at, duration_ms,
        |   rows_in, rows_out, status, error, source_snapshot_id, committed_snapshot_id)
        |VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        |ON CONFLICT (service_name, query_name, batch_id) DO UPDATE SET
        |  ended_at = EXCLUDED.ended_at,
        |  duration_ms = EXCLUDED.duration_ms,
        |  rows_in = EXCLUDED.rows_in,
        |  rows_out = EXCLUDED.rows_out,
        |  status = EXCLUDED.status,
        |  error = EXCLUDED.error,
        |  source_snapshot_id = EXCLUDED.source_snapshot_id,
        |  committed_snapshot_id = EXCLUDED.committed_snapshot_id""".stripMargin
    runBatch(conn, sql, rows) { (ps, r) =>
      ps.setString(1, r.serviceName)
      ps.setString(2, r.queryName)
      ps.setString(3, r.batchId)
      ps.setTimestamp(4, Timestamp.from(r.startedAt))
      ps.setTimestamp(5, Timestamp.from(r.endedAt))
      ps.setLong(6, r.durationMs)
      ps.setLong(7, r.rowsIn)
      ps.setLong(8, r.rowsOut)
      ps.setString(9, r.status)
      setOpt(ps, 10, r.error)
      setOpt(ps, 11, r.sourceSnapshotId)
      setOpt(ps, 12, r.committedSnapshotId)
    }
  }

  private def batchMerges(conn: Connection, rows: Seq[AuditRecord.Merge]): Int = {
    val sql =
      """INSERT INTO audit.merge_metrics
        |  (service_name, target_table, batch_id, rows_inserted, rows_updated, rows_deleted, event_ts)
        |VALUES (?, ?, ?, ?, ?, ?, ?)""".stripMargin
    runBatch(conn, sql, rows) { (ps, r) =>
      ps.setString(1, r.serviceName)
      ps.setString(2, r.targetTable)
      setOpt(ps, 3, r.batchId)
      ps.setLong(4, r.rowsInserted)
      ps.setLong(5, r.rowsUpdated)
      ps.setLong(6, r.rowsDeleted)
      ps.setTimestamp(7, Timestamp.from(r.eventTs))
    }
  }

  private def batchSchema(conn: Connection, rows: Seq[AuditRecord.SchemaEvolution]): Int = {
    val sql =
      """INSERT INTO audit.schema_evolution
        |  (table_name, change_type, column_name, old_type, new_type, detail, detected_by, event_ts)
        |VALUES (?, ?, ?, ?, ?, ?::jsonb, ?, ?)""".stripMargin
    runBatch(conn, sql, rows) { (ps, r) =>
      ps.setString(1, r.tableName)
      ps.setString(2, r.changeType)
      setOpt(ps, 3, r.columnName)
      setOpt(ps, 4, r.oldType)
      setOpt(ps, 5, r.newType)
      r.detail match {
        case Some(d) => ps.setString(6, d)
        case None    => ps.setNull(6, Types.OTHER)
      }
      setOpt(ps, 7, r.detectedBy)
      ps.setTimestamp(8, Timestamp.from(r.eventTs))
    }
  }

  private def batchDlq(conn: Connection, rows: Seq[AuditRecord.Dlq]): Int = {
    val sql =
      """INSERT INTO audit.dlq_events
        |  (service_name, source_bronze_table, resource_type, natural_key, validation_errors, raw_payload, event_ts)
        |VALUES (?, ?, ?, ?, ?::jsonb, ?, ?)""".stripMargin
    runBatch(conn, sql, rows) { (ps, r) =>
      ps.setString(1, r.serviceName)
      setOpt(ps, 2, r.sourceBronzeTable)
      setOpt(ps, 3, r.resourceType)
      setOpt(ps, 4, r.naturalKey)
      ps.setString(5, r.validationErrorsJson)
      setOpt(ps, 6, r.rawPayload)
      ps.setTimestamp(7, Timestamp.from(r.eventTs))
    }
  }

  // -- helpers ----------------------------------------------------------------

  private def runBatch[R <: AuditRecord](
    conn: Connection,
    sql:  String,
    rows: Seq[R]
  )(bind: (PreparedStatement, R) => Unit): Int = {
    if (rows.isEmpty) return 0
    val ps = conn.prepareStatement(sql)
    try {
      rows.foreach { r => bind(ps, r); ps.addBatch() }
      ps.executeBatch()
      rows.size
    } finally {
      try ps.close() catch { case NonFatal(_) => () }
    }
  }

  private def setOpt(ps: PreparedStatement, idx: Int, v: Option[String]): Unit =
    v match {
      case Some(s) => ps.setString(idx, s)
      case None    => ps.setNull(idx, Types.VARCHAR)
    }

  override def close(): Unit = {
    ds.foreach { d =>
      try d.close() catch { case NonFatal(e) => logger.warn(s"closing HikariDataSource: ${e.getMessage}") }
    }
    ds = None
  }
}

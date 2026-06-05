package com.hilabs.lakehouse.common.audit

import java.time.Instant
import java.util.UUID
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable.ArrayBuffer

import io.circe.parser.{parse => parseJson}
import org.scalatest.concurrent.Eventually
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}

/**
 * Exercises the [[AuditLogger]] queue + serialization machinery WITHOUT a live
 * database by injecting fake [[AuditSink]]s. We assert on:
 *   - the producer -> queue -> flusher -> sink happy path,
 *   - that records arrive at the sink as the right [[AuditRecord]] subtype,
 *   - JSON payload serialization (objects, arrays, nested, special types),
 *   - back-pressure: a full bounded queue drops rather than blocks,
 *   - sink failures are swallowed (counted as dropped, never thrown),
 *   - `close()` drains buffered records.
 */
class AuditLoggerSpec extends AnyFunSuite with Matchers with Eventually {

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(5, Seconds), interval = Span(20, Millis))

  // A small, fast-flushing config so tests don't wait a second per batch.
  private def cfg(
    queueCapacity:   Int  = 1000,
    flushIntervalMs: Long = 50L,
    flushBatchSize:  Int  = 100,
    enabled:         Boolean = true
  ): AuditConfig =
    AuditConfig(
      jdbcUrl          = "jdbc:postgresql://unused/none",
      jdbcUser         = "none",
      jdbcPassword     = "none",
      poolSize         = 1,
      queueCapacity    = queueCapacity,
      flushIntervalMs  = flushIntervalMs,
      flushBatchSize   = flushBatchSize,
      connectTimeoutMs = 250L,
      enabled          = enabled
    )

  // ---------------------------------------------------------------------------
  // Fake sinks
  // ---------------------------------------------------------------------------

  /** Thread-safe recording sink: the flusher thread writes here. */
  private final class RecordingSink extends AuditSink {
    private val buf = ArrayBuffer.empty[AuditRecord]
    val writeCalls  = new AtomicInteger(0)
    @volatile var closed = false

    override def write(records: Seq[AuditRecord]): Int = synchronized {
      writeCalls.incrementAndGet()
      buf ++= records
      records.size
    }
    override def close(): Unit = { closed = true }

    def all: Seq[AuditRecord]            = synchronized(buf.toVector)
    def size: Int                        = synchronized(buf.size)
    def collectEvents: Seq[AuditRecord.Event] = all.collect { case e: AuditRecord.Event => e }
  }

  /** Sink that always throws - used to prove failures never crash the producer. */
  private final class ExplodingSink extends AuditSink {
    val attempts = new AtomicInteger(0)
    override def write(records: Seq[AuditRecord]): Int = {
      attempts.incrementAndGet()
      throw new RuntimeException("boom: simulated DB outage")
    }
  }

  /** Sink that blocks on a latch before accepting the first write. */
  private final class BlockingSink(gate: CountDownLatch) extends AuditSink {
    val received = ArrayBuffer.empty[AuditRecord]
    override def write(records: Seq[AuditRecord]): Int = synchronized {
      gate.await(5, TimeUnit.SECONDS)
      received ++= records
      records.size
    }
  }

  // ---------------------------------------------------------------------------
  // Happy path
  // ---------------------------------------------------------------------------

  test("enqueues and flushes an event to the sink") {
    val sink = new RecordingSink
    val log  = AuditLogger.withSink(cfg(), sink)
    try {
      log.logEvent("bronze-ingestor", "ingest_started", "INFO",
        datasetId = Some("nppes_npi_monthly"), tableName = Some("bronze.nppes_npi_monthly"),
        payload = Map("rows" -> 42, "ok" -> true))

      eventually { sink.collectEvents should have size 1 }

      val e = sink.collectEvents.head
      e.serviceName shouldBe "bronze-ingestor"
      e.eventType   shouldBe "ingest_started"
      e.severity    shouldBe "INFO"
      e.datasetId   shouldBe Some("nppes_npi_monthly")
      e.tableName   shouldBe Some("bronze.nppes_npi_monthly")
      e.eventId     shouldBe a[UUID]

      val json = parseJson(e.payloadJson).toOption.get
      json.hcursor.get[Int]("rows").toOption     shouldBe Some(42)
      json.hcursor.get[Boolean]("ok").toOption   shouldBe Some(true)

      log.stats.enqueued shouldBe 1L
    } finally log.close()
  }

  test("blank severity defaults to INFO") {
    val sink = new RecordingSink
    val log  = AuditLogger.withSink(cfg(), sink)
    try {
      log.logEvent("svc", "evt", severity = "", None, None, Map.empty)
      eventually { sink.collectEvents should have size 1 }
      sink.collectEvents.head.severity shouldBe "INFO"
    } finally log.close()
  }

  test("routes every record kind to the sink as the right subtype") {
    val sink = new RecordingSink
    val log  = AuditLogger.withSink(cfg(), sink)
    val now  = Instant.parse("2024-11-15T10:00:00Z")
    try {
      log.logEvent("svc", "e", "INFO", None, None, Map("k" -> "v"))
      log.logBatch("svc", "q", "b1", now, now.plusMillis(1500), 100L, 90L, "OK", None,
        sourceSnapshotId = Some("111"), committedSnapshotId = Some("222"))
      log.logMerge("silver-patient", "silver.patient", "b1", 10L, 5L, 1L)
      log.logSchemaEvolution("bronze.x", "ADD_COLUMN", "newcol", "void", "string", "bronze-ingestor")
      log.logDlq("silver-patient", "bronze.nppes_npi_monthly", "Patient", "npi=123",
        Seq("missing identifier", "bad gender code"), """{"npi":"123"}""")

      eventually { sink.size shouldBe 5 }

      val batch = sink.all.collect { case b: AuditRecord.Batch => b }.head
      batch.rowsIn              shouldBe 100L
      batch.rowsOut             shouldBe 90L
      batch.durationMs          shouldBe 1500L
      batch.sourceSnapshotId    shouldBe Some("111")
      batch.committedSnapshotId shouldBe Some("222")

      val merge = sink.all.collect { case m: AuditRecord.Merge => m }.head
      merge.targetTable  shouldBe "silver.patient"
      merge.batchId      shouldBe Some("b1")
      merge.rowsInserted shouldBe 10L

      val dlq = sink.all.collect { case d: AuditRecord.Dlq => d }.head
      dlq.resourceType shouldBe Some("Patient")
      val errs = parseJson(dlq.validationErrorsJson).toOption.get
      errs.asArray.map(_.size) shouldBe Some(2)
    } finally log.close()
  }

  // ---------------------------------------------------------------------------
  // Serialization unit-level
  // ---------------------------------------------------------------------------

  test("jsonifyMap serializes nested/typed values to a JSON object") {
    val s = AuditLogger.jsonifyMap(Map(
      "str"    -> "x",
      "int"    -> 1,
      "long"   -> 2L,
      "dbl"    -> 3.5,
      "bool"   -> false,
      "nullv"  -> null,
      "opt"    -> Some(7),
      "none"   -> None,
      "list"   -> Seq(1, 2, 3),
      "nested" -> Map("a" -> 1)
    ))
    val j = parseJson(s).toOption.get.hcursor
    j.get[String]("str").toOption   shouldBe Some("x")
    j.get[Long]("long").toOption    shouldBe Some(2L)
    j.get[Double]("dbl").toOption   shouldBe Some(3.5)
    j.get[Boolean]("bool").toOption shouldBe Some(false)
    j.downField("nullv").focus.flatMap(_.asNull) shouldBe Some(())
    j.get[Int]("opt").toOption      shouldBe Some(7)
    j.downField("none").focus.flatMap(_.asNull)  shouldBe Some(())
    j.downField("list").focus.flatMap(_.asArray).map(_.size) shouldBe Some(3)
    j.downField("nested").get[Int]("a").toOption shouldBe Some(1)
  }

  test("jsonifyMap is null-safe and yields an empty object") {
    AuditLogger.jsonifyMap(null) shouldBe "{}"
  }

  test("jsonifyErrors serializes a string array and is null-safe") {
    AuditLogger.jsonifyErrors(Seq("a", "b")) shouldBe """["a","b"]"""
    AuditLogger.jsonifyErrors(null)          shouldBe "[]"
  }

  test("anyToJson handles UUID and Instant as strings") {
    val u = UUID.fromString("e7d2c2c7-3c41-4d5e-9e72-6e1b8de8a4f5")
    val t = Instant.parse("2024-11-15T10:00:00Z")
    AuditLogger.anyToJson(u).asString shouldBe Some(u.toString)
    AuditLogger.anyToJson(t).asString shouldBe Some(t.toString)
  }

  // ---------------------------------------------------------------------------
  // Back-pressure / failure handling
  // ---------------------------------------------------------------------------

  test("a full queue drops records instead of blocking the producer") {
    // Hold the flusher on the very first write so the queue fills to capacity.
    val gate = new CountDownLatch(1)
    val sink = new BlockingSink(gate)
    // capacity 4, big flush interval so the flusher grabs one record and blocks.
    val log  = AuditLogger.withSink(cfg(queueCapacity = 4, flushIntervalMs = 5L, flushBatchSize = 1), sink)
    try {
      // Give the flusher a moment to pull the first record and park on the gate.
      eventually { log.stats.enqueued should be >= 1L }

      // Now hammer in far more than capacity; none of these may block.
      (1 to 1000).foreach { i =>
        log.logEvent("svc", "e", "INFO", None, None, Map("i" -> i))
      }

      val stats = log.stats
      stats.dropped should be > 0L
      // Bounded queue: never holds more than its capacity.
      stats.queueSize should be <= 4
    } finally {
      gate.countDown()
      log.close()
    }
  }

  test("sink write failures are swallowed and counted as dropped, never thrown") {
    val sink = new ExplodingSink
    val log  = AuditLogger.withSink(cfg(flushIntervalMs = 20L), sink)
    try {
      noException should be thrownBy {
        (1 to 50).foreach(i => log.logEvent("svc", "e", "INFO", None, None, Map("i" -> i)))
      }
      eventually {
        sink.attempts.get() should be > 0
        log.stats.dropped   should be >= 1L
      }
      // The Spark job sees no exception and the logger keeps accepting work.
      log.stats.written shouldBe 0L
    } finally log.close()
  }

  // ---------------------------------------------------------------------------
  // Lifecycle
  // ---------------------------------------------------------------------------

  test("close() drains buffered records to the sink and closes it") {
    val sink = new RecordingSink
    // Long flush interval: records sit in the queue until close() forces a drain.
    val log  = AuditLogger.withSink(cfg(flushIntervalMs = 60000L, flushBatchSize = 1000), sink)
    (1 to 25).foreach(i => log.logEvent("svc", "e", "INFO", None, None, Map("i" -> i)))
    log.close()

    sink.size shouldBe 25
    sink.closed shouldBe true
    // After close, further offers are no-ops (no growth, no throw).
    log.logEvent("svc", "late", "INFO", None, None, Map.empty)
    sink.size shouldBe 25
  }

  test("disabled logger no-ops: nothing reaches the sink") {
    val sink = new RecordingSink
    val log  = AuditLogger.withSink(cfg(enabled = false), sink)
    try {
      (1 to 10).foreach(i => log.logEvent("svc", "e", "INFO", None, None, Map("i" -> i)))
      // Give any (non-existent) flusher a chance; nothing should be written.
      Thread.sleep(100L)
      sink.size shouldBe 0
      log.stats.enqueued shouldBe 0L
    } finally log.close()
  }

  test("AuditSink.Noop counts everything as written and never errors") {
    AuditSink.Noop.write(Seq(
      AuditRecord.Event(UUID.randomUUID(), Instant.now(), "s", "t", "INFO", None, None, "{}")
    )) shouldBe 1
  }
}

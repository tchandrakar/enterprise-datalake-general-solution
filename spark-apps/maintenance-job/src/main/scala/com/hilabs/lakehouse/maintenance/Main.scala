package com.hilabs.lakehouse.maintenance

import java.time.{Duration => JDuration, Instant}
import java.time.format.DateTimeFormatter

import com.hilabs.lakehouse.common.{Config, IcebergCatalog, Spark}
import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.SparkSession

import scala.util.{Failure, Success, Try}

/**
 * Entry point for the maintenance-job Spark application.
 *
 * Usage (typical spark-submit invocation):
 * {{{
 *   spark-submit \
 *     --class com.hilabs.lakehouse.maintenance.Main \
 *     maintenance-job-<v>.jar \
 *     --ops compact,expire,orphan \
 *     --tables 'bronze\..*' \
 *     --older-than 7d
 * }}}
 *
 * CLI flags:
 *   --ops          Comma list of operations (default: compact,expire,orphan).
 *                  See [[Operations]] for the canonical names.
 *   --tables       Regex matched against `{namespace}.{table}`. Default ".*".
 *   --older-than   ISO-8601-ish duration applied to expire/orphan ops as a
 *                  *floor*; the actual cutoff is the more conservative of
 *                  (now - older-than) and the RetentionPolicy for that
 *                  namespace. Default 7d.
 *   --dry-run      Skip mutating CALLs but still print the plan.
 *
 * Exit codes:
 *   0  - all operations succeeded
 *   1  - one or more operations failed (errors are logged per-table; the job
 *        continues so a single bad table does not block the rest)
 *   2  - invalid CLI input
 */
object Main extends StrictLogging {

  // ---------------------------------------------------------------------------
  // Object name used by the assembly plugin (mainClass) - the build.sbt in the
  // root project names this as `MaintenanceJobApp`. We keep `Main` for sbt
  // `run` ergonomics and alias `MaintenanceJobApp` to it below.
  // ---------------------------------------------------------------------------

  final case class CliArgs(
    ops:       Seq[Operations.Op] = Operations.defaults,
    tableRx:   String             = ".*",
    olderThan: JDuration          = JDuration.ofDays(7),
    dryRun:    Boolean            = false
  )

  def main(args: Array[String]): Unit = {
    val parsed = parseArgs(args.toList) match {
      case Right(a) =>
        logger.info(s"Parsed CLI: ops=${a.ops.map(_.name).mkString(",")} tables=${a.tableRx} olderThan=${a.olderThan} dryRun=${a.dryRun}")
        a
      case Left(err) =>
        Console.err.println(s"maintenance-job: invalid arguments: $err")
        printUsage()
        sys.exit(2)
    }

    val cfg   = Config.load()
    val spark = Spark.buildSparkSession("maintenance-job", cfg)
    val startedAt = Instant.now()

    val outcome = Try(run(spark, cfg, parsed, startedAt))
    spark.stop()

    outcome match {
      case Success(report) =>
        logger.info(report.renderSummary())
        if (report.hasFailures) sys.exit(1) else sys.exit(0)
      case Failure(t) =>
        logger.error("maintenance-job aborted with unhandled exception", t)
        sys.exit(1)
    }
  }

  // ---------------------------------------------------------------------------
  // Core orchestration
  // ---------------------------------------------------------------------------

  /**
   * Execute the selected ops against every matching table.
   *
   * The same Spark session is reused for the duration of the job. Each op is
   * isolated in its own `Try` so an exception in one table does not halt
   * the run - this matches the "best-effort cron" semantics we want.
   */
  def run(spark: SparkSession, cfg: Config.AppConfig, args: CliArgs, startedAt: Instant): Report = {
    val selector = new TableSelector(spark, cfg.catalog.name)
    val tables   = selector.list(args.tableRx)
    logger.info(s"Discovered ${tables.size} table(s) matching /${args.tableRx}/ - ${tables.map(_.fqn).mkString(", ")}")

    if (tables.isEmpty) {
      logger.warn(s"No tables matched regex '${args.tableRx}' under catalog ${cfg.catalog.name} - nothing to do.")
    }

    val results = for {
      tbl <- tables
      op  <- args.ops
    } yield runOne(spark, cfg, tbl, op, args, startedAt)

    Report(args, tables.map(_.fqn), results, startedAt, Instant.now())
  }

  /** Run a single (op, table) cell, capturing success/failure metadata. */
  private def runOne(
    spark:     SparkSession,
    cfg:       Config.AppConfig,
    tbl:       TableSelector.TableRef,
    op:        Operations.Op,
    args:      CliArgs,
    startedAt: Instant
  ): OpResult = {
    val cutoffMain   = RetentionPolicy.snapshotCutoff(tbl.namespace, args.olderThan, startedAt)
    val cutoffOrphan = RetentionPolicy.orphanCutoff(cutoffMain)
    val callOpt: Option[String] = op match {
      case Operations.Compact          => Some(Calls.rewriteDataFiles(tbl.fqn))
      case Operations.RewriteDeletes   => Some(Calls.rewritePositionDeleteFiles(tbl.fqn))
      case Operations.Expire           =>
        Some(Calls.expireSnapshots(tbl.fqn, cutoffMain, RetentionPolicy.retainLast(tbl.namespace)))
      case Operations.Orphan           => Some(Calls.removeOrphanFiles(tbl.fqn, cutoffOrphan))
      case Operations.RewriteManifests =>
        // Only worth doing when manifests are fragmented. Skip otherwise to
        // avoid an O(manifestCount) rewrite on every run.
        if (manifestCount(spark, tbl.fqn) > RetentionPolicy.RewriteManifestsThreshold) {
          Some(Calls.rewriteManifests(tbl.fqn))
        } else {
          logger.info(s"Skipping rewrite_manifests for ${tbl.fqn} - below threshold (${RetentionPolicy.RewriteManifestsThreshold}).")
          None
        }
    }

    callOpt match {
      case None =>
        OpResult.skipped(tbl.fqn, op, "below-threshold")
      case Some(call) if args.dryRun =>
        logger.info(s"[dry-run] would execute: $call")
        OpResult.skipped(tbl.fqn, op, "dry-run")
      case Some(call) =>
        logger.info(s"Executing op=${op.name} on ${tbl.fqn}")
        val begin = Instant.now()
        val attempt = Try {
          val rows = spark.sql(call).take(8)
          rows.map(_.toString).mkString(" | ")
        }
        val durMs = JDuration.between(begin, Instant.now()).toMillis
        attempt match {
          case Success(out) =>
            logger.info(s"  ok  op=${op.name} table=${tbl.fqn} durMs=$durMs result=$out")
            OpResult.ok(tbl.fqn, op, durMs, out)
          case Failure(t)   =>
            logger.error(s"  err op=${op.name} table=${tbl.fqn} durMs=$durMs", t)
            OpResult.failed(tbl.fqn, op, durMs, t.getMessage)
        }
    }
  }

  /** Count manifests by querying the Iceberg `manifests` metadata table. */
  private def manifestCount(spark: SparkSession, fqn: String): Long =
    Try(spark.sql(s"SELECT count(*) AS c FROM $fqn.manifests").head().getLong(0)).getOrElse(0L)

  // ---------------------------------------------------------------------------
  // CLI parsing
  // ---------------------------------------------------------------------------

  /** Tiny hand-rolled parser - sticks to the flags the cron uses. */
  def parseArgs(in: List[String]): Either[String, CliArgs] = {
    def loop(rem: List[String], acc: CliArgs): Either[String, CliArgs] = rem match {
      case Nil => Right(acc)
      case "--ops" :: v :: t =>
        Operations.parseCsv(v).flatMap(ops => loop(t, acc.copy(ops = ops)))
      case "--tables" :: v :: t =>
        if (v.isEmpty) Left("--tables requires a non-empty regex")
        else loop(t, acc.copy(tableRx = v))
      case "--older-than" :: v :: t =>
        parseDuration(v).flatMap(d => loop(t, acc.copy(olderThan = d)))
      case "--dry-run" :: t =>
        loop(t, acc.copy(dryRun = true))
      case "--help" :: _ | "-h" :: _ =>
        printUsage()
        sys.exit(0)
      case unknown :: _ =>
        Left(s"unknown flag '$unknown'")
    }
    loop(in, CliArgs())
  }

  /**
   * Accept either a plain "Nd" / "Nh" / "Nm" form (the cron uses these), or
   * a full ISO-8601 duration like "PT72H".
   */
  private[maintenance] def parseDuration(s: String): Either[String, JDuration] = {
    val trimmed = s.trim
    if (trimmed.isEmpty) return Left("--older-than is empty")
    val short = """(?i)^(\d+)\s*(d|h|m|s)$""".r
    trimmed match {
      case short(n, unit) =>
        val v = n.toLong
        Right(unit.toLowerCase match {
          case "d" => JDuration.ofDays(v)
          case "h" => JDuration.ofHours(v)
          case "m" => JDuration.ofMinutes(v)
          case "s" => JDuration.ofSeconds(v)
        })
      case _ =>
        Try(JDuration.parse(trimmed)).toEither.left.map(ex =>
          s"--older-than '$s' is not a recognised duration: ${ex.getMessage}")
    }
  }

  private def printUsage(): Unit = {
    val msg =
      """Usage: maintenance-job [OPTIONS]
        |
        |Options:
        |  --ops <list>          Comma list of operations to run.
        |                        Choices: compact, rewrite-deletes, expire, orphan, rewrite-manifests
        |                        Default: compact,expire,orphan
        |  --tables <regex>      Regex matched against `<namespace>.<table>` (default: .*)
        |  --older-than <dur>    Floor for snapshot/orphan cutoff (default: 7d).
        |                        Accepts 7d, 24h, 30m, or ISO-8601 PT72H form.
        |  --dry-run             Plan only; do not execute Iceberg system calls.
        |  --help, -h            Show this message.
        |""".stripMargin
    Console.err.println(msg)
  }

  // ---------------------------------------------------------------------------
  // Iceberg CALL helpers
  // ---------------------------------------------------------------------------

  private[maintenance] object Calls {
    private val IsoTs: DateTimeFormatter = DateTimeFormatter.ISO_INSTANT

    /** TIMESTAMP literal accepted by Spark's parser. Always in UTC. */
    def ts(instant: Instant): String = s"TIMESTAMP '${IsoTs.format(instant)}'"

    /** rewrite_data_files - binpack strategy, 128 MB target files. */
    def rewriteDataFiles(fqn: String): String =
      s"""CALL lakehouse.system.rewrite_data_files(
         |  table => '$fqn',
         |  strategy => 'binpack',
         |  options => map('target-file-size-bytes','134217728','max-concurrent-file-group-rewrites','4')
         |)""".stripMargin

    /** Only meaningful for MoR (silver / gold). Best-effort. */
    def rewritePositionDeleteFiles(fqn: String): String =
      s"CALL lakehouse.system.rewrite_position_delete_files(table => '$fqn')"

    def expireSnapshots(fqn: String, olderThan: Instant, retainLast: Int): String =
      s"""CALL lakehouse.system.expire_snapshots(
         |  table => '$fqn',
         |  older_than => ${ts(olderThan)},
         |  retain_last => $retainLast
         |)""".stripMargin

    def removeOrphanFiles(fqn: String, olderThan: Instant): String =
      s"""CALL lakehouse.system.remove_orphan_files(
         |  table => '$fqn',
         |  older_than => ${ts(olderThan)}
         |)""".stripMargin

    def rewriteManifests(fqn: String): String =
      s"CALL lakehouse.system.rewrite_manifests(table => '$fqn')"
  }

  // ---------------------------------------------------------------------------
  // Result model
  // ---------------------------------------------------------------------------

  sealed trait Status
  object Status {
    case object Ok      extends Status
    case object Failed  extends Status
    case object Skipped extends Status
  }

  final case class OpResult(
    table:   String,
    op:      Operations.Op,
    status:  Status,
    durMs:   Long,
    detail:  String
  )
  object OpResult {
    def ok(t: String, o: Operations.Op, dur: Long, detail: String): OpResult     = OpResult(t, o, Status.Ok, dur, detail)
    def failed(t: String, o: Operations.Op, dur: Long, msg: String): OpResult    = OpResult(t, o, Status.Failed, dur, msg)
    def skipped(t: String, o: Operations.Op, reason: String): OpResult           = OpResult(t, o, Status.Skipped, 0L, reason)
  }

  /** End-of-run report, dumped to logs and (when wired up) JMX. */
  final case class Report(
    args:       CliArgs,
    tables:     Seq[String],
    results:    Seq[OpResult],
    startedAt:  Instant,
    finishedAt: Instant
  ) {
    def hasFailures: Boolean = results.exists(_.status == Status.Failed)

    def renderSummary(): String = {
      val byStatus = results.groupBy(_.status).view.mapValues(_.size).toMap
      val ok       = byStatus.getOrElse(Status.Ok, 0)
      val fail     = byStatus.getOrElse(Status.Failed, 0)
      val skip     = byStatus.getOrElse(Status.Skipped, 0)
      val durMs    = JDuration.between(startedAt, finishedAt).toMillis
      val perRow   = results.map(r =>
        f"  ${r.status.toString.toLowerCase}%-8s ${r.op.name}%-18s ${r.table}%-50s ${r.durMs}%6d ms  ${r.detail}"
      ).mkString("\n")
      s"""maintenance-job report
         |  tables   : ${tables.size} (${tables.mkString(", ")})
         |  ops      : ${args.ops.map(_.name).mkString(",")}
         |  duration : ${durMs} ms
         |  totals   : ok=$ok failed=$fail skipped=$skip
         |---- per-cell ----
         |$perRow""".stripMargin
    }
  }
}

/**
 * Alias object so the assembly plugin's `mainClass := ...MaintenanceJobApp`
 * keeps working without renaming the rest of the file. Keeping the alias means
 * we can keep using `sbt "maintenance-job/run --ops compact"` locally.
 */
object MaintenanceJobApp {
  def main(args: Array[String]): Unit = Main.main(args)
}

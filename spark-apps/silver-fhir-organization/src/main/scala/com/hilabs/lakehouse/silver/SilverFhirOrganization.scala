package com.hilabs.lakehouse.silver

import java.time.Instant

import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.StreamingQuery
import org.apache.spark.sql.{DataFrame, SparkSession}

import scala.util.{Failure, Success, Try}

import com.hilabs.lakehouse.common.audit.{AuditLogger, StreamingAuditListener}
import com.hilabs.lakehouse.common.fhir.SilverTransform
import com.hilabs.lakehouse.common.{Config, IcebergCatalog}
import com.hilabs.lakehouse.silver.fhirorganization.{Mapping, Schema}

/**
 * Standalone Spark Structured Streaming service `silver-fhir-organization`.
 *
 * Materialises `silver.fhir_organization` (US Core Organization) by MERGE-ing
 * three upstream sources (per `docs/03-fhir-silver-INDEX.md`):
 *
 *   - NPPES `Entity Type Code = 2` orgs          (anchor stream; docs 1)
 *   - DAC group practices + hospital CCN stubs    (snapshot read; docs 2)
 *   - Open-Payments manufacturer / GPO upserts     (snapshot read; docs 3)
 *
 * Architecture (the "keystone" pattern from the orchestration design):
 *   - The NPPES Type-2 table is the *anchor* incremental Iceberg stream that
 *     drives the micro-batch cadence ([[bronzeSources]].head).
 *   - Inside `foreachBatch`, [[buildResourceDF]] projects the anchor batch AND
 *     does a bounded snapshot `spark.read` of the DAC + Open-Payments bronze
 *     tables, projecting each through [[Mapping]], then `unionByName`s all three
 *     into one Organization DataFrame matching [[Schema.sparkSchema]].
 *   - The base [[SilverTransform]] then validates (US Core Organization rules ->
 *     `dlq_events` + `silver.fhir_dead_letters`), MERGEs on the business key
 *     (`id`) with MoR semantics + a tombstone DELETE on `_is_deleted` + an
 *     out-of-order guard, and emits `batch_history` + `merge_metrics`.
 *
 * The DAC + Open-Payments reads are re-projected every micro-batch. The MERGE is
 * idempotent (keyed on `id`, gated by `_src_event_ts`), so re-MERGE-ing the same
 * group / manufacturer rows is a no-op when their content has not advanced. This
 * keeps cross-source orgs continuously reconciled without a second streaming app.
 */
object SilverFhirOrganization extends SilverTransform {

  // ---------------------------------------------------------------------------
  // Bronze source table names (unqualified; snake_case per the bronze layer).
  // Foundation phase landed NPPES as `nppes_npi_monthly`, DAC as
  // `dac_national_downloadable`, Open Payments as `open_payments_general`
  // (see com.hilabs.lakehouse.common.DatasetId).
  // ---------------------------------------------------------------------------
  val NppesBronze: String = "nppes_npi_monthly"
  val DacBronze:   String = "dac_national_downloadable"
  val OpBronze:    String = "open_payments_general"

  // ---- SilverTransform contract -------------------------------------------------
  override def targetTable: String       = Schema.TableName            // "fhir_organization"
  override def resourceType: String      = "Organization"
  override def usCoreProfile: Option[String] = Some(Mapping.ProfileUrl)
  override def bronzeSources: Seq[String] = Seq(NppesBronze, DacBronze, OpBronze)
  override def businessKeys: Seq[String]  = Seq("id")
  override def queryName: String          = "silver-fhir-organization"

  // NPPES arrives as a monthly full snapshot; do NOT skip overwrite snapshots so
  // a refresh re-derives Silver. Pull more files per micro-batch than the default
  // since the anchor is large (env override SILVER_MAX_FILES still wins).
  override def maxFilesPerMicroBatch: Int =
    sys.env.get("SILVER_MAX_FILES").flatMap(_.toIntOption).getOrElse(16)
  override def skipOverwriteSnapshots: Boolean = false

  // ---------------------------------------------------------------------------
  // Bronze -> FHIR projection for one micro-batch.
  // ---------------------------------------------------------------------------

  /**
   * Project the NPPES anchor micro-batch and union the DAC + Open-Payments
   * snapshot projections. All three are returned in [[Schema.sparkSchema]] shape.
   *
   * The non-anchor reads are wrapped in `Try`: if a bronze table is not yet
   * materialised (e.g. Open Payments hasn't been ingested), that source is
   * skipped for this batch rather than failing the whole MERGE. NPPES (the
   * anchor) is always present because the stream reads from it.
   */
  override def buildResourceDF(spark: SparkSession, microBatchDF: DataFrame): DataFrame = {
    val nppesFqn = IcebergCatalog.qualifyTable(currentCfg, IcebergCatalog.Namespace.Bronze, NppesBronze)
    val dacFqn   = IcebergCatalog.qualifyTable(currentCfg, IcebergCatalog.Namespace.Bronze, DacBronze)
    val opFqn    = IcebergCatalog.qualifyTable(currentCfg, IcebergCatalog.Namespace.Bronze, OpBronze)

    val nppesOrgs = Mapping.nppesType2ToOrganization(microBatchDF, nppesFqn)

    val dacOrgs: Option[DataFrame] = readSnapshot(spark, dacFqn).map { dac =>
      val groups = Mapping.dacGroupToOrganization(dac, dacFqn)
      val stubs  = Mapping.dacHospitalStubs(dac, dacFqn)
      groups.unionByName(stubs)
    }

    val mfgOrgs: Option[DataFrame] =
      readSnapshot(spark, opFqn).map(op => Mapping.manufacturerToOrganization(op, opFqn))

    Seq(Some(nppesOrgs), dacOrgs, mfgOrgs).flatten
      .reduce(_ unionByName _)
      // Guard against two sources producing the same id in one batch (e.g. a
      // manufacturer that is also a Type-2 NPPES org): keep the freshest.
      .transform(dedupeById)
  }

  /** Bounded snapshot read of a bronze table; None if it does not exist yet. */
  private def readSnapshot(spark: SparkSession, fqn: String): Option[DataFrame] =
    if (spark.catalog.tableExists(fqn)) {
      Try(spark.read.format("iceberg").load(fqn)) match {
        case Success(df) => Some(df)
        case Failure(e)  =>
          logger.warn(s"[$queryName] snapshot read of $fqn failed: ${e.getMessage}; skipping this batch")
          None
      }
    } else {
      logger.info(s"[$queryName] bronze table $fqn does not exist yet; skipping that source this batch")
      None
    }

  /** Keep one row per `id` — the one with the greatest `_src_event_ts`. */
  private def dedupeById(df: DataFrame): DataFrame = {
    import org.apache.spark.sql.expressions.Window
    val w = Window.partitionBy(col("id"))
      .orderBy(col("_src_event_ts").desc_nulls_last, col("_silver_ingest_ts").desc_nulls_last)
    df.withColumn("__rn", row_number().over(w)).filter(col("__rn") === 1).drop("__rn")
  }

  // ---------------------------------------------------------------------------
  // Config handle (set in main before the stream starts; read inside foreachBatch)
  // ---------------------------------------------------------------------------
  @volatile private var currentCfg: Config.AppConfig = _

  /**
   * Ensure the target Silver table + the shared dead-letter table exist before
   * the stream starts. Idempotent CREATE TABLE IF NOT EXISTS with the DDL from
   * `docs/03-fhir-silver-1-nppes-to-fhir.md` (MoR, format-version 2, bucket(32,id)).
   */
  def ensureTables(spark: SparkSession, cfg: Config.AppConfig): Unit = {
    IcebergCatalog.ensureNamespace(spark, cfg, IcebergCatalog.Namespace.Silver)
    val targetFqn = IcebergCatalog.qualifyTable(cfg, IcebergCatalog.Namespace.Silver, Schema.TableName)
    val dlqFqn    = IcebergCatalog.qualifyTable(cfg, IcebergCatalog.Namespace.Silver, Schema.DeadLettersTableName)
    logger.info(s"[$queryName] ensuring $targetFqn and $dlqFqn")
    spark.sql(Schema.createTableDdl(targetFqn))
    spark.sql(Schema.deadLettersDdl(dlqFqn))
  }

  // ===========================================================================
  // Entry point — mainClass = com.hilabs.lakehouse.silver.SilverFhirOrganization.Main
  // ===========================================================================
  object Main extends StrictLogging {
    def main(args: Array[String]): Unit = {
      logger.info(s"Starting silver-fhir-organization args=${args.mkString(",")}")

      val cfg   = Config.load()
      val spark = com.hilabs.lakehouse.common.Spark.buildSparkSession("silver-fhir-organization", cfg)
      currentCfg = cfg

      // Non-blocking Postgres audit logger (audit_log DB). Closed on shutdown.
      val audit = AuditLogger.init()

      // Durable batch_history trail from Spark's StreamingQueryProgress, in
      // addition to the explicit batch_history/merge_metrics rows the base
      // SilverTransform emits inside foreachBatch.
      StreamingAuditListener.attach(spark, audit, serviceName = queryName)

      // Record service start in the lifecycle trail.
      audit.logEvent(queryName, "service_start", "INFO", datasetId = None,
        tableName = Some(IcebergCatalog.qualifyTable(cfg, IcebergCatalog.Namespace.Silver, Schema.TableName)),
        payload = Map("startedAt" -> Instant.now().toString, "sources" -> bronzeSources.mkString(",")))

      ensureTables(spark, cfg)

      val query: StreamingQuery =
        Try(run(spark, audit, cfg)) match {
          case Success(q) => q
          case Failure(ex) =>
            logger.error(s"[$queryName] failed to start streaming query: ${ex.getMessage}", ex)
            Try(audit.close()); Try(spark.stop())
            sys.exit(1)
        }

      logger.info(s"[$queryName] streaming query running: name=${query.name} id=${query.id} runId=${query.runId}")

      sys.addShutdownHook {
        logger.info(s"[$queryName] shutdown hook -> stopping query + draining audit")
        Try(query.stop())
        Try(audit.close())
        Try(spark.stop())
      }

      try {
        query.awaitTermination()
        logger.info(s"[$queryName] query terminated cleanly")
        Try(audit.close())
      } catch {
        case ex: Throwable =>
          logger.error(s"[$queryName] query failed: ${ex.getMessage}", ex)
          Try(audit.close()); Try(spark.stop())
          sys.exit(1)
      }
    }
  }
}


// ---------------------------------------------------------------------------
// Top-level spark-submit entry point.
// `SilverFhirOrganization` is an *object* with a NESTED `object Main`, which compiles to an
// instance main on `SilverFhirOrganization$Main$` — `spark-submit` cannot launch that (it needs
// a *static* main). This top-level `object Main` (package `com.hilabs.lakehouse.silver`)
// compiles to `com.hilabs.lakehouse.silver.Main` with a static `main`, so
// `--class com.hilabs.lakehouse.silver.Main` is launchable. Mirrors the
// silver-fhir-practitioner-role / bronze-ingestor shim.
// ---------------------------------------------------------------------------
object Main {
  def main(args: Array[String]): Unit = SilverFhirOrganization.Main.main(args)
}

package com.hilabs.lakehouse.silver

import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.streaming.StreamingQuery
import org.apache.spark.sql.{DataFrame, SparkSession}

import scala.util.{Failure, Success, Try}

import com.hilabs.lakehouse.common.{Config, IcebergCatalog, Spark}
import com.hilabs.lakehouse.common.audit.{AuditLogger, StreamingAuditListener}
import com.hilabs.lakehouse.common.fhir.SilverTransform

/**
 * `silver-fhir-practitioner` — standalone Spark Structured Streaming service.
 *
 * Materialises `silver.fhir_practitioner` (FHIR R4 + US Core us-core-practitioner)
 * from `bronze.nppes_npi_monthly` (Entity Type 1), enriched with
 * `bronze.nppes_othername` and `bronze.dac_national_downloadable`.
 *
 * The heavy lifting (incremental Iceberg `readStream` -> `foreachBatch` ->
 * validate -> route DLQ -> `MERGE INTO` on the business key -> emit
 * `batch_history` + `merge_metrics` audit rows) is provided by the
 * [[SilverTransform]] base trait in lakehouse-common. This object supplies the
 * concrete bits: the target table, the resource type / profile, the Bronze
 * anchor stream, the MERGE business key (`id` = NPI) and `buildResourceDF`
 * (Bronze micro-batch -> FHIR DataFrame, delegating to [[Mapping]]).
 *
 * `Main` is the spark-submit entry point (class
 * `com.hilabs.lakehouse.silver.SilverFhirPractitioner.Main`): it builds the
 * session, registers the [[StreamingAuditListener]], ensures the Iceberg tables
 * exist, starts the transform and blocks on termination.
 */
object SilverFhirPractitioner extends StrictLogging {

  // ---------------------------------------------------------------------------
  // The concrete transform
  // ---------------------------------------------------------------------------

  /**
   * Practitioner transform. Default validation comes from
   * `FhirValidation.practitionerRules` (keyed on resourceType="Practitioner"):
   * id + >=1 identifier including an NPI + >=1 name + valid gender. Default
   * MERGE semantics (key on `id`, tombstone on `_is_deleted`, out-of-order
   * guard on `_src_event_ts`) come from the trait.
   */
  object Transform extends SilverTransform {
    override def targetTable: String          = Schema.TableName       // "fhir_practitioner"
    override def resourceType: String         = Schema.ResourceType    // "Practitioner"
    override def usCoreProfile: Option[String] = Some(Schema.UsCoreProfile)

    /**
     * Anchor = NPPES NPI monthly file (the cadence driver). The othername and
     * DAC tables are read as bounded snapshots inside [[buildResourceDF]] (the
     * keystone pattern), so they are not anchor streams.
     */
    override def bronzeSources: Seq[String] = Seq(
      Mapping.BronzeNppesNpi,
      Mapping.BronzeNppesOthername,
      Mapping.BronzeDacNational
    )

    /** MERGE join key on the target — `id` is the NPI. */
    override def businessKeys: Seq[String] = Seq("id")

    /** Stable query + checkpoint key + audit service name. */
    override def queryName: String = "silver-fhir-practitioner"

    override def buildResourceDF(spark: SparkSession, microBatchDF: DataFrame): DataFrame = {
      val catalog = spark.conf.get("spark.sql.defaultCatalog", "lakehouse")
      Mapping.buildPractitioner(spark, microBatchDF, catalog)
    }
  }

  // ---------------------------------------------------------------------------
  // Table bootstrap
  // ---------------------------------------------------------------------------

  /**
   * Idempotent DDL bootstrap: ensure the `silver` namespace, the target
   * `fhir_practitioner` table (from [[Schema.createTableDdl]]) and the shared
   * `fhir_dead_letters` DLQ table (appended to by [[SilverTransform.routeDlq]]).
   */
  def ensureTables(spark: SparkSession, cfg: Config.AppConfig): Unit = {
    IcebergCatalog.ensureNamespace(spark, cfg, IcebergCatalog.Namespace.Silver)

    val targetFqn = IcebergCatalog.qualifyTable(cfg, IcebergCatalog.Namespace.Silver, Schema.TableName)
    logger.info(s"Ensuring Silver table $targetFqn")
    spark.sql(Schema.createTableDdl(targetFqn))

    val deadLettersFqn =
      IcebergCatalog.qualifyTable(cfg, IcebergCatalog.Namespace.Silver, "fhir_dead_letters")
    logger.info(s"Ensuring DLQ table $deadLettersFqn")
    spark.sql(
      s"""CREATE TABLE IF NOT EXISTS $deadLettersFqn (
         |  service_name      STRING,
         |  resource_type     STRING,
         |  natural_key       STRING,
         |  validation_errors ARRAY<STRING>,
         |  raw_payload       STRING,
         |  event_ts          TIMESTAMP
         |) USING iceberg
         |PARTITIONED BY (resource_type)
         |TBLPROPERTIES ('format-version'='2')""".stripMargin
    )
  }

  // ---------------------------------------------------------------------------
  // Entry point
  // ---------------------------------------------------------------------------

  object Main extends StrictLogging {

    def main(args: Array[String]): Unit = {
      logger.info(s"Starting silver-fhir-practitioner args=${args.mkString(",")}")

      val cfg   = Config.load()
      val spark = Spark.buildSparkSession("silver-fhir-practitioner", cfg)

      // Per-app streaming knobs the Spark factory doesn't set.
      spark.conf.set("spark.sql.streaming.statefulOperator.checkCorrectness.enabled", "true")

      // Non-blocking Postgres audit logger (drains to audit_log on a daemon
      // thread; never back-pressures the stream).
      val audit = AuditLogger.init()

      // Durable batch_history trail from StreamingQueryProgress.
      StreamingAuditListener.attach(spark, audit, serviceName = Transform.serviceName)

      // Ensure namespace + target + DLQ tables before the stream starts.
      ensureTables(spark, cfg)

      val query: StreamingQuery = Try(Transform.run(spark, audit, cfg)) match {
        case Success(q) => q
        case Failure(ex) =>
          logger.error(s"Failed to start silver-fhir-practitioner: ${ex.getMessage}", ex)
          Try(audit.close())
          Try(spark.stop())
          sys.exit(1)
      }

      logger.info(s"Streaming query running: name=${query.name} id=${query.id} runId=${query.runId}")

      sys.addShutdownHook {
        logger.info(s"Shutdown hook -> stopping streaming query ${query.name}")
        Try(query.stop())
        Try(audit.close())  // flushes buffered audit rows
        Try(spark.stop())
      }

      try {
        query.awaitTermination()
        logger.info(s"Query ${query.name} terminated cleanly")
        audit.close()
      } catch {
        case ex: Throwable =>
          logger.error(s"Query ${query.name} failed: ${ex.getMessage}", ex)
          Try(audit.close())
          Try(spark.stop())
          sys.exit(1)
      }
    }
  }
}


// ---------------------------------------------------------------------------
// Top-level spark-submit entry point.
// `SilverFhirPractitioner` is an *object* with a NESTED `object Main`, which compiles to an
// instance main on `SilverFhirPractitioner$Main$` — `spark-submit` cannot launch that (it needs
// a *static* main). This top-level `object Main` (package `com.hilabs.lakehouse.silver`)
// compiles to `com.hilabs.lakehouse.silver.Main` with a static `main`, so
// `--class com.hilabs.lakehouse.silver.Main` is launchable. Mirrors the
// silver-fhir-practitioner-role / bronze-ingestor shim.
// ---------------------------------------------------------------------------
object Main {
  def main(args: Array[String]): Unit = SilverFhirPractitioner.Main.main(args)
}

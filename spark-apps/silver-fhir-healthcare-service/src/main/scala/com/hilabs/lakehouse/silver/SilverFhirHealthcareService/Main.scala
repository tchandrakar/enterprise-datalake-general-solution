package com.hilabs.lakehouse.silver.SilverFhirHealthcareService

import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.streaming.StreamingQuery

import scala.util.{Failure, Success, Try}

import com.hilabs.lakehouse.common.audit.{AuditLogger, StreamingAuditListener}
import com.hilabs.lakehouse.common.{Config, IcebergCatalog, Metrics, Spark}

/**
 * Entry point for the standalone `silver-fhir-healthcare-service`.
 *
 * One streaming query: DAC national bronze -> FHIR HealthcareService Silver.
 * This image runs exactly one resource transform (unlike the multi-table
 * gold-transformer), so there is no `--table` selector — the resource is fixed.
 *
 * Lifecycle:
 *   1. build SparkSession (lakehouse Iceberg JDBC catalog wired by Spark.scala),
 *   2. init the non-blocking Postgres [[AuditLogger]] + attach
 *      [[StreamingAuditListener]] (durable batch_history trail) and the in-memory
 *      [[Metrics]] listener (live gauges for control-plane-api),
 *   3. ensure the `silver` namespace + the target table exist (idempotent
 *      CREATE TABLE IF NOT EXISTS with the DDL from
 *      docs/03-fhir-silver-2-dac-to-fhir.md, USING iceberg, MoR TBLPROPERTIES,
 *      partition spec `truncate(2, id)`),
 *   4. start [[Transform.run]] (readStream -> foreachBatch -> validate -> MERGE
 *      -> audit) and `awaitTermination`.
 *
 * Exit codes: 0 clean shutdown; 1 failed to start / unhandled stream failure.
 */
object Main extends StrictLogging {

  private val AppName: String = "silver-fhir-healthcare-service"

  def main(argv: Array[String]): Unit = {
    logger.info(s"Starting $AppName (resource=${Schema.ResourceType} -> silver.${Schema.TableName})")

    val cfg   = Config.load()
    val spark = Spark.buildSparkSession(AppName, cfg)

    // Per-app streaming defaults the Spark factory does not set.
    spark.conf.set("spark.sql.streaming.schemaInference", "true")
    spark.conf.set("spark.sql.streaming.statefulOperator.checkCorrectness.enabled", "true")

    // Audit: durable Postgres trail. Attach the listener BEFORE starting queries
    // so the very first QueryProgress is captured. Also wire the in-memory
    // Metrics listener that control-plane-api scrapes.
    val audit = AuditLogger.init()
    StreamingAuditListener.attach(spark, audit, serviceName = Transform.serviceName)
    Metrics.attach(spark)

    // Idempotent table bootstrap (DDL faithful to the authoritative doc).
    ensureTargetTable(spark, cfg)

    audit.logEvent(
      serviceName = Transform.serviceName,
      eventType   = "service_start",
      severity    = "INFO",
      datasetId   = Some("dac_national_downloadable"),
      tableName   = Some(targetFqn(cfg)),
      payload     = Map(
        "app"          -> AppName,
        "resourceType" -> Schema.ResourceType,
        "anchorBronze" -> s"bronze.${Mapping.BronzeTable}",
        "usCoreProfile"-> Schema.UsCoreProfile
      )
    )

    val query: StreamingQuery = Try(Transform.run(spark, audit, cfg)) match {
      case Success(q) => q
      case Failure(ex) =>
        logger.error(s"$AppName: failed to start streaming query: ${ex.getMessage}", ex)
        Try(audit.close())
        Try(spark.stop())
        sys.exit(1)
    }

    logger.info(
      s"$AppName streaming query running: name=${query.name} id=${query.id} " +
        s"runId=${query.runId} target=${targetFqn(cfg)}")

    sys.addShutdownHook {
      logger.info(s"$AppName shutdown hook -> stopping query ${query.name}")
      Try(query.stop())
      Try(audit.close())   // flushes buffered audit rows
      Try(spark.stop())
    }

    try {
      query.awaitTermination()
      logger.info(s"$AppName query ${query.name} terminated cleanly")
      Try(audit.close())
      Try(spark.stop())
    } catch {
      case ex: Throwable =>
        logger.error(s"$AppName query ${query.name} failed: ${ex.getMessage}", ex)
        Try(audit.close())
        Try(spark.stop())
        sys.exit(1)
    }
  }

  /** Fully-qualified target table under the configured catalog. */
  private def targetFqn(cfg: Config.AppConfig): String =
    IcebergCatalog.qualifyTable(cfg, IcebergCatalog.Namespace.Silver, Schema.TableName)

  /**
   * Ensure the `silver` namespace + the HealthcareService table exist. The DDL
   * is the canonical one from the doc (USING iceberg, MoR TBLPROPERTIES,
   * partition `truncate(2, id)`). Safe to call on every restart.
   */
  private def ensureTargetTable(spark: SparkSession, cfg: Config.AppConfig): Unit = {
    IcebergCatalog.ensureNamespace(spark, cfg, IcebergCatalog.Namespace.Silver)
    val fqn = targetFqn(cfg)
    val ddl = Schema.createTableDdl(fqn)
    logger.info(s"Ensuring Silver table $fqn")
    logger.debug(s"DDL:\n$ddl")
    spark.sql(ddl)
  }
}

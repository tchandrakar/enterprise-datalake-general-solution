package com.hilabs.lakehouse.silver.SilverFhirLocation

import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.streaming.StreamingQuery

import scala.util.{Failure, Success, Try}

import com.hilabs.lakehouse.common.audit.{AuditLogger, StreamingAuditListener}
import com.hilabs.lakehouse.common.{Config, IcebergCatalog, Spark}

/**
 * silver-fhir-location entry point.
 *
 * Standalone Spark Structured Streaming service that projects NPPES Bronze into
 * the US Core Location Iceberg table `lakehouse.silver.fhir_location`.
 *
 * Lifecycle:
 *   1. load config + build the lakehouse-wired SparkSession
 *      (`Spark.buildSparkSession` — Iceberg JDBC catalog + S3A/MinIO).
 *   2. init the non-blocking Postgres [[AuditLogger]] and attach a
 *      [[StreamingAuditListener]] BEFORE any query starts, so the very first
 *      micro-batch's progress is captured to `audit.batch_history`.
 *   3. ensure the silver namespace + the `fhir_location` table exist
 *      (idempotent `CREATE TABLE IF NOT EXISTS` from [[Schema.createTableDdl]],
 *      `USING iceberg`, MoR TBLPROPERTIES, partition spec from the doc).
 *   4. run the [[LocationTransform]] (the base `SilverTransform.run` wires the
 *      incremental Iceberg readStream -> foreachBatch -> validate -> MERGE ->
 *      `batch_history` + `merge_metrics` + DLQ audit).
 *   5. await termination; a shutdown hook stops the query, flushes audit, stops
 *      Spark.
 *
 * Exit codes: 0 clean termination; 1 startup or streaming failure.
 */
object Main extends StrictLogging {

  /** Service name stamped on every audit row for this container. */
  val ServiceName: String = "silver-fhir-location"

  def main(argv: Array[String]): Unit = {
    val cfg   = Config.load()
    val spark = Spark.buildSparkSession(ServiceName, cfg)

    // Per-app streaming defaults the Spark factory does not set.
    spark.conf.set("spark.sql.streaming.statefulOperator.checkCorrectness.enabled", "false")

    val audit = AuditLogger.init()
    StreamingAuditListener.attach(spark, audit, serviceName = ServiceName)

    audit.logEvent(
      ServiceName, "service_starting", "INFO",
      datasetId = None, tableName = None,
      payload = Map(
        "anchorTable"    -> LocationTransform.DefaultAnchorTable,
        "secondaryTable" -> LocationTransform.DefaultSecondaryTable,
        "targetTable"    -> Schema.TableName,
        "profile"        -> Schema.ProfileUrl
      )
    )

    // (3) Ensure the silver namespace + target table.
    ensureTargetTable(spark, cfg)

    val transform = new LocationTransform()

    // (4) Start the streaming pipeline (base SilverTransform.run wires it all).
    val query: StreamingQuery = Try(transform.run(spark, audit, cfg)) match {
      case Success(q) => q
      case Failure(ex) =>
        logger.error(s"[$ServiceName] failed to start streaming query: ${ex.getMessage}", ex)
        Try(audit.logEvent(ServiceName, "service_start_failed", "ERROR",
          datasetId = None, tableName = Some(Schema.TableName),
          payload = Map("error" -> ex.getMessage)))
        Try(audit.close())
        Try(spark.stop())
        sys.exit(1)
    }

    logger.info(
      s"[$ServiceName] streaming query running: name=${query.name} id=${query.id} runId=${query.runId} " +
        s"-> ${IcebergCatalog.qualifyTable(cfg, IcebergCatalog.Namespace.Silver, Schema.TableName)}"
    )

    sys.addShutdownHook {
      logger.info(s"[$ServiceName] shutdown hook -> stopping query + flushing audit")
      Try(query.stop())
      Try(audit.close())
      Try(spark.stop())
    }

    // (5) Block on termination.
    try {
      query.awaitTermination()
      logger.info(s"[$ServiceName] query terminated cleanly")
      Try(audit.close())
      Try(spark.stop())
    } catch {
      case ex: Throwable =>
        logger.error(s"[$ServiceName] query failed: ${ex.getMessage}", ex)
        Try(audit.logEvent(ServiceName, "stream_failed", "ERROR",
          datasetId = None, tableName = Some(Schema.TableName),
          payload = Map("error" -> ex.getMessage)))
        Try(audit.close())
        Try(spark.stop())
        sys.exit(1)
    }
  }

  /**
   * Idempotently create the silver namespace and the `fhir_location` table.
   * Exposed for tests / smoke checks that want the DDL applied without running
   * the stream.
   */
  def ensureTargetTable(spark: SparkSession, cfg: Config.AppConfig): Unit = {
    IcebergCatalog.ensureNamespace(spark, cfg, IcebergCatalog.Namespace.Silver)
    val targetFqn = IcebergCatalog.qualifyTable(cfg, IcebergCatalog.Namespace.Silver, Schema.TableName)
    val ddl       = Schema.createTableDdl(targetFqn)
    logger.info(s"[$ServiceName] ensuring $targetFqn")
    logger.debug(s"[$ServiceName] DDL:\n$ddl")
    spark.sql(ddl)
  }
}

package com.hilabs.lakehouse.silver

import scala.util.Try

import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.streaming.StreamingQuery

import com.hilabs.lakehouse.common.audit.{AuditLogger, StreamingAuditListener}
import com.hilabs.lakehouse.common.{Config, IcebergCatalog, Spark}
import com.hilabs.lakehouse.silver.practitionerrole.{Schema, SilverFhirPractitionerRoleTransform}

/**
 * Standalone Spark Structured Streaming service: NPPES bronze -> FHIR R4 + US
 * Core `silver.fhir_practitioner_role` (THE JOIN resource).
 *
 * `SilverFhirPractitionerRole` is a **top-level** Scala object, so the compiler
 * emits a JVM-static `public static void main(String[])` forwarder — that is
 * what `spark-submit --class` / the JAR manifest `Main-Class` actually require
 * (a nested `object Main` would only produce an instance `main` and could not be
 * launched). The conventional entry-point alias `Main` is provided as a sibling
 * top-level object below (mirroring bronze-ingestor's `object Main` shim), so
 * either `...SilverFhirPractitionerRole` or `...silver.Main` is launchable.
 *
 * Lifecycle ([[main]] -> [[start]]):
 *   1. Build the lakehouse-wired SparkSession (`Spark.buildSparkSession`).
 *   2. Init the non-blocking Postgres [[AuditLogger]] and attach a
 *      [[StreamingAuditListener]] (durable `audit.batch_history` trail per
 *      micro-batch, independent of the explicit batch rows the transform emits).
 *   3. Ensure the `silver` namespace and the `fhir_practitioner_role` table
 *      exist (`CREATE TABLE IF NOT EXISTS` with the authoritative DDL — MoR
 *      TBLPROPERTIES, `bucket(64, practitioner.identifier.value)` partitioning).
 *   4. Start the [[SilverFhirPractitionerRoleTransform]] streaming query
 *      (incremental Iceberg read on bronze.nppes_npi_monthly -> foreachBatch ->
 *      project -> validate -> MERGE -> audit) and await termination.
 */
object SilverFhirPractitionerRole extends StrictLogging {

  /** Service / app name used for Spark appName, audit rows, checkpoints. */
  val ServiceName: String = "silver-fhir-practitioner-role"

  /**
   * The container entry point. Configuration is HOCON (`application.conf`) + env
   * overrides; `args` is currently unused. Any startup exception bubbles up so
   * `spark-submit` exits non-zero and the orchestrator restarts the container.
   */
  def main(args: Array[String]): Unit = {
    logger.info(s"Starting $ServiceName args=${args.mkString(",")}")
    val (_, query, _) = start()
    query.awaitTermination()
  }

  /**
   * Build the SparkSession, attach audit, ensure the target table, and start the
   * streaming query. Exposed (separately from [[main]]) so an integration test
   * can drive the wiring without `awaitTermination`.
   *
   * @return the SparkSession, the started [[StreamingQuery]], and the
   *         [[AuditLogger]] (so a caller can close the audit logger on shutdown).
   */
  def start(): (SparkSession, StreamingQuery, AuditLogger) = {
    val cfg: Config.AppConfig = Config.load()
    val spark: SparkSession    = Spark.buildSparkSession(ServiceName, cfg)

    val audit = AuditLogger.init()
    StreamingAuditListener.attach(spark, audit, serviceName = ServiceName)

    sys.addShutdownHook {
      logger.info(s"[$ServiceName] shutdown hook: stopping streams + closing audit")
      Try(spark.streams.active.foreach(q => Try(q.stop())))
      Try(audit.close())
      Try(spark.close())
    }

    ensureTargetTable(spark, cfg)

    audit.logEvent(
      serviceName = ServiceName,
      eventType   = "service_start",
      severity    = "INFO",
      datasetId   = None,
      tableName   = Some(IcebergCatalog.qualifyTable(cfg, IcebergCatalog.Namespace.Silver, Schema.TableName)),
      payload     = Map("resource" -> Schema.ResourceType, "bronzeAnchor" -> "nppes_npi_monthly")
    )

    val transform = new SilverFhirPractitionerRoleTransform
    val query     = transform.run(spark, audit, cfg)
    logger.info(s"[$ServiceName] streaming query started: name=${query.name} id=${query.id}")
    (spark, query, audit)
  }

  /**
   * Idempotently ensure the `silver` namespace and the
   * `silver.fhir_practitioner_role` Iceberg table exist, using the authoritative
   * DDL from [[Schema.createTableDdl]]. Safe to call on every start.
   */
  def ensureTargetTable(spark: SparkSession, cfg: Config.AppConfig): Unit = {
    IcebergCatalog.ensureNamespace(spark, cfg, IcebergCatalog.Namespace.Silver)
    val fqn = IcebergCatalog.qualifyTable(cfg, IcebergCatalog.Namespace.Silver, Schema.TableName)
    val ddl = Schema.createTableDdl(fqn)
    logger.info(s"[$ServiceName] ensuring Silver table $fqn")
    logger.debug(ddl)
    spark.sql(ddl)
  }
}

/**
 * Conventional `Main` entry-point alias. A top-level object, so it compiles to a
 * launchable `com.hilabs.lakehouse.silver.Main` with a static `main`. Delegates
 * to [[SilverFhirPractitionerRole.main]]. Mirrors the bronze-ingestor shim so
 * either spelling works at `spark-submit --class` time.
 */
object Main {
  def main(args: Array[String]): Unit = SilverFhirPractitionerRole.main(args)
}

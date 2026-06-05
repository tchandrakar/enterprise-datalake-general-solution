package com.hilabs.lakehouse.silver.SilverFhirEndpoint

import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.streaming.StreamingQuery
import org.apache.spark.sql.{DataFrame, SparkSession}

import scala.util.{Failure, Success, Try}

import com.hilabs.lakehouse.common.audit.{AuditLogger, StreamingAuditListener}
import com.hilabs.lakehouse.common.fhir.SilverTransform
import com.hilabs.lakehouse.common.{Config, DatasetId, IcebergCatalog, Spark}

/**
 * silver-fhir-endpoint streaming transform.
 *
 * Concrete [[SilverTransform]] that materialises `lakehouse.silver.fhir_endpoint`
 * (US Core Endpoint) from `bronze.nppes_endpoint` (1:1 row). All of the wired
 * pipeline — incremental Iceberg `readStream` on the anchor Bronze table,
 * `foreachBatch` -> validate -> route DLQ -> `MERGE INTO` on the business key ->
 * emit `batch_history` + `merge_metrics` audit rows — is inherited from the
 * base trait; this object supplies only the resource-specific bindings:
 *   - target table + resource type + US Core profile,
 *   - the single Bronze anchor source,
 *   - the MERGE business key (`id`),
 *   - [[buildResourceDF]] = apply the Bronze->FHIR column map ([[Mapping.project]]).
 *
 * Materialization-order note (docs/03-fhir-silver-INDEX.md): Endpoint "depends on
 * Organization for managingOrganization". That dependency is a logical Reference
 * only — we mint `Organization/<NPI>` references without reading the Organization
 * table, so there is no streaming join here; referential integrity is a
 * downstream (gold) concern. See the TODO(cross-ref) notes in [[Mapping]].
 */
object EndpointTransform extends SilverTransform {

  override def targetTable: String = Schema.TableName // "fhir_endpoint"

  override def resourceType: String = Schema.ResourceType // "Endpoint"

  override def usCoreProfile: Option[String] = Some(Schema.UsCoreProfile)

  /** Anchor (and only) Bronze source: `bronze.nppes_endpoint`. */
  override def bronzeSources: Seq[String] = Seq(DatasetId.NppesEndpoint.bronzeTable)

  /** MERGE join key on the target — the synthetic Endpoint id. */
  override def businessKeys: Seq[String] = Seq("id")

  /** Stable service / query name (also the audit `service_name`). */
  override def queryName: String = "silver-fhir-endpoint"

  /**
   * NPPES arrives monthly as a full-snapshot `overwrite`; we must NOT skip those
   * snapshots, otherwise a monthly refresh would never re-derive Endpoint.
   * (Mirrors the base default; pinned here for clarity.)
   */
  override def skipOverwriteSnapshots: Boolean = false

  /**
   * Project the Bronze `nppes_endpoint` micro-batch into the fully-formed FHIR
   * Endpoint DataFrame (payload + silver envelope), schema == [[Schema.sparkSchema]].
   * The non-anchor source list is empty, so the micro-batch is everything we need.
   */
  override def buildResourceDF(spark: SparkSession, microBatchDF: DataFrame): DataFrame = {
    // Resolve the Bronze FQN off the session's default catalog (set by
    // Spark.buildSparkSession) rather than reloading config inside the batch loop.
    val catalog = spark.conf.get("spark.sql.defaultCatalog", "lakehouse")
    val srcBronzeFqn =
      IcebergCatalog.qualifyTable(catalog, IcebergCatalog.Namespace.Bronze, bronzeSources.head)
    Mapping.project(microBatchDF, srcBronzeFqn)
  }
}

/**
 * Standalone entry point. FQN `com.hilabs.lakehouse.silver.SilverFhirEndpoint.Main`
 * (pinned as the assembly mainClass) — note `SilverFhirEndpoint` is the PACKAGE
 * here, so the spark-submit `--class` value is the dotted path with no `$`.
 */
object Main extends StrictLogging {

  def main(args: Array[String]): Unit = {
    logger.info("Starting silver-fhir-endpoint")

    val cfg   = Config.load()
    val spark = Spark.buildSparkSession(EndpointTransform.queryName, cfg)

    // Per-app streaming knobs the Spark factory does not set.
    spark.conf.set("spark.sql.streaming.schemaInference", "false")
    spark.conf.set("spark.sql.streaming.statefulOperator.checkCorrectness.enabled", "true")

    // Durable Postgres audit trail. The listener turns every StreamingQueryProgress
    // into an audit.batch_history row; the foreachBatch body (in the base trait)
    // additionally emits explicit batch_history + merge_metrics + dlq rows.
    val audit = AuditLogger.init()
    StreamingAuditListener.attach(spark, audit, serviceName = EndpointTransform.serviceName)

    // Ensure namespace + the silver table exist (idempotent; DDL from the doc).
    IcebergCatalog.ensureNamespace(spark, cfg, IcebergCatalog.Namespace.Silver)
    ensureTargetTable(spark, cfg)

    // Wire + start the streaming query (incremental Iceberg stream -> MERGE).
    val query: StreamingQuery = Try(EndpointTransform.run(spark, audit, cfg)) match {
      case Success(q) => q
      case Failure(ex) =>
        logger.error(s"Failed to start silver-fhir-endpoint stream: ${ex.getMessage}", ex)
        Try(audit.close())
        Try(spark.stop())
        sys.exit(1)
    }

    logger.info(
      s"silver-fhir-endpoint running: name=${query.name} id=${query.id} runId=${query.runId} " +
        s"target=${IcebergCatalog.qualifyTable(cfg, IcebergCatalog.Namespace.Silver, Schema.TableName)}"
    )

    sys.addShutdownHook {
      logger.info("Shutdown hook -> stopping silver-fhir-endpoint stream")
      Try(query.stop())
      Try(audit.close())
      Try(spark.stop())
    }

    try {
      query.awaitTermination()
      logger.info("silver-fhir-endpoint terminated cleanly")
      Try(audit.close())
    } catch {
      case ex: Throwable =>
        logger.error(s"silver-fhir-endpoint failed: ${ex.getMessage}", ex)
        Try(audit.close())
        Try(spark.stop())
        sys.exit(1)
    }
  }

  /**
   * Create-if-not-exists the silver.fhir_endpoint Iceberg table from the
   * authoritative DDL (USING iceberg, MoR TBLPROPERTIES, bucket(32,id) partition).
   * Exposed for the smoke test in [[SilverFhirEndpointSpec]].
   */
  def ensureTargetTable(spark: SparkSession, cfg: Config.AppConfig): Unit = {
    val fqn = IcebergCatalog.qualifyTable(cfg, IcebergCatalog.Namespace.Silver, Schema.TableName)
    val ddl = Schema.createTableSql(fqn)
    logger.info(s"Ensuring Silver table $fqn")
    logger.debug(s"DDL:\n$ddl")
    spark.sql(ddl)
  }
}

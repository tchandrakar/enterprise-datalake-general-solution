package com.hilabs.lakehouse.gold.GoldProviderDensityByCountySpecialty

import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.streaming.StreamingQuery

import scala.util.{Failure, Success, Try}

import com.hilabs.lakehouse.common.audit.{AuditLogger, StreamingAuditListener}
import com.hilabs.lakehouse.common.{Config, Metrics, Spark}

/**
 * gold-provider-density-by-county-specialty entry point — the STANDALONE Spark
 * Structured Streaming service that continuously materialises
 * `gold.provider_density_by_county_specialty`.
 *
 * One container == one streaming query (no `--gold-table` multiplexing; that
 * monolithic selector lived in the old `gold-transformer` and is being retired).
 *
 * Lifecycle:
 *   1. load config (HOCON + env overrides via lakehouse-common.Config)
 *   2. build the lakehouse SparkSession (Iceberg JDBC catalog + MinIO S3A)
 *   3. init the non-blocking Postgres [[AuditLogger]] and attach:
 *        - [[StreamingAuditListener]]  -> audit.batch_history (per micro-batch)
 *        - [[Metrics]] listener         -> control-plane-api / JMX progress
 *      (merge_metrics rows are emitted from inside the transform's foreachBatch)
 *   4. ensure namespace + `gold.provider_density_by_county_specialty`
 *      (idempotent CREATE IF NOT EXISTS)
 *   5. build the streaming query + awaitTermination
 *
 * Exit codes:
 *   0 — query terminated cleanly
 *   1 — failed to start the streaming query or the stream failed at runtime
 */
object Main extends StrictLogging {

  def main(argv: Array[String]): Unit = {
    logger.info(
      "Starting gold-provider-density-by-county-specialty (standalone) -> " +
        "gold.provider_density_by_county_specialty"
    )

    val cfg   = Config.load()
    val spark = Spark.buildSparkSession("gold-provider-density-by-county-specialty", cfg)

    // Per-app streaming defaults the Spark factory does not set.
    spark.conf.set("spark.sql.streaming.schemaInference", "true")
    spark.conf.set("spark.sql.streaming.statefulOperator.checkCorrectness.enabled", "true")

    // Non-blocking Postgres audit trail. init() never throws on a down DB; the
    // flusher retries and records are dropped (counted) rather than crashing us.
    val audit = AuditLogger.init()

    // Attach listeners BEFORE starting the query so the first batch is captured:
    //   - durable batch_history rows (audit schema)
    //   - live progress gauges (Metrics -> control-plane-api /internal/metrics/progress)
    StreamingAuditListener.attach(spark, audit, serviceName = "gold-provider-density-by-county-specialty")
    Metrics.attach(spark)

    val transform = new Transform(audit)

    // Idempotent DDL bootstrap. Safe on every (re)start.
    Schema.ensureTable(spark, cfg)

    val query: StreamingQuery = Try(transform.buildQuery(spark, cfg)) match {
      case Success(q) => q
      case Failure(ex) =>
        logger.error(s"Failed to start streaming query for ${transform.name}: ${ex.getMessage}", ex)
        Try(audit.close())
        spark.stop()
        sys.exit(1)
    }

    logger.info(
      s"gold-provider-density-by-county-specialty streaming query running: name=${query.name} " +
        s"id=${query.id} runId=${query.runId} target=${transform.targetTable(cfg)}"
    )

    // spark-submit reaps us when the process exits; make shutdown orderly so the
    // audit buffer is flushed and the query checkpoint is closed.
    sys.addShutdownHook {
      logger.info(s"Shutdown hook -> stopping streaming query ${query.name}")
      Try(query.stop())
      Try(audit.close())
      Try(spark.stop())
    }

    try {
      query.awaitTermination()
      logger.info(s"Query ${query.name} terminated cleanly")
      Try(audit.close())
      Try(spark.stop())
    } catch {
      case ex: Throwable =>
        logger.error(s"Query ${query.name} failed: ${ex.getMessage}", ex)
        Try(audit.close())
        Try(spark.stop())
        sys.exit(1)
    }
  }
}

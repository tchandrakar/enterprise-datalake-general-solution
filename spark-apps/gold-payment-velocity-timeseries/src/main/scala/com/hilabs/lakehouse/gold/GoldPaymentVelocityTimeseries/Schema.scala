package com.hilabs.lakehouse.gold.GoldPaymentVelocityTimeseries

import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.SparkSession

import com.hilabs.lakehouse.common.{Config, IcebergCatalog}

/**
 * Idempotent DDL bootstrap for `gold.payment_velocity_timeseries`.
 *
 * Authoritative spec: `docs/02-design-2-gold-use-cases.md`
 * §"gold.payment_velocity_timeseries" (DDL, partition spec, sample MERGE). The
 * time-series mart carries one row per
 * `(payment_date, manufacturer_id, recipient_primary_specialty_bucket)` rolling
 * up Open Payments dollars + counts per day — it fuels the Highcharts trend
 * widgets in the control-plane UI and the payment-anomaly ML features (a sudden
 * spike in a manufacturer x specialty cell flags a potential disclosure event).
 *
 * Conventions (shared with every Gold table in the lakehouse):
 *   - Lives in the `gold` namespace of the `lakehouse` Iceberg catalog
 *     (wired at session-build time by `lakehouse-common.Spark`).
 *   - MoR via `write.{delete,update,merge}.mode = merge-on-read` so the
 *     per-micro-batch `MERGE INTO` does not rewrite full data files.
 *   - `_gold_updated_ts` is the bookkeeping column stamped on every row write and
 *     also drives the idempotency guard in the MERGE (`src > tgt`).
 *   - Partitioning uses Iceberg hidden-partition transforms (`months(payment_date)`)
 *     so time-range pruning is clean and the layout can evolve without rewriting
 *     historical data.
 *
 * NOTE on the column set: the monolithic `gold-transformer` carried a reduced
 * 6-column shape (payment_date, manufacturer_id, recipient_specialty,
 * payment_count, total_amount, _gold_ingest_ts). This standalone split-out
 * upgrades to the FULL authoritative 11-column DDL from the design doc
 * (manufacturer_name, recipient_primary_specialty_bucket, distinct_recipient_count,
 * avg_payment_usd, rolling_7d/30d_amount_usd, zscore_vs_90d_baseline) so the
 * contract matches the spec, the top-consumer anomaly query, and the windowed
 * second pass. Every richer column is sourced inside [[Transform]] from the
 * silver FHIR PaymentNotice structs/extensions and is marked `// TODO(cross-ref)`
 * where the exact silver-fhir path is still being finalized.
 */
object Schema extends StrictLogging {

  /** Unqualified table name in the `gold` namespace. */
  val TableName: String = "payment_velocity_timeseries"

  // ---------------------------------------------------------------------------
  // Iceberg table properties (MoR). Mirrors the locked Gold table policy.
  // ---------------------------------------------------------------------------
  private val IcebergMorProps: String =
    s"""'format-version'               = '2',
       |'write.delete.mode'            = 'merge-on-read',
       |'write.update.mode'            = 'merge-on-read',
       |'write.merge.mode'             = 'merge-on-read',
       |'write.distribution-mode'      = 'hash',
       |'write.target-file-size-bytes' = '134217728',
       |'commit.retry.num-retries'     = '8'""".stripMargin

  /**
   * Column list (sans `PARTITIONED BY`) as a SQL fragment, VERBATIM from the
   * authoritative `docs/02-design-2-gold-use-cases.md` DDL. Surfaced as a public
   * `val` so the transform can advertise its own schema and tests can assert on
   * it without spinning a SparkSession.
   *
   * `rolling_7d_amount_usd` / `rolling_30d_amount_usd` / `zscore_vs_90d_baseline`
   * are left NULL by the per-batch streaming MERGE (a single daily-bucket row
   * cannot see its trailing-window neighbours) and recomputed by the windowed
   * second pass in [[Transform.foreachBatchLogic]] over the trailing 120 days —
   * exactly the two-stage pattern the spec prescribes.
   */
  val Columns: String =
    """  payment_date                          DATE,
      |  manufacturer_id                       STRING,
      |  manufacturer_name                     STRING,
      |  recipient_primary_specialty_bucket    STRING,
      |  total_amount_usd                      DECIMAL(18,2),
      |  payment_count                         BIGINT,
      |  distinct_recipient_count              INT,
      |  avg_payment_usd                       DECIMAL(18,2),
      |  rolling_7d_amount_usd                 DECIMAL(18,2),
      |  rolling_30d_amount_usd                DECIMAL(18,2),
      |  zscore_vs_90d_baseline                DECIMAL(8,3),
      |  _gold_updated_ts                      TIMESTAMP""".stripMargin

  /**
   * Iceberg `PARTITIONED BY` expression — VERBATIM from the spec:
   * `PARTITIONED BY (months(payment_date))`. Iceberg hidden partitioning on the
   * payment month gives clean time-range pruning for the dashboard/anomaly
   * queries (which always bound `payment_date`) without a manual partition
   * column, and lets the windowed second pass scan just the trailing months.
   */
  val Partition: String =
    "months(payment_date)"

  // ---------------------------------------------------------------------------
  // Public API
  // ---------------------------------------------------------------------------

  /** Qualified target table, e.g. `lakehouse.gold.payment_velocity_timeseries`. */
  def targetTable(cfg: Config.AppConfig): String =
    IcebergCatalog.qualifyTable(cfg, IcebergCatalog.Namespace.Gold, TableName)

  /** Ensure the `gold` namespace exists. */
  def ensureNamespace(spark: SparkSession, cfg: Config.AppConfig): Unit =
    IcebergCatalog.ensureNamespace(spark, cfg, IcebergCatalog.Namespace.Gold)

  /**
   * `CREATE TABLE IF NOT EXISTS gold.payment_velocity_timeseries (...)`. Safe to
   * call on every startup; creates the namespace first.
   */
  def ensureTable(spark: SparkSession, cfg: Config.AppConfig): Unit = {
    ensureNamespace(spark, cfg)
    val fqn = targetTable(cfg)
    val sql =
      s"""CREATE TABLE IF NOT EXISTS $fqn (
         |$Columns
         |) USING iceberg
         |PARTITIONED BY ($Partition)
         |TBLPROPERTIES (
         |$IcebergMorProps
         |)""".stripMargin
    logger.info(s"Ensuring Gold table $fqn")
    spark.sql(sql)
  }
}

package com.hilabs.lakehouse.gold.GoldPaymentSummaryByProviderYear

import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.SparkSession

import com.hilabs.lakehouse.common.{Config, IcebergCatalog}

/**
 * Idempotent DDL bootstrap for `gold.payment_summary_by_provider_year`.
 *
 * Authoritative spec: `docs/02-design-2-gold-use-cases.md`
 * §"gold.payment_summary_by_provider_year" (DDL, partition spec, sample MERGE).
 * The fact mart carries one row per `(npi, program_year, nature_of_payment)`
 * rolling up Open Payments dollars + counts — "how much pharma money does this
 * provider take, of what kind, and how is the trend?".
 *
 * Conventions (shared with every Gold table in the lakehouse):
 *   - Lives in the `gold` namespace of the `lakehouse` Iceberg catalog
 *     (wired at session-build time by `lakehouse-common.Spark`).
 *   - MoR via `write.{delete,update,merge}.mode = merge-on-read` so the
 *     per-micro-batch `MERGE INTO` does not rewrite full data files.
 *   - `_gold_updated_ts` is the bookkeeping column stamped on every row write and
 *     also drives the idempotency guard in the MERGE (`src > tgt`).
 *   - Partitioning uses Iceberg hidden-partition transforms so the layout can
 *     evolve without rewriting historical data.
 *
 * NOTE on the column set: the monolithic `gold-transformer` carried a reduced
 * 7-column shape (npi, program_year, nature_of_payment, total_amount,
 * payment_count, last_payment_date, _gold_ingest_ts). This standalone split-out
 * upgrades to the FULL authoritative 13-column DDL from the design doc
 * (distinct_manufacturer_count, distinct_product_count, first_payment_date,
 * largest_single_payment_usd, travel/food breakdowns, pct_of_provider_year_total)
 * so the contract matches the spec and the top-consumer query. Every richer
 * column is sourced inside [[Transform]] from the silver FHIR PaymentNotice
 * structs/extensions and is marked `// TODO(cross-ref)` where the exact
 * silver-fhir path is still being finalized.
 */
object Schema extends StrictLogging {

  /** Unqualified table name in the `gold` namespace. */
  val TableName: String = "payment_summary_by_provider_year"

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
   * `pct_of_provider_year_total` is `(this nature total) / (all-natures total)`
   * for the `(npi, program_year)` pair; it is left NULL by the per-batch MERGE
   * and recomputed by the second pass in [[Transform.foreachBatchLogic]].
   */
  val Columns: String =
    """  npi                          STRING,
      |  program_year                 INT,
      |  nature_of_payment            STRING,
      |  total_amount_usd             DECIMAL(18,2),
      |  payment_count                BIGINT,
      |  distinct_manufacturer_count  INT,
      |  distinct_product_count       INT,
      |  first_payment_date           DATE,
      |  last_payment_date            DATE,
      |  largest_single_payment_usd   DECIMAL(18,2),
      |  travel_payment_amount_usd    DECIMAL(18,2),
      |  food_payment_amount_usd      DECIMAL(18,2),
      |  pct_of_provider_year_total   DECIMAL(6,3),
      |  _gold_updated_ts             TIMESTAMP""".stripMargin

  /**
   * Iceberg `PARTITIONED BY` expression — VERBATIM from the spec:
   * `PARTITIONED BY (program_year, bucket(64, npi))`. Almost all analytics pin a
   * program year (identity partition gives full-partition prune); bucketing on
   * NPI keeps per-provider drill-downs and the MERGE join fast.
   */
  val Partition: String =
    "program_year, bucket(64, npi)"

  // ---------------------------------------------------------------------------
  // Public API
  // ---------------------------------------------------------------------------

  /** Qualified target table, e.g. `lakehouse.gold.payment_summary_by_provider_year`. */
  def targetTable(cfg: Config.AppConfig): String =
    IcebergCatalog.qualifyTable(cfg, IcebergCatalog.Namespace.Gold, TableName)

  /** Ensure the `gold` namespace exists. */
  def ensureNamespace(spark: SparkSession, cfg: Config.AppConfig): Unit =
    IcebergCatalog.ensureNamespace(spark, cfg, IcebergCatalog.Namespace.Gold)

  /**
   * `CREATE TABLE IF NOT EXISTS gold.payment_summary_by_provider_year (...)`.
   * Safe to call on every startup; creates the namespace first.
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

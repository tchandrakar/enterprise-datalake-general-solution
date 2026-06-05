package com.hilabs.lakehouse.gold.GoldProviderMlFeatures

import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.SparkSession

import com.hilabs.lakehouse.common.{Config, IcebergCatalog}

/**
 * Idempotent DDL bootstrap for `gold.provider_ml_features`.
 *
 * Authoritative spec: `docs/02-design-2-gold-use-cases.md` §"gold.provider_ml_features"
 * (DDL, partition spec, sample MERGE). The ML feature-store mart carries one row
 * per NPI with an engineered feature vector (payment intensity, specialty
 * diversity, tenure, geo signals, peer-relative metrics) consumed by downstream
 * model training / inference.
 *
 * Conventions (shared with every Gold table in the lakehouse):
 *   - Lives in the `gold` namespace of the `lakehouse` Iceberg catalog
 *     (wired at session-build time by `lakehouse-common.Spark`).
 *   - `_gold_ingest_ts` is the bookkeeping column stamped on every row write and
 *     also drives the idempotency guard in the MERGE (`src > tgt`).
 *   - Partitioning uses Iceberg hidden-partition transforms so the layout can
 *     evolve without rewriting historical data.
 *
 * Write mode — MoR (this split) vs CoW snapshots (the spec)
 * --------------------------------------------------------
 * This is the split-out of the `provider_ml_features` materialiser that lived in
 * the monolithic `gold-transformer`. The monolith's proven shape is preserved
 * verbatim so the contract (and the GoldProviderMlFeaturesSpec guardrails) stay
 * stable across the split:
 *   - a single nested `feature_vector_v1 STRUCT<…30 slots…>` column (so a
 *     column-pruning reader for any one model decodes just the slot it needs),
 *   - keyed by `npi`, partitioned `bucket(64, npi)`,
 *   - written via a **streaming MoR `MERGE INTO`** inside `foreachBatch`
 *     (`'write.{delete,update,merge}.mode' = 'merge-on-read'`).
 *
 * This is a DELIBERATE divergence from the authoritative spec, which models
 * `provider_ml_features` as a daily **CoW snapshot** table:
 * `PARTITIONED BY (snapshot_date)`, `'write.*.mode' = 'copy-on-write'`, populated
 * by a 02:00-UTC `INSERT … SELECT` CTAS, with a flat 30-column DDL
 * (`entity_type`, `years_in_practice`, `ttm_*`, `zscore_*`, `percentile_*`,
 * `payment_growth_yoy_pct`, …, `_gold_updated_ts`). The locked POC architecture
 * fixes Gold materialisers as standalone Spark **Structured Streaming** services
 * doing **MoR MERGE via foreachBatch**, and this task explicitly lifts the
 * monolith's streaming MoR transform — so we keep the streaming-MERGE shape here
 * and leave the point-in-time CoW snapshot variant to a future batch-CTAS job.
 *
 * TODO(cross-ref): if/when the point-in-time training-snapshot semantics are
 * required, add a sibling `snapshot_date DATE` leading partition column + flip
 * the table properties to copy-on-write and the writer to an `INSERT` CTAS keyed
 * by `(snapshot_date, npi)` — see the design doc's "Backfill vs streaming" table
 * (`provider_ml_features` row) and the flat-DDL column list referenced above.
 * The richer flat feature columns map 1:1 onto the nested `feature_vector_v1`
 * slots below (e.g. `ttm_payment_amount_usd` -> `payments_amount_l365d`,
 * `months_since_last_payment` -> `days_since_last_payment`/30, `num_taxonomies`,
 * `num_license_states` -> `num_states_practicing`, …).
 */
object Schema extends StrictLogging {

  /** Unqualified table name in the `gold` namespace. */
  val TableName: String = "provider_ml_features"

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

  // ---------------------------------------------------------------------------
  // Feature vector v1 — 30 concrete slots deemed useful by the data-science
  // working group. Nested as a STRUCT so the column-pruning reader for any single
  // model can decode just the slot it needs. The order here MUST match the order
  // the struct is assembled in Transform.foreachBatchLogic.
  // ---------------------------------------------------------------------------
  val MlFeatureVectorV1: String =
    """STRUCT<
      |  years_since_enumeration:           INT,
      |  num_taxonomies:                    INT,
      |  num_locations:                     INT,
      |  num_endpoints:                     INT,
      |  is_organization:                   BOOLEAN,
      |  dac_enrolled:                      BOOLEAN,
      |  telehealth_offered:                BOOLEAN,
      |  mips_score:                        DECIMAL(5,2),
      |  payments_count_l365d:              BIGINT,
      |  payments_amount_l365d:             DECIMAL(18,2),
      |  num_distinct_manufacturers_l365d:  BIGINT,
      |  payments_count_l90d:               BIGINT,
      |  payments_amount_l90d:              DECIMAL(18,2),
      |  num_distinct_payment_natures_l365d: BIGINT,
      |  avg_payment_amount_l365d:          DECIMAL(18,2),
      |  max_payment_amount_l365d:          DECIMAL(18,2),
      |  days_since_last_payment:           INT,
      |  is_high_volume_prescriber:         BOOLEAN,
      |  is_specialty_match_rare:           BOOLEAN,
      |  num_states_practicing:             INT,
      |  num_counties_practicing:           INT,
      |  has_npi_dac_match:                 BOOLEAN,
      |  has_npi_payments_match:            BOOLEAN,
      |  primary_taxonomy_code:             STRING,
      |  primary_state:                     STRING,
      |  primary_county:                    STRING,
      |  organization_count_aff:            INT,
      |  num_endpoint_protocols:            INT,
      |  num_languages_spoken:              INT,
      |  data_quality_score:                DECIMAL(5,2)
      |>""".stripMargin

  /**
   * Column list (sans `PARTITIONED BY`) as a SQL fragment. Surfaced as a public
   * `val` so the transform can advertise its own schema and tests can assert on
   * it without spinning a SparkSession.
   */
  val Columns: String =
    s"""  npi                STRING,
       |  feature_vector_v1  $MlFeatureVectorV1,
       |  _gold_ingest_ts    TIMESTAMP""".stripMargin

  /**
   * Iceberg `PARTITIONED BY` expression.
   *
   * `bucket(64, npi)` keeps the dominant point-lookup-by-NPI MERGE join fast and
   * spreads the ~9.5M-NPI feature table evenly across files. Preserved verbatim
   * from the monolith.
   *
   * TODO(cross-ref): the authoritative spec partitions by `(snapshot_date)` for
   * point-in-time training reproducibility. Switch to `days(snapshot_date),
   * bucket(64, npi)` together with the CoW-snapshot rework described in the class
   * docstring above if/when that batch-CTAS variant is built.
   */
  val Partition: String =
    "bucket(64, npi)"

  // ---------------------------------------------------------------------------
  // Public API
  // ---------------------------------------------------------------------------

  /** Qualified target table, e.g. `lakehouse.gold.provider_ml_features`. */
  def targetTable(cfg: Config.AppConfig): String =
    IcebergCatalog.qualifyTable(cfg, IcebergCatalog.Namespace.Gold, TableName)

  /** Ensure the `gold` namespace exists. */
  def ensureNamespace(spark: SparkSession, cfg: Config.AppConfig): Unit =
    IcebergCatalog.ensureNamespace(spark, cfg, IcebergCatalog.Namespace.Gold)

  /**
   * `CREATE TABLE IF NOT EXISTS gold.provider_ml_features (...)`. Safe to call on
   * every startup; creates the namespace first.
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

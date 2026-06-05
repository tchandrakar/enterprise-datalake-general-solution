package com.hilabs.lakehouse.gold.GoldProviderDensityByCountySpecialty

import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.SparkSession

import com.hilabs.lakehouse.common.{Config, IcebergCatalog}

/**
 * Idempotent DDL bootstrap for `gold.provider_density_by_county_specialty`.
 *
 * Authoritative spec: `docs/02-design-2-gold-use-cases.md`
 * §"gold.provider_density_by_county_specialty" (DDL, partition spec, sample
 * MERGE). The mart carries provider supply density at `(state, county,
 * taxonomy/specialty)` grain — "where are the shortages?" workforce analytics,
 * network-adequacy scoring and payer market-entry decisions. It powers the
 * "specialty gap" choropleth on the control-plane UI.
 *
 * Conventions (shared with every Gold table in the lakehouse):
 *   - Lives in the `gold` namespace of the `lakehouse` Iceberg catalog
 *     (wired at session-build time by `lakehouse-common.Spark`).
 *   - MoR via `write.{delete,update,merge}.mode = merge-on-read` so the
 *     per-micro-batch `MERGE INTO` does not rewrite full data files.
 *   - `_gold_ingest_ts` is the bookkeeping column stamped on every row write and
 *     also drives the idempotency guard in the MERGE (`src > tgt`).
 *   - Partitioning uses Iceberg hidden-partition transforms so the layout can
 *     evolve without rewriting historical data. The spec partitions by
 *     `state_code` (geographic queries pivot by state first); the monolith
 *     realised that intent with `truncate(2, state)`, preserved verbatim here.
 *
 * NOTE on the column set: this is the split-out of the
 * `provider_density_by_county_specialty` materialiser that lived in the
 * monolithic `gold-transformer`. Its proven column list + `truncate(2, state)`
 * partition spec are preserved verbatim so the contract (and the
 * GoldProviderDensityByCountySpecialtySpec guardrails) stay stable across the
 * split.
 *
 * TODO(cross-ref): the authoritative `docs/02-design-2-gold-use-cases.md` DDL
 * specifies a richer denormalised shape sourced from a `silver.provider_master`
 * roll-up (which, in the locked one-table-per-FHIR-resource Silver, is composed
 * on the fly from fhir_practitioner_role + fhir_location + a static county_dim):
 *   state_code, county_fips, county_name, primary_specialty_bucket,
 *   provider_count, individual_provider_count, organization_count, group_count,
 *   telehealth_provider_count, median_years_in_practice, pct_accepting_assignment,
 *   population_2020 (joined static dim), providers_per_100k (= 100k * count /
 *   population_2020), rank_within_state (dense_rank by providers_per_100k),
 *   _gold_updated_ts.
 * Those columns each depend on (a) a static `ref.county_dim` (county_fips ->
 * county_name + population_2020) and (b) flat silver-fhir convenience columns
 * (entity_type, group_pac_id, telehealth_flag, graduation_year,
 * assignment_indicator, county_fips) whose final names are still being finalized
 * in the silver-transformer split. Add them here — together with the
 * county_dim join + rank window in [[Transform]] — once those land, so the table
 * never gains an unpopulated column. The grain mapping is:
 *   spec `county_fips`              <- (state, county) until county_fips surfaces
 *   spec `primary_specialty_bucket` <- taxonomy_code (raw NUCC code) until the
 *                                      coarse specialty_bucket(...) UDF lands.
 */
object Schema extends StrictLogging {

  /** Unqualified table name in the `gold` namespace. */
  val TableName: String = "provider_density_by_county_specialty"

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
   * Column list (sans `PARTITIONED BY`) as a SQL fragment. Surfaced as a public
   * `val` so the transform can advertise its own schema and tests can assert on
   * it without spinning a SparkSession.
   *
   * Preserved from the monolith: the non-additive `(state, county,
   * taxonomy_code)` grain with DISTINCT-NPI `provider_count` /
   * `active_provider_count`. See the object-level TODO(cross-ref) for the richer
   * spec DDL that is intentionally NOT added yet (each extra column blocks on a
   * silver-fhir flat column or the static ref.county_dim).
   */
  val Columns: String =
    """  state                  STRING,
      |  county                 STRING,
      |  taxonomy_code          STRING,
      |  provider_count         BIGINT,
      |  active_provider_count  BIGINT,
      |  _gold_ingest_ts        TIMESTAMP""".stripMargin

  /**
   * Iceberg `PARTITIONED BY` expression.
   *
   * The authoritative spec partitions by `state_code` because geographic queries
   * almost always pivot by state first. The monolith realised that intent with
   * `truncate(2, state)` — a 2-char state-prefix transform that gives clean
   * per-state pruning without a manual partition column. Preserved as-is.
   *
   * TODO(cross-ref): once a canonical `state_code` (2-letter USPS) column is
   * guaranteed by the silver layer, this can become `identity(state)`.
   */
  val Partition: String =
    "truncate(2, state)"

  // ---------------------------------------------------------------------------
  // Public API
  // ---------------------------------------------------------------------------

  /** Qualified target table, e.g. `lakehouse.gold.provider_density_by_county_specialty`. */
  def targetTable(cfg: Config.AppConfig): String =
    IcebergCatalog.qualifyTable(cfg, IcebergCatalog.Namespace.Gold, TableName)

  /** Ensure the `gold` namespace exists. */
  def ensureNamespace(spark: SparkSession, cfg: Config.AppConfig): Unit =
    IcebergCatalog.ensureNamespace(spark, cfg, IcebergCatalog.Namespace.Gold)

  /**
   * `CREATE TABLE IF NOT EXISTS gold.provider_density_by_county_specialty (...)`.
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

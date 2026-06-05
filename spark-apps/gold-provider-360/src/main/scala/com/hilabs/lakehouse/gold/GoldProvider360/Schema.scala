package com.hilabs.lakehouse.gold.GoldProvider360

import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.SparkSession

import com.hilabs.lakehouse.common.{Config, IcebergCatalog}

/**
 * Idempotent DDL bootstrap for `gold.provider_360`.
 *
 * Authoritative spec: `docs/02-design-2-gold-use-cases.md` §"gold.provider_360"
 * (DDL, partition spec, sample MERGE). The wide-row "single pane of glass" mart
 * carries one row per NPI rolling up identity, location, specialty, MIPS quality
 * signals, lifetime Open Payments totals and group affiliation.
 *
 * Conventions (shared with every Gold table in the lakehouse):
 *   - Lives in the `gold` namespace of the `lakehouse` Iceberg catalog
 *     (wired at session-build time by `lakehouse-common.Spark`).
 *   - MoR via `write.{delete,update,merge}.mode = merge-on-read` so the
 *     per-micro-batch `MERGE INTO` does not rewrite full data files.
 *   - `_gold_ingest_ts` is the bookkeeping column stamped on every row write and
 *     also drives the idempotency guard in the MERGE (`src > tgt`).
 *   - Partitioning uses Iceberg hidden-partition transforms so the layout can
 *     evolve without rewriting historical data.
 *
 * NOTE on the column set: this is the split-out of the `provider_360` materialiser
 * that lived in the monolithic `gold-transformer`; its proven column list +
 * `bucket(64, npi), truncate(2, primary_practice_state)` partition spec are
 * preserved verbatim so the contract (and the GoldProvider360Spec guardrails)
 * stay stable across the split. Where the authoritative spec's richer DDL adds
 * columns (entity_type, group affiliation, license_states, …) the mapping is
 * marked `// TODO(cross-ref)` against the silver-fhir DDLs and will be filled in
 * once those column names are finalized.
 */
object Schema extends StrictLogging {

  /** Unqualified table name in the `gold` namespace. */
  val TableName: String = "provider_360"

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
   * TODO(cross-ref): the authoritative `docs/02-design-2-gold-use-cases.md` DDL
   * additionally specifies entity_type / display_name / credential / gender /
   * secondary_specialties / primary_taxonomy / license_states / group_pac_id /
   * group_name / group_size / hospital_affiliations / medical_school /
   * graduation_year / years_in_practice / telehealth_flag / is_sole_proprietor /
   * enumeration_date / is_active / lifetime_distinct_manufacturers /
   * _silver_snapshot_id. They are intentionally NOT added yet — each maps to a
   * silver-fhir column whose final name is still being finalized in the
   * silver-transformer split. Add them here (and to the SELECT in Transform)
   * together with the column rebinding, so the table never gains an unpopulated
   * column.
   */
  val Columns: String =
    """  npi                                 STRING,
      |  legal_name                          STRING,
      |  organization_name                   STRING,
      |  primary_specialty                   STRING,
      |  primary_practice_state              STRING,
      |  primary_practice_county             STRING,
      |  taxonomies                          ARRAY<STRING>,
      |  locations                           ARRAY<STRUCT<state: STRING, postal_code: STRING, location_id: STRING>>,
      |  endpoints                           ARRAY<STRING>,
      |  dac_enrolled                        BOOLEAN,
      |  mips_score                          DECIMAL(5,2),
      |  payments_received_count_lifetime    BIGINT,
      |  payments_received_amount_lifetime   DECIMAL(18,2),
      |  last_payment_date                   DATE,
      |  _gold_ingest_ts                     TIMESTAMP""".stripMargin

  /**
   * Iceberg `PARTITIONED BY` expression.
   *
   * The authoritative spec partitions by `(primary_specialty_bucket, state_code)`
   * because analysts filter by specialty + state >90% of the time. The monolith
   * realised that intent with `bucket(64, npi), truncate(2, primary_practice_state)`
   * — NPI bucketing keeps the dominant point-lookup-by-NPI MERGE join fast while
   * `truncate(2, state)` gives the state-prefix pruning. Preserved as-is.
   *
   * TODO(cross-ref): if a coarse `primary_specialty_bucket` column is added per
   * the spec, switch the first transform to `identity(primary_specialty_bucket)`.
   */
  val Partition: String =
    "bucket(64, npi), truncate(2, primary_practice_state)"

  // ---------------------------------------------------------------------------
  // Public API
  // ---------------------------------------------------------------------------

  /** Qualified target table, e.g. `lakehouse.gold.provider_360`. */
  def targetTable(cfg: Config.AppConfig): String =
    IcebergCatalog.qualifyTable(cfg, IcebergCatalog.Namespace.Gold, TableName)

  /** Ensure the `gold` namespace exists. */
  def ensureNamespace(spark: SparkSession, cfg: Config.AppConfig): Unit =
    IcebergCatalog.ensureNamespace(spark, cfg, IcebergCatalog.Namespace.Gold)

  /**
   * `CREATE TABLE IF NOT EXISTS gold.provider_360 (...)`. Safe to call on every
   * startup; creates the namespace first.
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

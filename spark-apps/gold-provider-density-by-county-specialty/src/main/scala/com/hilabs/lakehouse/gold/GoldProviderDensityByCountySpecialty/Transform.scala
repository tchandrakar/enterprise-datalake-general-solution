package com.hilabs.lakehouse.gold.GoldProviderDensityByCountySpecialty

import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.apache.spark.sql.{Column, DataFrame, SparkSession}

import scala.util.control.NonFatal

import com.hilabs.lakehouse.common.audit.AuditLogger
import com.hilabs.lakehouse.common.{Checkpoints, Config, IcebergCatalog, MergeHelpers}

/**
 * The `gold.provider_density_by_county_specialty` materialiser — per
 * `(state, county, taxonomy_code)` provider-supply counts. Powers the
 * "specialty gap" choropleth on the control-plane UI and feeds the
 * network-adequacy / underserved-area analytics.
 *
 * Lifted (logic-wise) from the monolithic `gold-transformer`'s
 * `GoldProviderDensityByCountySpecialty` transform; the structural changes are
 * that this is now a standalone streaming app, it reads the real nested FHIR
 * structs out of `silver.fhir_practitioner_role` (rather than assuming flat
 * convenience columns), and it emits its own `audit.merge_metrics` rows.
 *
 * Streaming shape
 * ---------------
 * The driving stream is `silver.fhir_practitioner_role` read as an Iceberg
 * incremental-snapshot stream. The aggregation is NON-ADDITIVE (DISTINCT NPIs
 * per cell), so we cannot simply sum deltas: instead each micro-batch derives
 * the set of `(state, county, taxonomy_code)` triples it touched, then
 * re-aggregates those triples from the FULL silver table in batch mode. Iceberg
 * snapshot isolation keeps each cell's count internally consistent within a
 * single batch, and MoR MERGE makes the per-cell re-MERGE cheap. Any staleness
 * self-heals on the next micro-batch.
 *
 * MERGE key: `(state, county, taxonomy_code)`. Idempotency guard:
 * `src._gold_ingest_ts > tgt._gold_ingest_ts`.
 *
 * Audit
 * -----
 *   - `audit.batch_history` rows are produced by the shared
 *     [[com.hilabs.lakehouse.common.audit.StreamingAuditListener]] attached in
 *     [[Main]] (one row per `StreamingQueryProgress`).
 *   - `audit.merge_metrics` rows are emitted here from inside `foreachBatch`,
 *     reading the Iceberg snapshot-summary deltas committed by the MERGE.
 */
final class Transform(audit: AuditLogger) extends StrictLogging {

  import Transform._

  /** Logical name — checkpoint key, audit service/query name. */
  val name: String        = "provider_density_by_county_specialty"
  val serviceName: String = "gold-provider-density-by-county-specialty"
  def queryName: String   = s"gold_$name"

  def targetTable(cfg: Config.AppConfig): String =
    Schema.targetTable(cfg)

  /**
   * Checkpoint under
   * `s3a://warehouse/_checkpoints/gold-provider-density-by-county-specialty/lakehouse_gold_provider_density_by_county_specialty`.
   */
  def checkpointLocation(cfg: Config.AppConfig): String =
    Checkpoints.locationFor(serviceName, s"lakehouse_gold_$name", cfg)

  // ---------------------------------------------------------------------------
  // Streaming wiring
  // ---------------------------------------------------------------------------

  /**
   * The streaming source: incremental snapshots of
   * `silver.fhir_practitioner_role`. We project down to just the grain columns
   * (state, county, taxonomy_code) needed to compute "which cells changed"; the
   * substantive DISTINCT-NPI re-aggregation happens batch-side in
   * [[foreachBatchLogic]].
   */
  def sourceStream(spark: SparkSession, cfg: Config.AppConfig): DataFrame = {
    val roleStream = spark.readStream
      .format("iceberg")
      .option("stream-from-timestamp", "0")
      .table(SilverSources.PractitionerRole)

    projectGrain(roleStream)
      .filter(col("state").isNotNull && col("county").isNotNull && col("taxonomy_code").isNotNull)
  }

  /** Build + start the streaming query (update mode, processing-time trigger). */
  def buildQuery(spark: SparkSession, cfg: Config.AppConfig): StreamingQuery =
    sourceStream(spark, cfg).writeStream
      .queryName(queryName)
      .option("checkpointLocation", checkpointLocation(cfg))
      .outputMode("update")
      .trigger(Trigger.ProcessingTime(cfg.streaming.triggerProcessingTime))
      .foreachBatch(foreachBatchLogic(spark, cfg) _)
      .start()

  // ---------------------------------------------------------------------------
  // Per-batch logic — find touched cells, re-aggregate DISTINCT NPIs, MERGE,
  // emit merge_metrics.
  // ---------------------------------------------------------------------------
  def foreachBatchLogic(spark: SparkSession, cfg: Config.AppConfig)(
    batchDf: DataFrame,
    batchId: Long
  ): Unit = {
    val targetFqn = targetTable(cfg)

    if (batchDf.isEmpty) {
      logger.info(s"[$name] batch=$batchId empty - skipping")
      return
    }

    val viewName = s"src_density_b$batchId"

    // The set of (state, county, taxonomy_code) cells this batch perturbed. The
    // batch stream is already projected/filtered to the grain in sourceStream.
    val touchedKeys = batchDf
      .select("state", "county", "taxonomy_code")
      .distinct()
      .cache()
    val touchedCount = touchedKeys.count()
    logger.info(s"[$name] batch=$batchId touched_cells=$touchedCount")

    // Full-table (batch-mode) read of the role table. The inner join against the
    // touched cells pushes the (state, county, taxonomy_code) predicate down so
    // we only re-aggregate the cells that actually changed, while still counting
    // DISTINCT NPIs across the WHOLE table for those cells (the count is
    // non-additive — we cannot derive it from the micro-batch alone).
    val roles = spark.read.format("iceberg").table(SilverSources.PractitionerRole)

    val rolled = projectRollupInputs(roles)
      .filter(col("state").isNotNull && col("county").isNotNull && col("taxonomy_code").isNotNull)
      // Tombstoned (soft-deleted) silver rows must not inflate the supply count.
      .filter(coalesce(col("_is_deleted"), lit(false)) === false)
      .join(touchedKeys, Seq("state", "county", "taxonomy_code"), "inner")
      .groupBy("state", "county", "taxonomy_code")
      .agg(
        countDistinct(col("npi")).as("provider_count"),
        countDistinct(when(col("is_active") === true, col("npi"))).as("active_provider_count")
      )
      .withColumn("_gold_ingest_ts", current_timestamp())

    rolled.createOrReplaceTempView(viewName)

    val sql = mergeSql(cfg, viewName)
    logger.debug(s"[$name] MERGE SQL:\n$sql")

    val before = latestSnapshot(spark, targetFqn)
    spark.sql(sql)
    val after = latestSnapshot(spark, targetFqn)

    emitMergeMetrics(targetFqn, batchId, before, after)

    touchedKeys.unpersist(blocking = false)
    logger.info(s"[$name] batch=$batchId merged into $targetFqn")
  }

  // ---------------------------------------------------------------------------
  // MERGE SQL
  // ---------------------------------------------------------------------------
  def mergeSql(cfg: Config.AppConfig, sourceViewName: String): String = {
    val spec = MergeHelpers.MergeSpec(
      target      = targetTable(cfg),
      businessKey = Seq("state", "county", "taxonomy_code"),
      nonKeyColumns = Seq(
        "provider_count",
        "active_provider_count",
        "_gold_ingest_ts"
      ),
      updateCondition = Some("src._gold_ingest_ts > tgt._gold_ingest_ts")
    )
    MergeHelpers.buildMergeSqlFromView(spec, sourceViewName)
  }

  // ---------------------------------------------------------------------------
  // merge_metrics emission — derive insert/update/delete row deltas from the
  // Iceberg snapshot summary that the MERGE just committed.
  // ---------------------------------------------------------------------------

  /**
   * Read the latest snapshot (id + the per-commit record counters from its
   * `summary` map) for `fqn`, or `None` if the table has no snapshot yet
   * (first-ever batch before any MERGE commit). Defensive: any failure degrades
   * to `None` rather than failing the batch.
   */
  private def latestSnapshot(spark: SparkSession, fqn: String): Option[SnapshotStat] =
    try {
      val rows = spark
        .sql(s"SELECT snapshot_id, summary FROM $fqn.snapshots ORDER BY committed_at DESC LIMIT 1")
        .collect()
      rows.headOption.map { r =>
        val summary: Map[String, String] =
          Option(r.getMap[String, String](1)).map(_.toMap).getOrElse(Map.empty)
        def long(k: String): Long = summary.get(k).flatMap(_.toLongOption).getOrElse(0L)
        SnapshotStat(
          snapshotId = r.getLong(0),
          added      = long("added-records"),
          updated    = long("updated-records"),
          deleted    = long("deleted-records")
        )
      }
    } catch {
      case NonFatal(e) =>
        logger.debug(s"[$name] could not read snapshot for $fqn: ${e.getMessage}")
        None
    }

  /**
   * Compute rows_inserted / rows_updated / rows_deleted from the snapshot the
   * MERGE just committed and emit one `audit.merge_metrics` row.
   *
   * The commit happened iff the latest snapshot id advanced from `before` to
   * `after`; if it didn't, the MERGE was a no-op and we emit nothing. We read
   * the per-commit counters from the new snapshot's summary, mirroring the
   * lakehouse-common `SilverTransform` mapping so merge_metrics semantics stay
   * uniform across silver + gold services:
   *   - `added-records`   -> rows_inserted
   *   - `updated-records` -> rows_updated (0 when Iceberg does not surface it)
   *   - `deleted-records`  -> rows_deleted
   * This is best-effort accounting for the POC; exact MERGE row stats would
   * require the DataFrame-level MERGE result API (not available for SQL MERGE).
   */
  private def emitMergeMetrics(
    fqn:     String,
    batchId: Long,
    before:  Option[SnapshotStat],
    after:   Option[SnapshotStat]
  ): Unit = {
    val committed = after.exists(a => !before.exists(_.snapshotId == a.snapshotId))
    after match {
      case Some(a) if committed =>
        try
          audit.logMerge(
            serviceName  = serviceName,
            targetTable  = fqn,
            batchId      = batchId.toString,
            rowsInserted = a.added,
            rowsUpdated  = a.updated,
            rowsDeleted  = a.deleted
          )
        catch {
          case NonFatal(e) =>
            logger.warn(s"[$name] failed to emit merge_metrics for batch=$batchId: ${e.getMessage}")
        }

        logger.info(
          s"[$name] batch=$batchId merge_metrics inserted=${a.added} updated=${a.updated} " +
            s"deleted=${a.deleted} (snapshot=${a.snapshotId})"
        )
      case _ =>
        logger.debug(s"[$name] batch=$batchId committed no new snapshot - skipping merge_metrics")
    }
  }
}

object Transform {

  /** FQNs of the canonical Silver FHIR tables we read from. */
  object SilverSources {
    val PractitionerRole =
      IcebergCatalog.qualifyTable("lakehouse", IcebergCatalog.Namespace.Silver, "fhir_practitioner_role")

    val All: Seq[String] = Seq(PractitionerRole)
  }

  /** Per-commit Iceberg snapshot counters used to derive merge_metrics. */
  private final case class SnapshotStat(snapshotId: Long, added: Long, updated: Long, deleted: Long)

  // ---------------------------------------------------------------------------
  // FHIR-struct extraction — the grain columns this mart aggregates on.
  // ---------------------------------------------------------------------------
  //
  // silver.fhir_practitioner_role stores US Core PractitionerRole as nested FHIR
  // structs (see silver-fhir-practitioner-role/Schema.scala), NOT flat columns.
  // The expressions below pull the flat grain out of those structs. They are the
  // sensible defaults; each is marked TODO(cross-ref) because the silver-fhir
  // mappers are expected to additionally surface flat convenience columns
  // (npi/state/county/taxonomy_code/is_active) whose final names are still being
  // finalized. Rebind mechanically to the flat columns once they land — the
  // (state, county, taxonomy_code) grain + DISTINCT-NPI counts are fixed.

  /**
   * NPI of the practitioner the role binds. PractitionerRole.practitioner is a
   * FHIR Reference; the NPPES->FHIR mapper sets its `identifier` to
   * `{system: http://hl7.org/fhir/sid/us-npi, value: <10-digit NPI>}`.
   *
   * TODO(cross-ref): if the silver layer surfaces a flat `npi` column, replace
   * with `col("npi")`.
   */
  private def npiExpr: Column = col("practitioner.identifier.value").as("npi")

  /**
   * Practice state (2-letter USPS), uppercased. FHIR PractitionerRole has no
   * first-class address; the practice geography lives on the referenced
   * Location. In the locked one-table-per-resource Silver, the
   * silver-fhir-practitioner-role mapper denormalises the primary Location's
   * `address.state` onto the role row as an `extension[*].valueString` keyed by
   * a HiLabs URL, so this mart needs no Location join.
   *
   * TODO(cross-ref): confirm the practice-state surface. Sensible default: the
   * first extension whose url ends with `practice-state`. Once the silver layer
   * surfaces a flat `state` (or joins fhir_location), replace with `col("state")`
   * / a Location join on `location[0].identifier.value`.
   */
  private def stateExpr: Column = upper(trim(extByUrlSuffix("practice-state"))).as("state")

  /**
   * Practice county name. Same provenance as [[stateExpr]] — denormalised from
   * the primary Location's `address.district` (FHIR's county field) onto the
   * role row as an extension valueString.
   *
   * TODO(cross-ref): the authoritative spec keys density on `county_fips`
   * (5-digit FIPS) joined to `ref.county_dim` for `county_name` +
   * `population_2020`. We default to the county NAME from the denormalised
   * extension until (a) a flat `county_fips` column and (b) the static
   * county_dim land; at that point swap to `county_fips` and add the dim join +
   * `providers_per_100k` / `rank_within_state`.
   */
  private def countyExpr: Column = trim(extByUrlSuffix("practice-county")).as("county")

  /**
   * Primary taxonomy / specialty code (NUCC). PractitionerRole.specialty is an
   * array of CodeableConcept; the primary taxonomy is the first coding's code.
   *
   * TODO(cross-ref): the authoritative spec groups by `primary_specialty_bucket`
   * (a coarse bucket from a `specialty_bucket(primary_specialty)` UDF), not the
   * raw NUCC code. We default to the raw `taxonomy_code` until that bucketing UDF
   * + a flat column land; then wrap this in the bucketer.
   */
  private def taxonomyExpr: Column =
    element_at(col("specialty"), 1)("coding")(0)("code").as("taxonomy_code")

  /**
   * Whether the role is currently active. PractitionerRole.active is a
   * first-class boolean in US Core; treat null as inactive.
   *
   * TODO(cross-ref): if the silver layer renames this to a flat `is_active`,
   * replace `col("active")` accordingly.
   */
  private def isActiveExpr: Column = coalesce(col("active"), lit(false)).as("is_active")

  /**
   * The first `extension[*].valueString` whose `url` ends with `suffix`, or NULL
   * if none matches. Implemented as a single Spark SQL `expr` over the FHIR
   * `extension` array (HOF `filter` + `transform`) so there is no dependency on a
   * particular `functions.filter(Column, Column => Column)` overload, and the SQL
   * stays readable next to the silver-fhir mappers that produce these extensions.
   */
  private def extByUrlSuffix(suffix: String): Column = {
    require(suffix.matches("[A-Za-z0-9._-]+"), s"unexpected extension url suffix: $suffix")
    expr(
      s"""element_at(
         |  transform(
         |    filter(extension, e -> e.url IS NOT NULL AND e.url LIKE '%$suffix'),
         |    e -> e.valueString
         |  ),
         |  1
         |)""".stripMargin
    )
  }

  /**
   * Project the streaming micro-batch down to the `(state, county,
   * taxonomy_code)` grain used to detect which cells changed.
   */
  def projectGrain(df: DataFrame): DataFrame =
    df.select(stateExpr, countyExpr, taxonomyExpr)

  /**
   * Project the full-table read down to the columns the DISTINCT-NPI roll-up
   * needs: the grain + npi + is_active + the tombstone flag.
   */
  def projectRollupInputs(df: DataFrame): DataFrame =
    df.select(
      npiExpr,
      stateExpr,
      countyExpr,
      taxonomyExpr,
      isActiveExpr,
      coalesce(col("_is_deleted"), lit(false)).as("_is_deleted")
    )
}

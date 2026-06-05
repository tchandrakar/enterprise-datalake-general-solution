package com.hilabs.lakehouse.gold.GoldProviderMlFeatures

import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.apache.spark.sql.{Column, DataFrame, SparkSession}

import scala.util.control.NonFatal

import com.hilabs.lakehouse.common.audit.AuditLogger
import com.hilabs.lakehouse.common.{Checkpoints, Config, IcebergCatalog, MergeHelpers}

/**
 * The `gold.provider_ml_features` materialiser — one row per NPI carrying a
 * 30-dim engineered feature vector (`feature_vector_v1`) consumed by downstream
 * model training / inference: tenure, taxonomy/geo diversity, endpoint reach,
 * DAC/MIPS quality signals, and rolling Open-Payments intensity windows.
 *
 * Lifted (logic-wise) from the monolithic `gold-transformer`'s
 * `GoldProviderMlFeatures` transform; the only structural changes are that this
 * is now a standalone streaming app with its own MERGE-metrics audit emission,
 * and the silver source FQNs come from [[Transform.SilverSources]].
 *
 * Streaming shape
 * ---------------
 * The driving stream is `silver.fhir_practitioner` read as an Iceberg
 * incremental-snapshot stream. The micro-batch only carries the NPIs touched
 * since the last committed snapshot; the feature vector itself is rebuilt from
 * the full Silver layer for exactly those NPIs inside `foreachBatch`, where we
 * are free to read the other Silver tables in batch mode and predicate-prune
 * them against the touched NPIs. "Re-derive the touched NPIs from the full
 * Silver history" (carried over verbatim from the monolith) keeps every feature
 * equal to the union of all rows ever seen and makes the MERGE naturally
 * idempotent under NPPES weekly deltas / Open Payments re-delivery — a replayed
 * batch recomputes the same vector rather than skewing a rolling window. Driving
 * off a single stream keeps offset/watermark bookkeeping trivial: any staleness
 * on a joined reference table self-heals on the next micro-batch.
 *
 * MERGE key: `npi`. Idempotency guard: `src._gold_ingest_ts > tgt._gold_ingest_ts`.
 *
 * Write mode: streaming MoR `MERGE INTO` via `foreachBatch`. This DELIBERATELY
 * diverges from the design doc, which models `provider_ml_features` as a daily
 * CoW snapshot (`PARTITIONED BY (snapshot_date)`, 02:00-UTC CTAS) — see the
 * [[Schema]] docstring for the rationale and the TODO(cross-ref) to add the
 * point-in-time snapshot variant later.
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
  val name: String        = "provider_ml_features"
  val serviceName: String = "gold-provider-ml-features"
  def queryName: String   = s"gold_$name"

  def targetTable(cfg: Config.AppConfig): String =
    Schema.targetTable(cfg)

  /**
   * Checkpoint under
   * `s3a://warehouse/_checkpoints/gold-provider-ml-features/lakehouse_gold_provider_ml_features`.
   */
  def checkpointLocation(cfg: Config.AppConfig): String =
    Checkpoints.locationFor(serviceName, s"lakehouse_gold_$name", cfg)

  // ---------------------------------------------------------------------------
  // Streaming wiring
  // ---------------------------------------------------------------------------

  /**
   * The streaming source: incremental snapshots of `silver.fhir_practitioner`.
   * We project down to just the change key (`npi`) so the planner prunes the
   * rest; the substantive feature build happens batch-side in
   * [[foreachBatchLogic]].
   */
  def sourceStream(spark: SparkSession, cfg: Config.AppConfig): DataFrame = {
    val practitionerStream = spark.readStream
      .format("iceberg")
      .option("stream-from-timestamp", "0")
      .table(SilverSources.Practitioner)

    // TODO(cross-ref): confirm the Practitioner NPI column name once the
    // silver-fhir DDL is final. The NPPES->FHIR mapper stores NPI as
    // identifier[system=us-npi].value; the silver-transformer is expected to also
    // surface it as a flat `npi` column for join/partition convenience.
    practitionerStream
      .select(col("npi")) // TODO(cross-ref): rename if the DDL uses identifier_npi etc.
      .filter(col("npi").isNotNull)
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
  // Per-batch logic — rebuild the feature vector for the touched NPIs, MERGE,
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

    val viewName     = s"src_ml_features_b$batchId"
    val touchedNpis  = batchDf.select("npi").distinct().cache()
    val touchedCount = touchedNpis.count()
    logger.info(s"[$name] batch=$batchId touched_npis=$touchedCount")

    // Static (batch-mode) reads of the rest of the Silver layer. The inner /
    // left joins against `touchedNpis` push the NPI predicate down so these reads
    // stay cheap even though the base tables are large.
    val practitioner  = spark.read.format("iceberg").table(SilverSources.Practitioner)
    val role          = spark.read.format("iceberg").table(SilverSources.PractitionerRole)
    val location      = spark.read.format("iceberg").table(SilverSources.Location)
    val endpoint      = spark.read.format("iceberg").table(SilverSources.Endpoint)
    val service       = spark.read.format("iceberg").table(SilverSources.HealthcareService)
    val paymentNotice = spark.read.format("iceberg").table(SilverSources.PaymentNotice)

    // ---------------- Per-NPI scalar features ----------------
    // TODO(cross-ref): the literal column names below are the sensible defaults
    // the silver-fhir mappers are expected to surface as flat convenience columns
    // alongside the nested FHIR structs. Rebind them mechanically once the
    // silver-transformer DDLs land; the row shape (1 per NPI, the 30-slot
    // feature_vector_v1) is fixed.
    val practitionerNarrowed = practitioner
      .join(touchedNpis, Seq("npi"), "inner")
      .select(
        col("npi"),
        col("enumeration_date").cast("date").as("enumeration_date"),
        coalesce(col("is_organization"), lit(false)).as("is_organization"),
        coalesce(col("taxonomies"), array().cast("array<string>")).as("taxonomies"),
        col("primary_taxonomy").as("primary_taxonomy_code"),
        coalesce(col("languages"), array().cast("array<string>")).as("languages")
      )

    val roleAgg = role
      .join(touchedNpis, Seq("npi"), "left_outer")
      .groupBy("npi")
      .agg(
        max(when(col("dac_enrolled") === true, lit(true)).otherwise(lit(false))).as("dac_enrolled"),
        max(col("mips_score")).as("mips_score"),
        max(when(col("telehealth_offered") === true, lit(true)).otherwise(lit(false))).as("telehealth_offered"),
        countDistinct(col("organization_id")).as("organization_count_aff"),
        countDistinct(col("location_state")).as("num_states_practicing"),
        countDistinct(col("location_county")).as("num_counties_practicing")
      )

    val locAgg = location
      .join(touchedNpis, Seq("npi"), "left_outer")
      .groupBy("npi")
      .agg(
        countDistinct(col("location_id")).as("num_locations"),
        first(col("state"), ignoreNulls = true).as("primary_state"),
        first(col("county"), ignoreNulls = true).as("primary_county")
      )

    val endpointAgg = endpoint
      .join(touchedNpis, Seq("npi"), "left_outer")
      .groupBy("npi")
      .agg(
        countDistinct(col("endpoint_id")).as("num_endpoints"),
        countDistinct(col("connection_type")).as("num_endpoint_protocols")
      )

    val serviceAgg = service
      .join(touchedNpis, Seq("npi"), "left_outer")
      .groupBy("npi")
      .agg(
        countDistinct(col("service_id")).as("num_services_offered"),
        max(when(col("category") === "telehealth", lit(true)).otherwise(lit(false))).as("svc_telehealth_offered")
      )

    // ---------------- Payment rolling windows ----------------
    val today = current_date()
    val l365  = date_sub(today, 365)
    val l90   = date_sub(today, 90)

    // TODO(cross-ref): silver.fhir_payment_notice is nested FHIR; the monolith
    // assumed flat npi/payment_date/amount/manufacturer_id/nature_of_payment
    // columns. These flat names are the sensible defaults the silver-fhir mapper
    // is expected to surface; rebind to the struct/extension access paths (cf.
    // gold-payment-summary-by-provider-year's projectPayments) if it does not.
    val payments = paymentNotice
      .join(touchedNpis, Seq("npi"), "left_outer")
      .select(
        col("npi"),
        col("payment_date").cast("date").as("payment_date"),
        col("amount"),
        col("manufacturer_id"),
        col("nature_of_payment")
      )

    val paymentAgg = payments
      .groupBy("npi")
      .agg(
        count(when(col("payment_date") >= l365, lit(1))).as("payments_count_l365d"),
        sum(when(col("payment_date") >= l365, col("amount"))).cast("decimal(18,2)").as("payments_amount_l365d"),
        countDistinct(when(col("payment_date") >= l365, col("manufacturer_id"))).as("num_distinct_manufacturers_l365d"),
        count(when(col("payment_date") >= l90, lit(1))).as("payments_count_l90d"),
        sum(when(col("payment_date") >= l90, col("amount"))).cast("decimal(18,2)").as("payments_amount_l90d"),
        countDistinct(when(col("payment_date") >= l365, col("nature_of_payment"))).as("num_distinct_payment_natures_l365d"),
        avg(when(col("payment_date") >= l365, col("amount"))).cast("decimal(18,2)").as("avg_payment_amount_l365d"),
        max(when(col("payment_date") >= l365, col("amount"))).cast("decimal(18,2)").as("max_payment_amount_l365d"),
        datediff(today, max(col("payment_date"))).as("days_since_last_payment")
      )

    // is_specialty_match_rare: marker = primary_taxonomy appears < 1000 times
    // across the whole Silver Practitioner table. We compute the global taxonomy
    // frequency once per batch (cheap given how rare-taxonomy is) and join.
    val taxonomyFreq = practitioner
      .select(col("primary_taxonomy").as("tax"))
      .groupBy("tax")
      .agg(count(lit(1)).as("tax_count"))

    // ---------------- Assemble feature vector ----------------
    val joined: DataFrame = practitionerNarrowed
      .join(roleAgg, Seq("npi"), "left_outer")
      .join(locAgg, Seq("npi"), "left_outer")
      .join(endpointAgg, Seq("npi"), "left_outer")
      .join(serviceAgg, Seq("npi"), "left_outer")
      .join(paymentAgg, Seq("npi"), "left_outer")
      .join(
        taxonomyFreq,
        practitionerNarrowed("primary_taxonomy_code") === taxonomyFreq("tax"),
        "left_outer"
      )

    val withFeatures: DataFrame = joined.select(
      col("npi"),
      struct(
        // 1
        coalesce(
          floor(months_between(today, col("enumeration_date")) / lit(12.0)).cast("int"),
          lit(0)
        ).as("years_since_enumeration"),
        // 2
        coalesce(size(col("taxonomies")), lit(0)).as("num_taxonomies"),
        // 3
        coalesce(col("num_locations").cast("int"), lit(0)).as("num_locations"),
        // 4
        coalesce(col("num_endpoints").cast("int"), lit(0)).as("num_endpoints"),
        // 5
        col("is_organization"),
        // 6
        coalesce(col("dac_enrolled"), lit(false)).as("dac_enrolled"),
        // 7
        coalesce(col("telehealth_offered"), col("svc_telehealth_offered"), lit(false)).as("telehealth_offered"),
        // 8
        col("mips_score").cast("decimal(5,2)"),
        // 9
        coalesce(col("payments_count_l365d"), lit(0L)).as("payments_count_l365d"),
        // 10
        coalesce(col("payments_amount_l365d"), lit(0).cast("decimal(18,2)")).as("payments_amount_l365d"),
        // 11
        coalesce(col("num_distinct_manufacturers_l365d"), lit(0L)).as("num_distinct_manufacturers_l365d"),
        // 12
        coalesce(col("payments_count_l90d"), lit(0L)).as("payments_count_l90d"),
        // 13
        coalesce(col("payments_amount_l90d"), lit(0).cast("decimal(18,2)")).as("payments_amount_l90d"),
        // 14
        coalesce(col("num_distinct_payment_natures_l365d"), lit(0L)).as("num_distinct_payment_natures_l365d"),
        // 15
        coalesce(col("avg_payment_amount_l365d"), lit(0).cast("decimal(18,2)")).as("avg_payment_amount_l365d"),
        // 16
        coalesce(col("max_payment_amount_l365d"), lit(0).cast("decimal(18,2)")).as("max_payment_amount_l365d"),
        // 17
        coalesce(col("days_since_last_payment"), lit(-1)).as("days_since_last_payment"),
        // 18 — is_high_volume_prescriber heuristic: > 50 distinct payments / year
        when(col("payments_count_l365d") > 50, lit(true)).otherwise(lit(false)).as("is_high_volume_prescriber"),
        // 19 — rare taxonomy = global count < 1000
        when(col("tax_count").isNull || col("tax_count") < 1000, lit(true)).otherwise(lit(false)).as("is_specialty_match_rare"),
        // 20
        coalesce(col("num_states_practicing").cast("int"), lit(0)).as("num_states_practicing"),
        // 21
        coalesce(col("num_counties_practicing").cast("int"), lit(0)).as("num_counties_practicing"),
        // 22 — DAC match flag (already from roleAgg)
        coalesce(col("dac_enrolled"), lit(false)).as("has_npi_dac_match"),
        // 23
        (coalesce(col("payments_count_l365d"), lit(0L)) > 0L).as("has_npi_payments_match"),
        // 24
        col("primary_taxonomy_code"),
        // 25
        col("primary_state"),
        // 26
        col("primary_county"),
        // 27
        coalesce(col("organization_count_aff").cast("int"), lit(0)).as("organization_count_aff"),
        // 28
        coalesce(col("num_endpoint_protocols").cast("int"), lit(0)).as("num_endpoint_protocols"),
        // 29
        coalesce(size(col("languages")), lit(0)).as("num_languages_spoken"),
        // 30 — simple data-quality score: 100 - penalty per missing critical column.
        dataQualityScore(
          col("primary_taxonomy_code"),
          col("primary_state"),
          col("primary_county"),
          col("num_locations")
        ).as("data_quality_score")
      ).as("feature_vector_v1"),
      current_timestamp().as("_gold_ingest_ts")
    )

    withFeatures.createOrReplaceTempView(viewName)

    val sql = mergeSql(cfg, viewName)
    logger.debug(s"[$name] MERGE SQL:\n$sql")

    val before = latestSnapshot(spark, targetFqn)
    spark.sql(sql)
    val after = latestSnapshot(spark, targetFqn)

    emitMergeMetrics(targetFqn, batchId, before, after)

    touchedNpis.unpersist(blocking = false)
    logger.info(s"[$name] batch=$batchId merged into $targetFqn")
  }

  // ---------------------------------------------------------------------------
  // MERGE SQL
  // ---------------------------------------------------------------------------
  def mergeSql(cfg: Config.AppConfig, sourceViewName: String): String = {
    val spec = MergeHelpers.MergeSpec(
      target        = targetTable(cfg),
      businessKey   = Seq("npi"),
      nonKeyColumns = Seq("feature_vector_v1", "_gold_ingest_ts"),
      // We rebuild the whole vector from the full silver history per batch (not
      // additive deltas), so the UPDATE simply overwrites; the guard keeps a
      // stale re-delivered snapshot from clobbering a fresher row.
      updateCondition = Some("src._gold_ingest_ts > tgt._gold_ingest_ts")
    )
    MergeHelpers.buildMergeSqlFromView(spec, sourceViewName)
  }

  // ---------------------------------------------------------------------------
  // Helpers — feature engineering
  // ---------------------------------------------------------------------------

  /** Simple completeness-driven DQ score (0-100), penalising missing criticals. */
  private def dataQualityScore(
    primaryTaxonomy: Column,
    primaryState:    Column,
    primaryCounty:   Column,
    numLocations:    Column
  ): Column = {
    val base = lit(100.0)
    val penalty =
      when(primaryTaxonomy.isNull, lit(25.0)).otherwise(lit(0.0)) +
        when(primaryState.isNull, lit(20.0)).otherwise(lit(0.0)) +
        when(primaryCounty.isNull, lit(20.0)).otherwise(lit(0.0)) +
        when(numLocations.isNull || numLocations === 0, lit(15.0)).otherwise(lit(0.0))
    greatest(lit(0.0), base - penalty).cast("decimal(5,2)")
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
   * `after`; if it didn't, the MERGE was a no-op and we emit nothing. We read the
   * per-commit counters from the new snapshot's summary, mirroring the
   * lakehouse-common `SilverTransform.emitMergeMetrics` mapping so merge_metrics
   * semantics stay uniform across silver + gold services:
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
    val Practitioner      = IcebergCatalog.qualifyTable("lakehouse", IcebergCatalog.Namespace.Silver, "fhir_practitioner")
    val PractitionerRole  = IcebergCatalog.qualifyTable("lakehouse", IcebergCatalog.Namespace.Silver, "fhir_practitioner_role")
    val Location          = IcebergCatalog.qualifyTable("lakehouse", IcebergCatalog.Namespace.Silver, "fhir_location")
    val Endpoint          = IcebergCatalog.qualifyTable("lakehouse", IcebergCatalog.Namespace.Silver, "fhir_endpoint")
    val HealthcareService = IcebergCatalog.qualifyTable("lakehouse", IcebergCatalog.Namespace.Silver, "fhir_healthcare_service")
    val PaymentNotice     = IcebergCatalog.qualifyTable("lakehouse", IcebergCatalog.Namespace.Silver, "fhir_payment_notice")

    val All: Seq[String] =
      Seq(Practitioner, PractitionerRole, Location, Endpoint, HealthcareService, PaymentNotice)
  }

  /** Per-commit Iceberg snapshot counters used to derive merge_metrics. */
  private final case class SnapshotStat(snapshotId: Long, added: Long, updated: Long, deleted: Long)
}

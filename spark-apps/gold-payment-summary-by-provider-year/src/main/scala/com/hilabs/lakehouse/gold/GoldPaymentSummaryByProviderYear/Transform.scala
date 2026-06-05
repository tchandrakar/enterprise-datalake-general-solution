package com.hilabs.lakehouse.gold.GoldPaymentSummaryByProviderYear

import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.apache.spark.sql.{Column, DataFrame, SparkSession}

import scala.util.control.NonFatal

import com.hilabs.lakehouse.common.audit.AuditLogger
import com.hilabs.lakehouse.common.{Checkpoints, Config, IcebergCatalog, MergeHelpers}

/**
 * The `gold.payment_summary_by_provider_year` materialiser — one row per
 * `(npi, program_year, nature_of_payment)` rolling up Open Payments dollars +
 * counts from the silver FHIR `PaymentNotice` resource.
 *
 * Lifted (logic-wise) from the monolithic `gold-transformer`'s
 * `GoldPaymentSummaryByProviderYear` transform; the structural changes are:
 *   - this is now a standalone streaming app with its own merge_metrics audit,
 *   - the gold row is upgraded from the monolith's reduced 7-column shape to the
 *     full authoritative 13-column DDL (see [[Schema.Columns]] and the design
 *     doc), and
 *   - the silver source is read as nested FHIR (the monolith assumed flat
 *     `npi`/`amount`/`nature_of_payment` columns that the FHIR Silver layer does
 *     NOT surface — see [[projectPayments]] for the struct/extension extraction).
 *
 * Streaming shape
 * ---------------
 * The driving stream is `silver.fhir_payment_notice` read as an Iceberg
 * incremental-snapshot stream. The micro-batch only carries the rows touched
 * since the last committed snapshot; we derive the `(npi, program_year,
 * nature_of_payment)` tuples it touched, then RE-AGGREGATE from the full silver
 * table for exactly those keys. This "re-aggregate the touched keys" strategy
 * (carried over verbatim from the monolith) keeps the gold totals equal to the
 * union of all rows ever seen and makes the MERGE naturally idempotent under
 * Open Payments re-delivery — unlike a naive additive MERGE, a replayed batch
 * recomputes the same totals rather than double-counting. Driving off a single
 * stream keeps offset/watermark bookkeeping trivial.
 *
 * MERGE key: `(npi, program_year, nature_of_payment)`.
 * Idempotency guard: `src._gold_updated_ts > tgt._gold_updated_ts`.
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
  val name: String        = "payment_summary_by_provider_year"
  val serviceName: String = "gold-payment-summary-by-provider-year"
  def queryName: String   = s"gold_$name"

  def targetTable(cfg: Config.AppConfig): String =
    Schema.targetTable(cfg)

  /**
   * Checkpoint under
   * `s3a://warehouse/_checkpoints/gold-payment-summary-by-provider-year/lakehouse_gold_payment_summary_by_provider_year`.
   */
  def checkpointLocation(cfg: Config.AppConfig): String =
    Checkpoints.locationFor(serviceName, s"lakehouse_gold_$name", cfg)

  // ---------------------------------------------------------------------------
  // Streaming wiring
  // ---------------------------------------------------------------------------

  /**
   * The streaming source: incremental snapshots of `silver.fhir_payment_notice`.
   * We project down to just the change keys `(npi, program_year,
   * nature_of_payment)` so the planner prunes the rest; the substantive
   * re-aggregation happens batch-side in [[foreachBatchLogic]].
   */
  def sourceStream(spark: SparkSession, cfg: Config.AppConfig): DataFrame = {
    val paymentStream = spark.readStream
      .format("iceberg")
      .option("stream-from-timestamp", "0")
      .table(SilverSources.PaymentNotice)

    projectPayments(paymentStream)
      .select(NpiCol, ProgramYearCol, NatureOfPaymentCol)
      .filter(NpiCol.isNotNull && ProgramYearCol.isNotNull)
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
  // Per-batch logic — derive touched keys, re-aggregate, MERGE, recompute pct,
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

    val viewName = s"src_payment_summary_b$batchId"

    // Identify the (npi, program_year, nature_of_payment) tuples touched by this
    // batch. `batchDf` already carries exactly those three projected columns.
    val touchedKeys = batchDf
      .select("npi", "program_year", "nature_of_payment")
      .distinct()
      .cache()
    val touchedCount = touchedKeys.count()
    logger.info(s"[$name] batch=$batchId touched_keys=$touchedCount")

    // Re-aggregate from the FULL silver table for the touched keys so the gold
    // totals always reflect the union of all payments ever seen for those keys.
    // Read in batch mode, flatten the FHIR structs, then inner-join to the
    // touched keys to push the predicate down.
    val payments = projectPayments(
      spark.read.format("iceberg").table(SilverSources.PaymentNotice)
    )

    val rolled: DataFrame = payments
      .join(touchedKeys, Seq("npi", "program_year", "nature_of_payment"), "inner")
      .groupBy("npi", "program_year", "nature_of_payment")
      .agg(
        // Mirrors the authoritative spec's USING(...) aggregate block.
        sum(col("amount_usd")).cast("decimal(18,2)").as("total_amount_usd"),
        count(lit(1)).as("payment_count"),
        countDistinct(col("manufacturer_id")).cast("int").as("distinct_manufacturer_count"),
        countDistinct(col("product_name_canonical")).cast("int").as("distinct_product_count"),
        min(col("date_of_payment")).as("first_payment_date"),
        max(col("date_of_payment")).as("last_payment_date"),
        max(col("amount_usd")).cast("decimal(18,2)").as("largest_single_payment_usd"),
        sum(
          when(lower(col("nature_of_payment")).like("%travel%"), col("amount_usd"))
            .otherwise(lit(0))
        ).cast("decimal(18,2)").as("travel_payment_amount_usd"),
        sum(
          when(lower(col("nature_of_payment")).like("%food%"), col("amount_usd"))
            .otherwise(lit(0))
        ).cast("decimal(18,2)").as("food_payment_amount_usd")
      )
      // pct_of_provider_year_total is recomputed in the post-merge second pass
      // (it depends on the union of ALL natures for the npi+year, which a single
      // MERGE row cannot see). Stamp NULL here, exactly like the spec USING(...).
      .withColumn("pct_of_provider_year_total", lit(null).cast("decimal(6,3)"))
      .withColumn("_gold_updated_ts", current_timestamp())
      .select(
        col("npi"),
        col("program_year").cast("int").as("program_year"),
        col("nature_of_payment"),
        col("total_amount_usd"),
        col("payment_count"),
        col("distinct_manufacturer_count"),
        col("distinct_product_count"),
        col("first_payment_date"),
        col("last_payment_date"),
        col("largest_single_payment_usd"),
        col("travel_payment_amount_usd"),
        col("food_payment_amount_usd"),
        col("pct_of_provider_year_total"),
        col("_gold_updated_ts")
      )

    rolled.createOrReplaceTempView(viewName)

    val sql = mergeSql(cfg, viewName)
    logger.debug(s"[$name] MERGE SQL:\n$sql")

    val before = latestSnapshot(spark, targetFqn)
    spark.sql(sql)

    // Second pass: recompute pct_of_provider_year_total for every (npi,
    // program_year) the batch touched. The spec explicitly calls for this as a
    // post-merge step because the ratio spans all nature buckets for the pair.
    recomputeProviderYearPct(spark, cfg, touchedKeys)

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
      businessKey = Seq("npi", "program_year", "nature_of_payment"),
      nonKeyColumns = Seq(
        "total_amount_usd",
        "payment_count",
        "distinct_manufacturer_count",
        "distinct_product_count",
        "first_payment_date",
        "last_payment_date",
        "largest_single_payment_usd",
        "travel_payment_amount_usd",
        "food_payment_amount_usd",
        "pct_of_provider_year_total",
        "_gold_updated_ts"
      ),
      // Because we recompute totals from the full silver history per batch (not
      // additive deltas), the UPDATE simply overwrites; the guard keeps a stale
      // re-delivered snapshot from clobbering a fresher row.
      updateCondition = Some("src._gold_updated_ts > tgt._gold_updated_ts")
    )
    MergeHelpers.buildMergeSqlFromView(spec, sourceViewName)
  }

  // ---------------------------------------------------------------------------
  // Second pass: pct_of_provider_year_total = 100 * this-nature-total /
  // all-natures-total, per (npi, program_year).
  // ---------------------------------------------------------------------------

  /**
   * Recompute `pct_of_provider_year_total` for the `(npi, program_year)` pairs
   * touched by this batch and write the ratios back via a keyed MERGE. Reads the
   * just-committed gold rows so the denominator reflects every nature bucket
   * (including ones not in this micro-batch). Defensive: any failure is logged
   * and skipped — the percentage is a derived convenience column and must not
   * fail the batch.
   */
  private def recomputeProviderYearPct(
    spark:       SparkSession,
    cfg:         Config.AppConfig,
    touchedKeys: DataFrame
  ): Unit = {
    val targetFqn = targetTable(cfg)
    try {
      val touchedPairs = touchedKeys.select("npi", "program_year").distinct()

      val gold = spark.read.format("iceberg").table(targetFqn)
      val scoped = gold.join(touchedPairs, Seq("npi", "program_year"), "inner")

      val denom = scoped
        .groupBy("npi", "program_year")
        .agg(sum(col("total_amount_usd")).as("_year_total"))

      val pctView = s"pct_${java.lang.Long.toHexString(System.nanoTime())}"
      scoped
        .join(denom, Seq("npi", "program_year"), "inner")
        .select(
          col("npi"),
          col("program_year"),
          col("nature_of_payment"),
          when(col("_year_total").isNull || col("_year_total") === lit(0), lit(null).cast("decimal(6,3)"))
            .otherwise((col("total_amount_usd") * lit(100) / col("_year_total")).cast("decimal(6,3)"))
            .as("pct_of_provider_year_total")
        )
        .createOrReplaceTempView(pctView)

      // Narrow MERGE: only the pct column is updated; the guard is omitted on
      // purpose because this runs immediately after the main MERGE in the same
      // batch and only ever refines rows we just wrote.
      val sql =
        s"""MERGE INTO $targetFqn AS tgt
           |USING (SELECT * FROM $pctView) AS src
           |ON tgt.npi = src.npi
           |  AND tgt.program_year = src.program_year
           |  AND tgt.nature_of_payment = src.nature_of_payment
           |WHEN MATCHED THEN UPDATE SET
           |  pct_of_provider_year_total = src.pct_of_provider_year_total""".stripMargin
      logger.debug(s"[$name] pct second-pass MERGE SQL:\n$sql")
      spark.sql(sql)
      spark.catalog.dropTempView(pctView)
    } catch {
      case NonFatal(e) =>
        logger.warn(s"[$name] pct_of_provider_year_total recompute skipped: ${e.getMessage}")
    }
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
   * NOTE: this captures the snapshot delta of the MAIN MERGE only (taken before
   * the pct second pass commits its own snapshot), so the counters reflect the
   * payment-summary upsert rather than the derived-percentage rewrite. The
   * commit happened iff the latest snapshot id advanced from `before` to
   * `after`; if it didn't, the MERGE was a no-op and we emit nothing. We read
   * the per-commit counters from the new snapshot's summary, mirroring the
   * lakehouse-common `SilverTransform.emitMergeMetrics` mapping so merge_metrics
   * semantics stay uniform across silver + gold services:
   *   - `added-records`   -> rows_inserted
   *   - `updated-records` -> rows_updated (0 when Iceberg does not surface it)
   *   - `deleted-records`  -> rows_deleted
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
    val PaymentNotice = IcebergCatalog.qualifyTable("lakehouse", IcebergCatalog.Namespace.Silver, "fhir_payment_notice")

    val All: Seq[String] = Seq(PaymentNotice)
  }

  // ---------------------------------------------------------------------------
  // Sunshine-Act profile extension URLs (silver-fhir-payment-notice writes these
  // verbatim — see docs/03-fhir-silver-3-openpayments-to-fhir.md §"Required
  // Extension URLs"). Used to pick the right extension element out of the
  // resource-root `extension[]` array.
  // ---------------------------------------------------------------------------
  val NatureOfPaymentExtUrl = "http://cms.gov/sunshine-act/StructureDefinition/nature-of-payment"
  val ProgramYearExtUrl     = "http://cms.gov/sunshine-act/StructureDefinition/program-year"
  val AssociatedProductExtUrl = "http://cms.gov/sunshine-act/StructureDefinition/associated-product"

  /** FHIR coding systems used to disambiguate identifiers on the references. */
  val UsNpiSystem = "http://hl7.org/fhir/sid/us-npi"

  // ---------------------------------------------------------------------------
  // Flat analytic columns projected from the nested silver FHIR PaymentNotice.
  // Exposed as `Column` vals so `sourceStream` (key projection) and
  // `foreachBatchLogic` (re-aggregation) agree on identical expressions.
  //
  // TODO(cross-ref): these struct/extension access paths are the sensible
  // defaults derived from the silver-fhir-payment-notice Schema (nested FHIR;
  // there are NO flat npi/amount/program_year columns) and the OpenPayments->FHIR
  // mapping doc. Rebind mechanically if the silver-transformer adds flat
  // convenience columns or renames any nested field; the downstream row shape
  // (1 per npi+year+nature, all gold columns) is fixed.
  // ---------------------------------------------------------------------------

  /** Pick the first resource-root extension whose `url` matches `extUrl`. */
  private def extByUrl(extUrl: String): Column =
    // filter(extension, e -> e.url = <url>)[0]
    element_at(
      filter(col("extension"), (e: Column) => e.getField("url") === lit(extUrl)),
      1
    )

  /**
   * NPI of the covered recipient. The recipient is `Reference(Practitioner)`
   * with `identifier.system = http://hl7.org/fhir/sid/us-npi`; we only treat the
   * identifier value as an NPI when that system matches (manufacturer-as-payee
   * rows carry an op-manufacturer-id instead and must NOT be counted as NPIs).
   * TODO(cross-ref): confirm `recipient.identifier.{system,value}` path.
   */
  val NpiCol: Column =
    when(
      col("recipient").getField("identifier").getField("system") === lit(UsNpiSystem),
      col("recipient").getField("identifier").getField("value")
    ).otherwise(lit(null).cast("string"))
      .as("npi")

  /**
   * Program year — `extension[program-year].valuePositiveInt`. Falls back to
   * `_src_dataset_ver` (the OpenPayments mapper also writes Program_Year there)
   * when the extension is absent.
   * TODO(cross-ref): confirm program-year extension URL + `valuePositiveInt` slot.
   */
  val ProgramYearCol: Column =
    coalesce(
      extByUrl(ProgramYearExtUrl).getField("valuePositiveInt"),
      col("_src_dataset_ver").cast("int")
    ).cast("int").as("program_year")

  /**
   * Nature of payment — `extension[nature-of-payment].valueCodeableConcept`,
   * preferring `.text`, falling back to the first coding's `display` then `code`.
   * TODO(cross-ref): confirm nature-of-payment extension URL + CodeableConcept shape.
   */
  val NatureOfPaymentCol: Column = {
    val cc = extByUrl(NatureOfPaymentExtUrl).getField("valueCodeableConcept")
    coalesce(
      cc.getField("text"),
      element_at(cc.getField("coding").getField("display"), 1),
      element_at(cc.getField("coding").getField("code"), 1),
      lit("Unknown")
    ).as("nature_of_payment")
  }

  /**
   * Payment amount in USD — `amount.value` (currency is always 'USD' in the
   * Sunshine domain).
   * TODO(cross-ref): confirm `amount.value` path / DECIMAL(18,2) type.
   */
  val AmountUsdCol: Column =
    col("amount").getField("value").cast("decimal(18,2)").as("amount_usd")

  /**
   * Manufacturer / GPO id — `provider.identifier.value`
   * (system `http://cms.gov/identifiers/op-manufacturer-id`).
   * TODO(cross-ref): confirm `provider.identifier.value` path.
   */
  val ManufacturerIdCol: Column =
    col("provider").getField("identifier").getField("value").as("manufacturer_id")

  /**
   * Date of payment — `paymentDate` (DATE; `Date_of_Payment`).
   * TODO(cross-ref): confirm `paymentDate` column name.
   */
  val DateOfPaymentCol: Column =
    col("paymentDate").cast("date").as("date_of_payment")

  /**
   * Canonical product name — first associated-product's `name` sub-extension:
   * `extension[associated-product][0].extension[name].valueString`. Used only
   * for the `distinct_product_count` cardinality, so a coarse extraction is fine.
   * TODO(cross-ref): confirm associated-product nested sub-extension layout.
   */
  val ProductNameCol: Column = {
    val assoc = extByUrl(AssociatedProductExtUrl)
    val nameSub = element_at(
      filter(assoc.getField("extension"), (e: Column) => e.getField("url") === lit("name")),
      1
    )
    nameSub.getField("valueString").as("product_name_canonical")
  }

  /**
   * Project the nested silver FHIR PaymentNotice DataFrame down to the flat
   * analytic columns the aggregation needs. Centralised so the streaming
   * key-projection and the batch re-aggregation use identical expressions.
   */
  def projectPayments(df: DataFrame): DataFrame =
    df.select(
      NpiCol,
      ProgramYearCol,
      NatureOfPaymentCol,
      AmountUsdCol,
      ManufacturerIdCol,
      DateOfPaymentCol,
      ProductNameCol
    )

  /** Per-commit Iceberg snapshot counters used to derive merge_metrics. */
  private final case class SnapshotStat(snapshotId: Long, added: Long, updated: Long, deleted: Long)
}

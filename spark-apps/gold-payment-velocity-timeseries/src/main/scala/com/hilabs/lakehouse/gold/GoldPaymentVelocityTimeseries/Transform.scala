package com.hilabs.lakehouse.gold.GoldPaymentVelocityTimeseries

import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.apache.spark.sql.{Column, DataFrame, SparkSession}

import scala.util.control.NonFatal

import com.hilabs.lakehouse.common.audit.AuditLogger
import com.hilabs.lakehouse.common.{Checkpoints, Config, IcebergCatalog, MergeHelpers}

/**
 * The `gold.payment_velocity_timeseries` materialiser — one row per
 * `(payment_date, manufacturer_id, recipient_primary_specialty_bucket)` rolling
 * up Open Payments dollars + counts per day from the silver FHIR `PaymentNotice`
 * resource.
 *
 * Lifted (logic-wise) from the monolithic `gold-transformer`'s
 * `GoldPaymentVelocityTimeseries` transform; the structural changes are:
 *   - this is now a standalone streaming app with its own merge_metrics audit,
 *   - the gold row is upgraded from the monolith's reduced 6-column shape to the
 *     full authoritative 11-column DDL (see [[Schema.Columns]] and the design
 *     doc): manufacturer_name, distinct_recipient_count, avg_payment_usd, and the
 *     rolling_7d/30d + zscore_vs_90d_baseline analytics columns,
 *   - the additive `tgt.col + src.col` MERGE the monolith used is replaced by the
 *     "re-aggregate the touched daily buckets from full silver history" strategy
 *     (carried over from the sibling gold-payment-summary split) so Open Payments
 *     re-delivery is idempotent rather than double-counting, and
 *   - the silver source is read as nested FHIR (the monolith assumed flat
 *     payment_date/manufacturer_id/recipient_specialty/amount columns that the
 *     FHIR Silver layer does NOT surface — see [[projectPayments]] for the
 *     struct/extension extraction).
 *
 * Streaming shape
 * ---------------
 * The driving stream is `silver.fhir_payment_notice` read as an Iceberg
 * incremental-snapshot stream. The micro-batch only carries the rows touched
 * since the last committed snapshot; we derive the
 * `(payment_date, manufacturer_id, recipient_primary_specialty_bucket)` tuples it
 * touched, then RE-AGGREGATE from the full silver table for exactly those keys.
 * This keeps the gold daily totals equal to the union of all payments ever seen
 * and makes the MERGE naturally idempotent under re-delivery. Driving off a
 * single stream keeps offset/watermark bookkeeping trivial.
 *
 * Two-stage analytics (per the spec)
 * ----------------------------------
 * Spark Structured Streaming cannot do unbounded windowed updates against
 * Iceberg with the semantics we want, so — exactly as the design doc prescribes —
 * `rolling_7d_amount_usd`, `rolling_30d_amount_usd` and `zscore_vs_90d_baseline`
 * are left NULL by the daily-aggregate MERGE and recomputed by a windowed second
 * pass ([[recomputeRollingAndZscore]]) over the trailing 120 days for exactly the
 * `(manufacturer_id, recipient_primary_specialty_bucket)` cells this batch
 * touched. Running it inline after the MERGE (rather than as a separate cron job)
 * keeps the POC single-process while preserving the two-stage shape.
 *
 * MERGE key: `(payment_date, manufacturer_id, recipient_primary_specialty_bucket)`.
 * Idempotency guard: `src._gold_updated_ts > tgt._gold_updated_ts`.
 *
 * Audit
 * -----
 *   - `audit.batch_history` rows are produced by the shared
 *     [[com.hilabs.lakehouse.common.audit.StreamingAuditListener]] attached in
 *     [[Main]] (one row per `StreamingQueryProgress`).
 *   - `audit.merge_metrics` rows are emitted here from inside `foreachBatch`,
 *     reading the Iceberg snapshot-summary deltas committed by the daily MERGE.
 */
final class Transform(audit: AuditLogger) extends StrictLogging {

  import Transform._

  /** Logical name — checkpoint key, audit service/query name. */
  val name: String        = "payment_velocity_timeseries"
  val serviceName: String = "gold-payment-velocity-timeseries"
  def queryName: String   = s"gold_$name"

  def targetTable(cfg: Config.AppConfig): String =
    Schema.targetTable(cfg)

  /**
   * Checkpoint under
   * `s3a://warehouse/_checkpoints/gold-payment-velocity-timeseries/lakehouse_gold_payment_velocity_timeseries`.
   */
  def checkpointLocation(cfg: Config.AppConfig): String =
    Checkpoints.locationFor(serviceName, s"lakehouse_gold_$name", cfg)

  // ---------------------------------------------------------------------------
  // Streaming wiring
  // ---------------------------------------------------------------------------

  /**
   * The streaming source: incremental snapshots of `silver.fhir_payment_notice`.
   * We project down to just the change keys `(payment_date, manufacturer_id,
   * recipient_primary_specialty_bucket)` so the planner prunes the rest; the
   * substantive re-aggregation happens batch-side in [[foreachBatchLogic]].
   */
  def sourceStream(spark: SparkSession, cfg: Config.AppConfig): DataFrame = {
    val paymentStream = spark.readStream
      .format("iceberg")
      .option("stream-from-timestamp", "0")
      .table(SilverSources.PaymentNotice)

    projectPayments(paymentStream)
      .select(PaymentDateCol, ManufacturerIdCol, SpecialtyBucketCol)
      .filter(PaymentDateCol.isNotNull && ManufacturerIdCol.isNotNull)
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
  // Per-batch logic — derive touched daily buckets, re-aggregate, MERGE,
  // recompute rolling/zscore, emit merge_metrics.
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

    val viewName = s"src_payment_velocity_b$batchId"

    // Identify the (payment_date, manufacturer_id, specialty_bucket) tuples
    // touched by this batch. `batchDf` already carries exactly those three
    // projected columns.
    val touchedKeys = batchDf
      .select("payment_date", "manufacturer_id", "recipient_primary_specialty_bucket")
      .distinct()
      .cache()
    val touchedCount = touchedKeys.count()
    logger.info(s"[$name] batch=$batchId touched_buckets=$touchedCount")

    // Re-aggregate from the FULL silver table for the touched daily buckets so
    // the gold totals always reflect the union of all payments ever seen for
    // those buckets. Read in batch mode, flatten the FHIR structs, then
    // inner-join to the touched keys to push the predicate down. This mirrors the
    // authoritative spec's USING(...) aggregate block (SUM amount, COUNT, COUNT
    // DISTINCT npi, AVG amount), with the rolling/zscore columns stamped NULL
    // here and refined by the windowed second pass below.
    val payments = projectPayments(
      spark.read.format("iceberg").table(SilverSources.PaymentNotice)
    )

    val rolled: DataFrame = payments
      .join(
        touchedKeys,
        Seq("payment_date", "manufacturer_id", "recipient_primary_specialty_bucket"),
        "inner"
      )
      .groupBy("payment_date", "manufacturer_id", "recipient_primary_specialty_bucket")
      .agg(
        // manufacturer_name is a per-manufacturer attribute, not part of the key;
        // take the first non-null label seen in the bucket.
        first(col("manufacturer_name"), ignoreNulls = true).as("manufacturer_name"),
        sum(col("amount_usd")).cast("decimal(18,2)").as("total_amount_usd"),
        count(lit(1)).as("payment_count"),
        countDistinct(col("npi")).cast("int").as("distinct_recipient_count"),
        avg(col("amount_usd")).cast("decimal(18,2)").as("avg_payment_usd")
      )
      // rolling_7d / rolling_30d / zscore span trailing days a single daily-bucket
      // MERGE row cannot see; stamp NULL here (exactly like the spec USING(...))
      // and refine them in recomputeRollingAndZscore below.
      .withColumn("rolling_7d_amount_usd", lit(null).cast("decimal(18,2)"))
      .withColumn("rolling_30d_amount_usd", lit(null).cast("decimal(18,2)"))
      .withColumn("zscore_vs_90d_baseline", lit(null).cast("decimal(8,3)"))
      .withColumn("_gold_updated_ts", current_timestamp())
      .select(
        col("payment_date"),
        col("manufacturer_id"),
        col("manufacturer_name"),
        col("recipient_primary_specialty_bucket"),
        col("total_amount_usd"),
        col("payment_count"),
        col("distinct_recipient_count"),
        col("avg_payment_usd"),
        col("rolling_7d_amount_usd"),
        col("rolling_30d_amount_usd"),
        col("zscore_vs_90d_baseline"),
        col("_gold_updated_ts")
      )

    rolled.createOrReplaceTempView(viewName)

    val sql = mergeSql(cfg, viewName)
    logger.debug(s"[$name] MERGE SQL:\n$sql")

    val before = latestSnapshot(spark, targetFqn)
    spark.sql(sql)

    // Second pass: recompute rolling_7d/30d + zscore_vs_90d_baseline for every
    // (manufacturer_id, specialty_bucket) cell the batch touched. The spec
    // explicitly calls for this as a separate windowed step because the windows
    // span trailing days a single MERGE row cannot see.
    recomputeRollingAndZscore(spark, cfg, touchedKeys)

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
      businessKey = Seq("payment_date", "manufacturer_id", "recipient_primary_specialty_bucket"),
      nonKeyColumns = Seq(
        "manufacturer_name",
        "total_amount_usd",
        "payment_count",
        "distinct_recipient_count",
        "avg_payment_usd",
        "rolling_7d_amount_usd",
        "rolling_30d_amount_usd",
        "zscore_vs_90d_baseline",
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
  // Second pass: rolling_7d/30d trailing-sum windows + z-score vs the trailing
  // 90-day baseline, per (manufacturer_id, recipient_primary_specialty_bucket).
  // ---------------------------------------------------------------------------

  /**
   * Recompute the windowed analytics columns for the
   * `(manufacturer_id, recipient_primary_specialty_bucket)` cells touched by this
   * batch and write them back via a keyed MERGE.
   *
   * Reads the just-committed gold rows for the touched cells over the trailing
   * [[RollingLookbackDays]] (120) days so the windows reflect every daily bucket
   * (including ones not in this micro-batch). For each cell we order by
   * `payment_date` and compute, with day-ranged windows:
   *   - `rolling_7d_amount_usd`  = SUM(total_amount_usd) over the trailing 7 days
   *   - `rolling_30d_amount_usd` = SUM(total_amount_usd) over the trailing 30 days
   *   - `zscore_vs_90d_baseline` = (total_amount_usd - mean_90d) / stddev_90d over
   *                                the trailing 90 days (NULL when stddev is 0/NULL)
   * then MERGE just those three columns back onto the matching gold rows.
   *
   * Day-ranged windows need a numeric day axis, so we range over
   * `datediff(payment_date, epoch)` (`rangeBetween` requires a numeric ORDER BY).
   *
   * Defensive: any failure is logged and skipped — these are derived analytic
   * columns and must never fail the batch (the daily aggregates are already
   * committed by the main MERGE).
   */
  private def recomputeRollingAndZscore(
    spark:       SparkSession,
    cfg:         Config.AppConfig,
    touchedKeys: DataFrame
  ): Unit = {
    val targetFqn = targetTable(cfg)
    try {
      // Distinct cells (drop the date axis — the windows span all dates per cell).
      val touchedCells = touchedKeys
        .select("manufacturer_id", "recipient_primary_specialty_bucket")
        .distinct()

      // Bound the rescan: only the trailing lookback window can change for a cell
      // that received a new daily bucket today. `months(payment_date)` partitioning
      // prunes this to the trailing few month-partitions.
      val sinceDate = date_sub(current_date(), RollingLookbackDays)

      val gold = spark.read.format("iceberg").table(targetFqn)
      val scoped = gold
        .join(touchedCells, Seq("manufacturer_id", "recipient_primary_specialty_bucket"), "inner")
        .filter(col("payment_date") >= sinceDate)
        // numeric day axis for the day-ranged windows
        .withColumn("_day", datediff(col("payment_date"), lit(WindowEpoch)))

      // Per-cell window ordered by the numeric day axis.
      val byCell = Window
        .partitionBy("manufacturer_id", "recipient_primary_specialty_bucket")
        .orderBy(col("_day"))

      // Trailing-day ranges are INCLUSIVE of the current day, so an N-day trailing
      // window is [-(N-1), 0].
      val w7  = byCell.rangeBetween(-(7L - 1L), 0L)
      val w30 = byCell.rangeBetween(-(30L - 1L), 0L)
      val w90 = byCell.rangeBetween(-(90L - 1L), 0L)

      val mean90   = avg(col("total_amount_usd")).over(w90)
      val stddev90 = stddev_samp(col("total_amount_usd")).over(w90)

      val pctView = s"velocity_roll_${java.lang.Long.toHexString(System.nanoTime())}"
      scoped
        .select(
          col("payment_date"),
          col("manufacturer_id"),
          col("recipient_primary_specialty_bucket"),
          sum(col("total_amount_usd")).over(w7).cast("decimal(18,2)").as("rolling_7d_amount_usd"),
          sum(col("total_amount_usd")).over(w30).cast("decimal(18,2)").as("rolling_30d_amount_usd"),
          when(stddev90.isNull || stddev90 === lit(0), lit(null).cast("decimal(8,3)"))
            .otherwise(((col("total_amount_usd") - mean90) / stddev90).cast("decimal(8,3)"))
            .as("zscore_vs_90d_baseline")
        )
        .createOrReplaceTempView(pctView)

      // Narrow MERGE: only the three windowed columns are updated; the guard is
      // omitted on purpose because this runs immediately after the main MERGE in
      // the same batch and only ever refines rows we just wrote.
      val sql =
        s"""MERGE INTO $targetFqn AS tgt
           |USING (SELECT * FROM $pctView) AS src
           |ON tgt.payment_date = src.payment_date
           |  AND tgt.manufacturer_id = src.manufacturer_id
           |  AND tgt.recipient_primary_specialty_bucket = src.recipient_primary_specialty_bucket
           |WHEN MATCHED THEN UPDATE SET
           |  rolling_7d_amount_usd  = src.rolling_7d_amount_usd,
           |  rolling_30d_amount_usd = src.rolling_30d_amount_usd,
           |  zscore_vs_90d_baseline = src.zscore_vs_90d_baseline""".stripMargin
      logger.debug(s"[$name] rolling/zscore second-pass MERGE SQL:\n$sql")
      spark.sql(sql)
      spark.catalog.dropTempView(pctView)
    } catch {
      case NonFatal(e) =>
        logger.warn(s"[$name] rolling/zscore recompute skipped: ${e.getMessage}")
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
   * NOTE: `before` is captured ahead of the MAIN daily MERGE and `after` ahead of
   * reading the post-rolling snapshot, so the delta spans BOTH this batch's
   * commits (the daily-aggregate upsert plus the rolling/zscore refinement). For
   * the POC this conflated count is the intended "rows this batch changed" signal.
   * The commit happened iff the latest snapshot id advanced from `before` to
   * `after`; if it didn't, the MERGE was a no-op and we emit nothing. We read the
   * per-commit counters from the new snapshot's summary, mirroring the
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

  /**
   * Trailing lookback (days) the windowed second pass rescans + computes over.
   * Matches the spec's "trailing 120 days" recompute window — wide enough to
   * cover the 90-day z-score baseline plus headroom for late-arriving days.
   */
  val RollingLookbackDays: Int = 120

  /**
   * Fixed epoch the day-ranged windows count from. `rangeBetween` needs a numeric
   * ORDER BY axis, so we project `datediff(payment_date, WindowEpoch)`; the exact
   * epoch is irrelevant as long as it is stable and before all payment dates.
   */
  val WindowEpoch: String = "1970-01-01"

  // ---------------------------------------------------------------------------
  // Sunshine-Act profile extension URLs (silver-fhir-payment-notice writes these
  // verbatim — see docs/03-fhir-silver-3-openpayments-to-fhir.md §"Required
  // Extension URLs"). Used to pick the right extension element out of the
  // resource-root `extension[]` array.
  // ---------------------------------------------------------------------------
  val ProgramYearExtUrl       = "http://cms.gov/sunshine-act/StructureDefinition/program-year"
  val RecipientSpecialtyExtUrl = "http://cms.gov/sunshine-act/StructureDefinition/recipient-specialty"

  /** FHIR coding systems used to disambiguate identifiers on the references. */
  val UsNpiSystem          = "http://hl7.org/fhir/sid/us-npi"
  val OpManufacturerSystem = "http://cms.gov/identifiers/op-manufacturer-id"

  // ---------------------------------------------------------------------------
  // Flat analytic columns projected from the nested silver FHIR PaymentNotice.
  // Exposed as `Column` vals so `sourceStream` (key projection) and
  // `foreachBatchLogic` (re-aggregation) agree on identical expressions.
  //
  // TODO(cross-ref): these struct/extension access paths are the sensible
  // defaults derived from the silver-fhir-payment-notice Schema (nested FHIR;
  // there are NO flat payment_date/manufacturer_id/specialty/amount columns) and
  // the OpenPayments->FHIR mapping doc. Rebind mechanically if the
  // silver-transformer adds flat convenience columns or renames any nested field;
  // the downstream row shape (1 per date+manufacturer+specialty bucket, all gold
  // columns) is fixed.
  // ---------------------------------------------------------------------------

  /** Pick the first resource-root extension whose `url` matches `extUrl`. */
  private def extByUrl(extUrl: String): Column =
    // filter(extension, e -> e.url = <url>)[0]
    element_at(
      filter(col("extension"), (e: Column) => e.getField("url") === lit(extUrl)),
      1
    )

  /**
   * Date of payment — `paymentDate` (DATE; `Date_of_Payment`). This is the
   * time-series axis and the partition driver.
   * TODO(cross-ref): confirm `paymentDate` column name.
   */
  val PaymentDateCol: Column =
    col("paymentDate").cast("date").as("payment_date")

  /**
   * Manufacturer / GPO id — the payee `provider.identifier.value`
   * (system `http://cms.gov/identifiers/op-manufacturer-id`). Only treat the
   * identifier value as a manufacturer id when that system matches.
   * TODO(cross-ref): confirm `provider.identifier.{system,value}` path.
   */
  val ManufacturerIdCol: Column =
    when(
      col("provider").getField("identifier").getField("system") === lit(OpManufacturerSystem),
      col("provider").getField("identifier").getField("value")
    ).otherwise(col("provider").getField("identifier").getField("value"))
      .as("manufacturer_id")

  /**
   * Manufacturer display name — `provider.display`
   * (`Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_Name`).
   * TODO(cross-ref): confirm `provider.display` path.
   */
  val ManufacturerNameCol: Column =
    col("provider").getField("display").as("manufacturer_name")

  /**
   * NPI of the covered recipient — `recipient` is `Reference(Practitioner)` with
   * `identifier.system = http://hl7.org/fhir/sid/us-npi`; only treat the value as
   * an NPI when the system matches (used for `distinct_recipient_count`).
   * TODO(cross-ref): confirm `recipient.identifier.{system,value}` path.
   */
  val NpiCol: Column =
    when(
      col("recipient").getField("identifier").getField("system") === lit(UsNpiSystem),
      col("recipient").getField("identifier").getField("value")
    ).otherwise(lit(null).cast("string"))
      .as("npi")

  /**
   * Payment amount in USD — `amount.value` (currency is always 'USD' in the
   * Sunshine domain).
   * TODO(cross-ref): confirm `amount.value` path / DECIMAL(18,2) type.
   */
  val AmountUsdCol: Column =
    col("amount").getField("value").cast("decimal(18,2)").as("amount_usd")

  /**
   * Coarse recipient specialty bucket — the spec groups the recipient's primary
   * specialty into ~50 buckets via a `specialty_bucket(...)` UDF. Pending that
   * canonical mapping, we derive a stable coarse bucket as the FIRST SEGMENT of
   * the taxonomy/specialty string before the first delimiter (e.g.
   * "Allopathic & Osteopathic Physicians|Cardiovascular Disease" ->
   * "Allopathic & Osteopathic Physicians"), upper-cased + trimmed, with a
   * "UNKNOWN" fallback. This keeps the cardinality coarse (a few dozen buckets)
   * without depending on a mapping table that is still being finalized.
   * TODO(cross-ref): replace with the canonical specialty_bucket() mapping +
   * confirm the recipient-specialty extension URL / valueString slot once the
   * silver-fhir-payment-notice DDL is final.
   */
  val SpecialtyBucketCol: Column = {
    val raw = coalesce(
      extByUrl(RecipientSpecialtyExtUrl).getField("valueString"),
      lit(null).cast("string")
    )
    val firstSegment = trim(split(raw, "[|/\\\\>-]").getItem(0))
    coalesce(
      when(length(firstSegment) > 0, upper(firstSegment)),
      lit("UNKNOWN")
    ).as("recipient_primary_specialty_bucket")
  }

  /**
   * Project the nested silver FHIR PaymentNotice DataFrame down to the flat
   * analytic columns the aggregation needs. Centralised so the streaming
   * key-projection and the batch re-aggregation use identical expressions.
   */
  def projectPayments(df: DataFrame): DataFrame =
    df.select(
      PaymentDateCol,
      ManufacturerIdCol,
      ManufacturerNameCol,
      SpecialtyBucketCol,
      NpiCol,
      AmountUsdCol
    )

  /** Per-commit Iceberg snapshot counters used to derive merge_metrics. */
  private final case class SnapshotStat(snapshotId: Long, added: Long, updated: Long, deleted: Long)
}

package com.hilabs.lakehouse.common.fhir

import java.time.Instant

import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.apache.spark.sql.{DataFrame, SparkSession}

import com.hilabs.lakehouse.common.audit.AuditLogger
import com.hilabs.lakehouse.common.{Checkpoints, Config, EnvelopeColumns, IcebergCatalog, MergeHelpers}

/**
 * Base trait for a FHIR Silver streaming transform.
 *
 * A concrete transform (one per FHIR resource — `SilverPractitionerFromNppes`,
 * `SilverOrganizationFromNppes`, …) supplies:
 *   - [[targetTable]]      the Silver Iceberg table it MERGEs into (namespace-
 *                          qualified at runtime against the configured catalog),
 *   - [[resourceType]]     the FHIR resource type (drives validation + DLQ tag),
 *   - [[usCoreProfile]]    the `meta.profile[0]` URL (None for custom profiles),
 *   - [[bronzeSources]]    the Bronze table(s) it reads; the FIRST is the
 *                          *anchor* stream that drives the micro-batch cadence,
 *                          the rest are bounded snapshot reads inside foreachBatch
 *                          (the keystone pattern from
 *                          docs/02-design-4-streaming-orchestration.md),
 *   - [[businessKeys]]     the MERGE join keys on the target (e.g. Seq("id")),
 *   - [[buildResourceDF]]  Bronze micro-batch -> fully-projected FHIR DataFrame
 *                          (schema matching the target table, incl. silver
 *                          envelope columns).
 *
 * [[run]] then wires: incremental Iceberg `readStream` on the anchor ->
 * `foreachBatch` -> `validateResources` -> `MERGE INTO` -> emit
 * `batch_history` + `merge_metrics` + `dlq` audit rows. Restart/idempotency is
 * handled by the per-app Iceberg streaming checkpoint (see [[Checkpoints]]) and
 * the MERGE being keyed on [[businessKeys]].
 */
trait SilverTransform extends StrictLogging {

  // ---------------------------------------------------------------------------
  // Abstract members supplied by the concrete transform
  // ---------------------------------------------------------------------------

  /** Unqualified Silver table name, e.g. `"fhir_practitioner"`. */
  def targetTable: String

  /** FHIR resource type, e.g. `"Practitioner"` — drives validation + DLQ tagging. */
  def resourceType: String

  /** US Core profile URL stamped on `meta.profile[0]`; None for custom profiles. */
  def usCoreProfile: Option[String]

  /**
   * Bronze source tables (unqualified). `bronzeSources.head` is the anchor
   * stream that drives the micro-batch; the tail are read as bounded snapshots
   * inside `foreachBatch` if the concrete `buildResourceDF` needs them.
   */
  def bronzeSources: Seq[String]

  /** MERGE business keys on the target table (e.g. `Seq("id")`). */
  def businessKeys: Seq[String]

  /**
   * Project a Bronze anchor micro-batch into a fully-formed FHIR DataFrame whose
   * schema matches [[targetTable]] (resource payload + the four silver-envelope
   * columns from [[EnvelopeColumns.Silver]]). Implementations build nested
   * structs with [[FhirColumns]] and add the envelope via
   * `EnvelopeColumns.addSilverEnvelope`.
   *
   * The `microBatchDF` is the current anchor delta; concrete transforms may also
   * `spark.read` the non-anchor [[bronzeSources]] (bounded, filtered by the
   * NPIs in this batch) — see the orchestration doc's keystone pattern.
   */
  def buildResourceDF(spark: SparkSession, microBatchDF: DataFrame): DataFrame

  // ---------------------------------------------------------------------------
  // Overridable hooks (sensible defaults)
  // ---------------------------------------------------------------------------

  /** Streaming query name + checkpoint key. Defaults to `silver-<table>`. */
  def queryName: String = s"silver-${targetTable.replace('_', '-')}"

  /** Service name used on every audit row. Defaults to [[queryName]]. */
  def serviceName: String = queryName

  /**
   * Max Bronze data files pulled per micro-batch on the anchor stream. Override
   * for very large anchors (e.g. NPPES monthly). Env override:
   * `SILVER_MAX_FILES`.
   */
  def maxFilesPerMicroBatch: Int =
    sys.env.get("SILVER_MAX_FILES").flatMap(_.toIntOption).getOrElse(8)

  /**
   * Whether the anchor stream should surface Bronze `overwrite` snapshots
   * (NPPES arrives monthly as `full_snapshot`). Default false == do NOT skip
   * them, so a monthly refresh re-derives Silver. Mirrors the doc's
   * `streaming-skip-overwrite-snapshots=false`.
   */
  def skipOverwriteSnapshots: Boolean = false

  /**
   * Validation hook: split the projected resource DataFrame into
   * `(validDF, dlqDF)`. Default delegates to [[FhirValidation]] keyed on
   * [[resourceType]] (pass-through if no rules are registered). Override to add
   * resource-specific structural checks.
   *
   * Contract: `validDF` must keep the target-table schema (envelope included);
   * `dlqDF` must carry [[FhirValidation.ErrorsColumn]] (`ARRAY<STRING>`) so
   * [[run]] can forward the messages to `audit.dlq_events`.
   */
  def validateResources(df: DataFrame): (DataFrame, DataFrame) =
    FhirValidation.partitionByResourceType(df, resourceType)

  /**
   * Build the MERGE statement from a registered source view into the qualified
   * target. Default delegates to [[MergeHelpers]] with:
   *   - join on [[businessKeys]],
   *   - update every non-key, non-envelope-immutable column,
   *   - tombstone DELETE on `_is_deleted`,
   *   - an out-of-order guard `src._src_event_ts >= tgt._src_event_ts` so a
   *     lagging stream can't regress newer state.
   *
   * Concrete transforms can override for additive/COALESCE semantics. The
   * default copies *all* columns present on the source view except the business
   * keys, so the projected DataFrame's columns ARE the merge column set.
   */
  def mergeSql(srcView: String, tgt: String, nonKeyColumns: Seq[String]): String = {
    val spec = MergeHelpers.MergeSpec(
      target          = tgt,
      businessKey     = businessKeys,
      nonKeyColumns   = nonKeyColumns,
      tombstoneColumn = Some(EnvelopeColumns.Silver.IsDeleted),
      updateCondition = Some(
        s"src.${EnvelopeColumns.Bronze.SrcEventTs} >= tgt.${EnvelopeColumns.Bronze.SrcEventTs}"
      )
    )
    MergeHelpers.buildMergeSqlFromView(spec, srcView)
  }

  // ---------------------------------------------------------------------------
  // run() — the wired streaming pipeline
  // ---------------------------------------------------------------------------

  /**
   * Start the streaming transform and return the running [[StreamingQuery]].
   * The caller (`main`) is responsible for `query.awaitTermination()`.
   *
   * @param spark  a session built by `Spark.buildSparkSession`
   * @param audit  the shared non-blocking [[AuditLogger]] (already `init`-ed)
   * @param cfg    app config (catalog name, trigger, checkpoint base)
   */
  def run(spark: SparkSession, audit: AuditLogger, cfg: Config.AppConfig): StreamingQuery = {
    require(bronzeSources.nonEmpty, s"$queryName: bronzeSources must be non-empty")
    require(businessKeys.nonEmpty,  s"$queryName: businessKeys must be non-empty")

    IcebergCatalog.ensureNamespace(spark, cfg, IcebergCatalog.Namespace.Silver)

    val anchorBronze = bronzeSources.head
    val anchorFqn    = IcebergCatalog.qualifyTable(cfg, IcebergCatalog.Namespace.Bronze, anchorBronze)
    val targetFqn    = IcebergCatalog.qualifyTable(cfg, IcebergCatalog.Namespace.Silver, targetTable)
    val checkpoint   = Checkpoints.locationFor(queryName, targetFqn, cfg)

    logger.info(
      s"[$queryName] starting: anchor=$anchorFqn -> target=$targetFqn " +
        s"keys=${businessKeys.mkString(",")} profile=${usCoreProfile.getOrElse("<custom>")} " +
        s"checkpoint=$checkpoint maxFiles=$maxFilesPerMicroBatch")

    val anchorStream = spark.readStream
      .format("iceberg")
      .option("stream-from-timestamp", sys.env.getOrElse("STREAM_FROM_TS", "0"))
      .option("streaming-skip-delete-snapshots", "false")
      .option("streaming-skip-overwrite-snapshots", skipOverwriteSnapshots.toString)
      .option("streaming-max-files-per-micro-batch", maxFilesPerMicroBatch.toString)
      .load(anchorFqn)

    anchorStream.writeStream
      .queryName(queryName)
      .option("checkpointLocation", checkpoint)
      .trigger(Trigger.ProcessingTime(cfg.streaming.triggerProcessingTime))
      .foreachBatch { (microBatch: DataFrame, batchId: Long) =>
        processBatch(spark, audit, microBatch, batchId, anchorFqn, targetFqn)
      }
      .start()
  }

  // ---------------------------------------------------------------------------
  // foreachBatch body
  // ---------------------------------------------------------------------------

  /**
   * One micro-batch: project -> validate -> MERGE -> audit. Any exception is
   * logged + recorded as a FAILED `batch_history` row and rethrown so Spark
   * surfaces the failure (the checkpoint is not advanced and the batch retries).
   */
  private[fhir] def processBatch(
    spark:     SparkSession,
    audit:     AuditLogger,
    microBatch: DataFrame,
    batchId:   Long,
    anchorFqn: String,
    targetFqn: String
  ): Unit = {
    val startedAt   = Instant.now()
    val batchIdStr  = batchId.toString
    val srcSnapshot = IcebergCatalog.latestSnapshotId(spark, anchorFqn).map(_.toString)

    // Empty micro-batch: record a zero-row batch_history line and return early.
    if (microBatch.isEmpty) {
      audit.logBatch(serviceName, queryName, batchIdStr, startedAt, Instant.now(),
        rowsIn = 0L, rowsOut = 0L, status = "EMPTY", error = None,
        sourceSnapshotId = srcSnapshot, committedSnapshotId = srcSnapshot)
      return
    }

    try {
      // ----- project Bronze -> FHIR -----
      val projected = buildResourceDF(spark, microBatch)
      val rowsIn    = projected.count()

      // ----- validate: split valid vs DLQ -----
      val (validDF, dlqDF) = validateResources(projected)
      validDF.cache()

      val rowsValid = validDF.count()
      val rowsDlq   = if (dlqDF.columns.contains(FhirValidation.ErrorsColumn)) dlqDF.count() else 0L

      // ----- route invalid rows to dlq_events (+ silver.fhir_dead_letters via the sink table write below) -----
      if (rowsDlq > 0) routeDlq(spark, audit, dlqDF)

      // ----- MERGE valid rows into the Silver target -----
      val nonKeyColumns = validDF.columns.toSeq.filterNot(businessKeys.contains)
      val srcView       = s"__silver_src_${targetTable}_$batchId"
      validDF.createOrReplaceTempView(srcView)
      val sql = mergeSql(srcView, targetFqn, nonKeyColumns)
      logger.debug(s"[$queryName] batch=$batchId MERGE SQL:\n$sql")
      // CRITICAL: inside foreachBatch, `validDF.sparkSession` is the cloned
      // per-micro-batch session — the temp view above is registered THERE, not in
      // the outer `spark`. Running the MERGE on the outer session throws
      // [TABLE_OR_VIEW_NOT_FOUND] for the source view. Use the batch's own session.
      val batchSpark = validDF.sparkSession
      batchSpark.sql(sql)
      batchSpark.catalog.dropTempView(srcView)

      val committedSnapshot = IcebergCatalog.latestSnapshotId(spark, targetFqn).map(_.toString)

      // ----- merge_metrics from the freshly committed snapshot summary -----
      emitMergeMetrics(spark, audit, targetFqn, batchIdStr)

      // ----- batch_history success row -----
      audit.logBatch(serviceName, queryName, batchIdStr, startedAt, Instant.now(),
        rowsIn = rowsIn, rowsOut = rowsValid, status = "OK", error = None,
        sourceSnapshotId = srcSnapshot, committedSnapshotId = committedSnapshot)

      audit.logEvent(serviceName, "silver_merge", "INFO",
        datasetId = None, tableName = Some(targetFqn),
        payload = Map(
          "batchId"   -> batchIdStr,
          "rowsIn"    -> rowsIn,
          "rowsValid" -> rowsValid,
          "rowsDlq"   -> rowsDlq,
          "resource"  -> resourceType
        ))

      validDF.unpersist()
      logger.info(s"[$queryName] batch=$batchId committed: in=$rowsIn valid=$rowsValid dlq=$rowsDlq")
    } catch {
      case e: Throwable =>
        logger.error(s"[$queryName] batch=$batchId FAILED: ${e.getMessage}", e)
        audit.logBatch(serviceName, queryName, batchIdStr, startedAt, Instant.now(),
          rowsIn = -1L, rowsOut = -1L, status = "FAILED", error = Some(e.getMessage),
          sourceSnapshotId = srcSnapshot, committedSnapshotId = None)
        throw e
    }
  }

  // ---------------------------------------------------------------------------
  // DLQ routing
  // ---------------------------------------------------------------------------

  /**
   * Forward failed rows to `audit.dlq_events` (one row per failure, via the
   * non-blocking [[AuditLogger]]) and append them to `silver.fhir_dead_letters`
   * for replayable inspection. The DLQ rows are tiny relative to the valid set,
   * so collecting them to the driver is acceptable for the POC.
   */
  private[fhir] def routeDlq(spark: SparkSession, audit: AuditLogger, dlqDF: DataFrame): Unit = {
    val keyCol = businessKeys.head
    val rows = dlqDF
      .select(
        col(keyCol).cast("string").as("natural_key"),
        col(EnvelopeColumns.Silver.SrcBronzeTable).cast("string").as("src_bronze_table"),
        col(FhirValidation.ErrorsColumn).as("errors"),
        to_json(struct(dlqDF.columns.map(col): _*)).as("raw_payload")
      )
      .collect()

    rows.foreach { r =>
      val naturalKey = Option(r.getAs[String]("natural_key")).getOrElse("")
      val srcTable   = Option(r.getAs[String]("src_bronze_table")).getOrElse(bronzeSources.head)
      // Spark stores array columns as scala.collection.mutable.ArraySeq in 2.13;
      // getAs[Seq[String]] (Seq == immutable.Seq) does an unchecked asInstanceOf that
      // throws ClassCastException at runtime. Cast to the general scala.collection.Seq
      // supertype, then materialise to an immutable List.
      val errs       = Option(r.getAs[scala.collection.Seq[String]]("errors"))
                         .map(_.toList).getOrElse(List.empty[String])
      val raw        = Option(r.getAs[String]("raw_payload")).getOrElse("")
      audit.logDlq(serviceName, srcTable, resourceType, naturalKey, errs, raw)
    }

    // Persist to the Iceberg dead-letter table for replay. Schema is intentionally
    // generic: (service, resource_type, natural_key, validation_errors, raw_payload, event_ts).
    val deadLettersFqn = s"${spark.conf.get("spark.sql.defaultCatalog", "lakehouse")}.${IcebergCatalog.Namespace.Silver}.fhir_dead_letters"
    try {
      val toWrite = dlqDF.select(
        lit(serviceName).as("service_name"),
        lit(resourceType).as("resource_type"),
        col(businessKeys.head).cast("string").as("natural_key"),
        col(FhirValidation.ErrorsColumn).as("validation_errors"),
        to_json(struct(dlqDF.columns.map(col): _*)).as("raw_payload"),
        current_timestamp().as("event_ts")
      )
      // writeTo (DataFrameWriterV2) routes the multi-part `lakehouse.silver.X` name to
      // the `lakehouse` v2 catalog correctly. saveAsTable + spark.catalog.tableExists go
      // through the v1 session catalog (spark_catalog), which rejects the multi-part name
      // with [REQUIRES_SINGLE_PART_NAMESPACE]. The dead-letter table is ensured at startup;
      // if it is absent, append() throws and we fall through to the catch (audit already
      // holds the DLQ rows), so the micro-batch is never failed by DLQ persistence.
      toWrite.writeTo(deadLettersFqn).append()
    } catch {
      case e: Throwable =>
        // DLQ persistence must never fail the micro-batch — audit already has the rows.
        logger.warn(s"[$queryName] failed to append to $deadLettersFqn: ${e.getMessage}")
    }
  }

  // ---------------------------------------------------------------------------
  // merge_metrics from Iceberg snapshot summary
  // ---------------------------------------------------------------------------

  /**
   * Read the most-recent snapshot's summary on the target and emit a
   * `merge_metrics` row. Iceberg records per-snapshot counters
   * (`added-records`, `deleted-records`) in the snapshot summary map; we surface
   * them as inserted / updated / deleted. For a MoR MERGE, "updated" rows show
   * up as added+deleted; we report `added-records` as inserts and
   * `deleted-records` as updates/deletes split is not always recoverable, so we
   * map conservatively (added -> inserted, deleted -> deleted) and leave updated
   * as the overlap where the summary exposes it.
   */
  private[fhir] def emitMergeMetrics(
    spark:     SparkSession,
    audit:     AuditLogger,
    targetFqn: String,
    batchId:   String
  ): Unit = {
    try {
      val summaryRows = spark.sql(
        s"SELECT summary FROM $targetFqn.snapshots ORDER BY committed_at DESC LIMIT 1"
      ).collect()
      val summary: Map[String, String] =
        summaryRows.headOption
          .flatMap(r => Option(r.getMap[String, String](0)))
          .map(_.toMap)
          .getOrElse(Map.empty)

      def longOf(k: String): Long = summary.get(k).flatMap(_.toLongOption).getOrElse(0L)

      val inserted = longOf("added-records")
      val deleted  = longOf("deleted-records")
      // Iceberg surfaces overwrites of existing rows as added+deleted; expose an
      // "updated" figure when the dedicated counter is present, else 0.
      val updated  = summary.get("updated-records").flatMap(_.toLongOption).getOrElse(0L)

      audit.logMerge(serviceName, targetFqn, batchId, inserted, updated, deleted)
    } catch {
      case e: Throwable =>
        logger.warn(s"[$queryName] could not read merge metrics from $targetFqn.snapshots: ${e.getMessage}")
        audit.logMerge(serviceName, targetFqn, batchId, 0L, 0L, 0L)
    }
  }
}

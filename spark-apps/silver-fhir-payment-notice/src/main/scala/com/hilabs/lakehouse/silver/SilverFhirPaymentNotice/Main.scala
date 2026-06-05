package com.hilabs.lakehouse.silver.SilverFhirPaymentNotice

import java.time.Instant

import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.apache.spark.sql.{DataFrame, SparkSession}

import scala.util.Try

import com.hilabs.lakehouse.common.audit.{AuditLogger, StreamingAuditListener}
import com.hilabs.lakehouse.common.fhir.FhirValidation
import com.hilabs.lakehouse.common.fhir.FhirValidation.Rule
import com.hilabs.lakehouse.common.{Checkpoints, Config, EnvelopeColumns, IcebergCatalog}

/**
 * silver-fhir-payment-notice entry point.
 *
 * Standalone Spark Structured Streaming service: reads the Open Payments
 * General-payments Bronze table as an Iceberg incremental snapshot stream and,
 * per micro-batch:
 *
 *   1. Upserts the manufacturer/GPO Organizations referenced by this batch into
 *      `silver.fhir_organization` FIRST, so every PaymentNotice.provider
 *      reference resolves (doc §"Manufacturer Organization rows").
 *   2. Projects the Bronze rows into FHIR PaymentNotice (SunshineActPayment
 *      profile) via [[Mapping.project]].
 *   3. Validates the projected rows; structural failures are routed to
 *      `audit.dlq_events` + `silver.fhir_dead_letters` (doc + lakehouse policy).
 *   4. MERGEs the valid rows into `silver.fhir_payment_notice` using the doc's
 *      exact 4-branch idempotent / tombstone MERGE.
 *   5. Emits `batch_history` + `merge_metrics` audit rows.
 *
 * Why a bespoke `foreachBatch` rather than the `SilverTransform.run` keystone:
 * this resource has two writes per batch (the side-effect Organization upsert
 * plus the PaymentNotice MERGE) and a non-default MERGE body (the content-hash
 * idempotency no-op + soft-delete-as-cancelled). We still consume every
 * lakehouse-common building block (Spark factory, IcebergCatalog, Checkpoints,
 * EnvelopeColumns, FhirColumns/FhirTypes, FhirValidation, AuditLogger,
 * StreamingAuditListener).
 *
 * Restart / idempotency: the per-app Iceberg streaming checkpoint (see
 * [[Checkpoints]]) tracks source progress; the MERGE is keyed on `id`
 * (Record_ID) and the first MATCHED branch is a true no-op when the content
 * hash is unchanged, so replay of a Bronze partition does not rewrite data.
 *
 * Exit codes: 0 clean termination; 1 startup failure / unhandled exception.
 */
object Main extends StrictLogging {

  val ServiceName: String = "silver-fhir-payment-notice"
  val QueryName:   String = "silver-fhir-payment-notice"

  def main(argv: Array[String]): Unit = {
    val cfg   = Config.load()
    val spark = com.hilabs.lakehouse.common.Spark.buildSparkSession(ServiceName, cfg)

    // Per-app streaming defaults the Spark factory does not set.
    spark.conf.set("spark.sql.streaming.statefulOperator.checkCorrectness.enabled", "true")

    val audit = AuditLogger.init()
    // Durable Postgres batch_history trail for every micro-batch.
    StreamingAuditListener.attach(spark, audit, ServiceName)

    // Resolve qualified table names against the configured catalog.
    val bronzeFqn = IcebergCatalog.qualifyTable(cfg, IcebergCatalog.Namespace.Bronze, Schema.BronzeSourceTable)
    val targetFqn = IcebergCatalog.qualifyTable(cfg, IcebergCatalog.Namespace.Silver, Schema.TableName)
    val orgFqn    = IcebergCatalog.qualifyTable(cfg, IcebergCatalog.Namespace.Silver, Schema.OrganizationTableName)
    val checkpoint = Checkpoints.locationFor(QueryName, targetFqn, cfg)

    // Idempotent DDL: namespace + both Silver tables.
    IcebergCatalog.ensureNamespace(spark, cfg, IcebergCatalog.Namespace.Silver)
    logger.info(s"Ensuring $targetFqn")
    spark.sql(Schema.createTableSql(targetFqn))
    logger.info(s"Ensuring $orgFqn (side-effect manufacturer upsert target)")
    spark.sql(Schema.organizationCreateTableSql(orgFqn))

    logger.info(
      s"[$QueryName] starting: source=$bronzeFqn -> target=$targetFqn " +
        s"(+ side-effect $orgFqn) checkpoint=$checkpoint " +
        s"maxFiles=$maxFilesPerMicroBatch profile=${Schema.ProfileUrl}")

    // Iceberg incremental snapshot stream over the Bronze Open Payments table.
    // Open Payments arrives as yearly publications (append/overwrite); we do NOT
    // skip overwrite snapshots so a re-issued program year re-derives silver.
    val source = spark.readStream
      .format("iceberg")
      .option("stream-from-timestamp", sys.env.getOrElse("STREAM_FROM_TS", "0"))
      .option("streaming-skip-delete-snapshots", "false")
      .option("streaming-skip-overwrite-snapshots", "false")
      .option("streaming-max-files-per-micro-batch", maxFilesPerMicroBatch.toString)
      .load(bronzeFqn)

    val query: StreamingQuery = source.writeStream
      .queryName(QueryName)
      .option("checkpointLocation", checkpoint)
      .trigger(Trigger.ProcessingTime(cfg.streaming.triggerProcessingTime))
      .foreachBatch { (microBatch: DataFrame, batchId: Long) =>
        processBatch(spark, audit, microBatch, batchId, bronzeFqn, targetFqn, orgFqn)
      }
      .start()

    logger.info(s"[$QueryName] streaming query running: id=${query.id} runId=${query.runId}")

    sys.addShutdownHook {
      logger.info(s"Shutdown hook -> stopping $QueryName")
      Try(query.stop())
      Try(audit.close())
      Try(spark.stop())
    }

    try {
      query.awaitTermination()
      logger.info(s"[$QueryName] terminated cleanly")
      audit.close()
    } catch {
      case ex: Throwable =>
        logger.error(s"[$QueryName] failed: ${ex.getMessage}", ex)
        Try(audit.close())
        Try(spark.stop())
        sys.exit(1)
    }
  }

  /** Max Bronze data files per micro-batch (env override SILVER_MAX_FILES). */
  def maxFilesPerMicroBatch: Int =
    sys.env.get("SILVER_MAX_FILES").flatMap(_.toIntOption).getOrElse(8)

  // ---------------------------------------------------------------------------
  // foreachBatch body
  // ---------------------------------------------------------------------------

  private[SilverFhirPaymentNotice] def processBatch(
    spark:      SparkSession,
    audit:      AuditLogger,
    microBatch: DataFrame,
    batchId:    Long,
    bronzeFqn:  String,
    targetFqn:  String,
    orgFqn:     String
  ): Unit = {
    val startedAt   = Instant.now()
    val batchIdStr  = batchId.toString
    val srcSnapshot = IcebergCatalog.latestSnapshotId(spark, bronzeFqn).map(_.toString)

    if (microBatch.isEmpty) {
      audit.logBatch(ServiceName, QueryName, batchIdStr, startedAt, Instant.now(),
        rowsIn = 0L, rowsOut = 0L, status = "EMPTY", error = None,
        sourceSnapshotId = srcSnapshot, committedSnapshotId = srcSnapshot)
      logger.info(s"[$QueryName] batch=$batchId empty")
      return
    }

    try {
      // Cache the Bronze micro-batch: it feeds both the manufacturer upsert and
      // the PaymentNotice projection.
      microBatch.cache()
      val rowsIn = microBatch.count()

      // ----- (1) side-effect: upsert manufacturer/GPO Organizations FIRST -----
      val mfgRows = upsertManufacturers(spark, audit, microBatch, orgFqn, batchId)

      // ----- (2) project Bronze -> FHIR PaymentNotice -----
      val projected = Mapping.project(microBatch)

      // ----- (3) validate; split valid vs DLQ -----
      val (validDF, dlqDF) = FhirValidation.partition(projected, paymentNoticeRules)
      validDF.cache()
      val rowsValid = validDF.count()
      val rowsDlq   = if (dlqDF.columns.contains(FhirValidation.ErrorsColumn)) dlqDF.count() else 0L
      if (rowsDlq > 0) routeDlq(spark, audit, dlqDF)

      // ----- (4) MERGE valid rows into silver.fhir_payment_notice -----
      val srcView = s"__silver_pn_src_$batchId"
      validDF.createOrReplaceTempView(srcView)
      val mergeSql = paymentNoticeMergeSql(targetFqn, srcView)
      logger.debug(s"[$QueryName] batch=$batchId MERGE SQL:\n$mergeSql")
      // CRITICAL: inside foreachBatch, `validDF.sparkSession` is the cloned
      // per-micro-batch session — the temp view above is registered THERE, not in
      // the outer `spark`. Running the MERGE on the outer session throws
      // [TABLE_OR_VIEW_NOT_FOUND] for the source view. Use the batch's own session.
      val batchSpark = validDF.sparkSession
      batchSpark.sql(mergeSql)
      batchSpark.catalog.dropTempView(srcView)

      val committedSnapshot = IcebergCatalog.latestSnapshotId(spark, targetFqn).map(_.toString)

      // ----- (5) audit: merge_metrics + batch_history + an event row -----
      emitMergeMetrics(spark, audit, targetFqn, batchIdStr)
      audit.logBatch(ServiceName, QueryName, batchIdStr, startedAt, Instant.now(),
        rowsIn = rowsIn, rowsOut = rowsValid, status = "OK", error = None,
        sourceSnapshotId = srcSnapshot, committedSnapshotId = committedSnapshot)
      audit.logEvent(ServiceName, "silver_merge", "INFO",
        datasetId = None, tableName = Some(targetFqn),
        payload = Map(
          "batchId"          -> batchIdStr,
          "rowsIn"           -> rowsIn,
          "rowsValid"        -> rowsValid,
          "rowsDlq"          -> rowsDlq,
          "manufacturerRows" -> mfgRows,
          "resource"         -> Schema.ResourceType
        ))

      validDF.unpersist()
      microBatch.unpersist()
      logger.info(s"[$QueryName] batch=$batchId committed: in=$rowsIn valid=$rowsValid dlq=$rowsDlq mfg=$mfgRows")
    } catch {
      case e: Throwable =>
        logger.error(s"[$QueryName] batch=$batchId FAILED: ${e.getMessage}", e)
        audit.logBatch(ServiceName, QueryName, batchIdStr, startedAt, Instant.now(),
          rowsIn = -1L, rowsOut = -1L, status = "FAILED", error = Some(e.getMessage),
          sourceSnapshotId = srcSnapshot, committedSnapshotId = None)
        Try(microBatch.unpersist())
        throw e
    }
  }

  // ---------------------------------------------------------------------------
  // (1) Manufacturer Organization side-effect upsert
  // ---------------------------------------------------------------------------

  /**
   * Build the DISTINCT manufacturer Organizations for this batch and MERGE them
   * into `silver.fhir_organization` using the doc's manufacturer MERGE (ON id +
   * `_src_bronze_table='bronze.open_payments_general'`, hash no-op, else
   * UPDATE * / INSERT *). Returns the number of staged manufacturer rows.
   */
  private def upsertManufacturers(
    spark:      SparkSession,
    audit:      AuditLogger,
    microBatch: DataFrame,
    orgFqn:     String,
    batchId:    Long
  ): Long = {
    val mfg = Mapping.manufacturerOrganizations(microBatch)
    mfg.cache()
    val n = mfg.count()
    if (n == 0) { mfg.unpersist(); return 0L }

    val view = s"__silver_mfg_src_$batchId"
    mfg.createOrReplaceTempView(view)
    val sql = manufacturerMergeSql(orgFqn, view)
    logger.debug(s"[$QueryName] batch=$batchId manufacturer MERGE SQL:\n$sql")
    // CRITICAL: inside foreachBatch, `mfg.sparkSession` is the cloned
    // per-micro-batch session — the temp view above is registered THERE, not in
    // the outer `spark`. Running the MERGE on the outer session throws
    // [TABLE_OR_VIEW_NOT_FOUND] for the source view. Use the batch's own session.
    val batchSpark = mfg.sparkSession
    batchSpark.sql(sql)
    batchSpark.catalog.dropTempView(view)

    audit.logMerge(ServiceName, orgFqn, batchId.toString, rowsInserted = n, rowsUpdated = 0L, rowsDeleted = 0L)
    mfg.unpersist()
    n
  }

  // ---------------------------------------------------------------------------
  // MERGE SQL builders (doc-faithful)
  // ---------------------------------------------------------------------------

  /**
   * The PaymentNotice MERGE, exactly the doc's §"MERGE INTO pattern" 4 branches:
   *   1. MATCHED AND hashes equal -> idempotent no-op (do not bump ingest ts)
   *   2. MATCHED AND src tombstone -> set status=cancelled, _is_deleted=true,
   *      refresh meta/event-ts/hash/ingest-ts
   *   3. MATCHED (content changed) -> UPDATE SET *
   *   4. NOT MATCHED -> INSERT *
   * `$src` is a registered view whose schema == [[Schema.paymentNoticeStruct]].
   */
  def paymentNoticeMergeSql(targetFqn: String, srcView: String): String =
    s"""MERGE INTO $targetFqn tgt
       |USING (SELECT * FROM $srcView) src
       |ON tgt.id = src.id
       |WHEN MATCHED AND tgt._hash_natural_key = src._hash_natural_key THEN
       |  UPDATE SET tgt._silver_ingest_ts = tgt._silver_ingest_ts
       |WHEN MATCHED AND src._is_deleted = true THEN
       |  UPDATE SET
       |    tgt.status            = 'cancelled',
       |    tgt._is_deleted       = true,
       |    tgt.meta              = src.meta,
       |    tgt._src_event_ts     = src._src_event_ts,
       |    tgt._hash_natural_key = src._hash_natural_key,
       |    tgt._silver_ingest_ts = src._silver_ingest_ts
       |WHEN MATCHED THEN
       |  UPDATE SET *
       |WHEN NOT MATCHED THEN
       |  INSERT *""".stripMargin

  /**
   * The manufacturer Organization MERGE, exactly the doc's §"Manufacturer
   * Organization rows" 3 branches. The ON clause includes the
   * `_src_bronze_table` predicate so an NPPES Organization with the same id is
   * kept distinct (Open Payments uses its own opaque manufacturer id, not NPI).
   */
  def manufacturerMergeSql(orgFqn: String, srcView: String): String =
    s"""MERGE INTO $orgFqn tgt
       |USING (SELECT * FROM $srcView) src
       |ON tgt.id = src.id AND tgt._src_bronze_table = '${Schema.SourceLineage}'
       |WHEN MATCHED AND tgt._hash_natural_key = src._hash_natural_key THEN
       |  UPDATE SET tgt._silver_ingest_ts = tgt._silver_ingest_ts
       |WHEN MATCHED THEN
       |  UPDATE SET *
       |WHEN NOT MATCHED THEN
       |  INSERT *""".stripMargin

  // ---------------------------------------------------------------------------
  // Validation rules (PaymentNotice / SunshineActPayment)
  // ---------------------------------------------------------------------------

  /**
   * Structural rules for the SunshineActPayment profile's required elements,
   * checkable against [[Schema.paymentNoticeStruct]]. Deeper value-set binding
   * is out of scope for the POC (consistent with the other resources in
   * `FhirValidation`).
   */
  val paymentNoticeRules: Seq[Rule] = Seq(
    Rule("PaymentNotice.id is required", FhirValidation.present("id")),
    Rule("PaymentNotice.identifier is required (>=1)", FhirValidation.nonEmptyArray("identifier")),
    Rule("PaymentNotice.identifier must include the Sunshine Act record-id",
      FhirValidation.arrayContainsField("identifier", "system",
        Seq("http://cms.gov/sunshine-act/record-id"))),
    Rule("PaymentNotice.status is required", FhirValidation.present("status")),
    Rule("PaymentNotice.status must be active|cancelled",
      FhirValidation.inSet("status", Seq("active", "cancelled"))),
    Rule("PaymentNotice.created is required", col("created").isNotNull),
    Rule("PaymentNotice.recipient reference is required", FhirValidation.structPresent("recipient")),
    Rule("PaymentNotice.provider (manufacturer/GPO) reference is required",
      FhirValidation.structPresent("provider")),
    Rule("PaymentNotice.amount.value is required", col("amount.value").isNotNull),
    Rule("PaymentNotice.amount.currency must be USD",
      FhirValidation.inSet("amount.currency", Seq("USD")))
  )

  // ---------------------------------------------------------------------------
  // DLQ routing (mirrors SilverTransform.routeDlq: audit.dlq_events +
  // silver.fhir_dead_letters)
  // ---------------------------------------------------------------------------

  private def routeDlq(spark: SparkSession, audit: AuditLogger, dlqDF: DataFrame): Unit = {
    val rows = dlqDF
      .select(
        col("id").cast("string").as("natural_key"),
        col(EnvelopeColumns.Silver.SrcBronzeTable).cast("string").as("src_bronze_table"),
        col(FhirValidation.ErrorsColumn).as("errors"),
        to_json(struct(dlqDF.columns.map(col): _*)).as("raw_payload")
      )
      .collect()

    rows.foreach { r =>
      val naturalKey = Option(r.getAs[String]("natural_key")).getOrElse("")
      val srcTable   = Option(r.getAs[String]("src_bronze_table")).getOrElse(Schema.SourceLineage)
      // Spark stores array columns as scala.collection.mutable.ArraySeq in Scala
      // 2.13; getAs[Seq[String]] (Seq == immutable.Seq) does an unchecked
      // asInstanceOf that throws ClassCastException at runtime. Cast to the
      // general scala.collection.Seq supertype, then materialise to immutable.
      val errs       = Option(r.getAs[scala.collection.Seq[String]]("errors"))
                         .map(_.toList).getOrElse(List.empty[String])
      val raw        = Option(r.getAs[String]("raw_payload")).getOrElse("")
      audit.logDlq(ServiceName, srcTable, Schema.ResourceType, naturalKey, errs, raw)
    }

    val deadLettersFqn =
      s"${spark.conf.get("spark.sql.defaultCatalog", "lakehouse")}.${IcebergCatalog.Namespace.Silver}.fhir_dead_letters"
    try {
      if (spark.catalog.tableExists(deadLettersFqn)) {
        dlqDF.select(
          lit(ServiceName).as("service_name"),
          lit(Schema.ResourceType).as("resource_type"),
          col("id").cast("string").as("natural_key"),
          col(FhirValidation.ErrorsColumn).as("validation_errors"),
          to_json(struct(dlqDF.columns.map(col): _*)).as("raw_payload"),
          current_timestamp().as("event_ts")
        ).write.format("iceberg").mode("append").saveAsTable(deadLettersFqn)
      } else {
        logger.warn(s"[$QueryName] $deadLettersFqn missing; DLQ rows recorded to audit only")
      }
    } catch {
      case e: Throwable =>
        logger.warn(s"[$QueryName] failed to append to $deadLettersFqn: ${e.getMessage}")
    }
  }

  // ---------------------------------------------------------------------------
  // merge_metrics from the target's latest Iceberg snapshot summary
  // ---------------------------------------------------------------------------

  private def emitMergeMetrics(spark: SparkSession, audit: AuditLogger, targetFqn: String, batchId: String): Unit = {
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
      val updated  = summary.get("updated-records").flatMap(_.toLongOption).getOrElse(0L)
      audit.logMerge(ServiceName, targetFqn, batchId, inserted, updated, deleted)
    } catch {
      case e: Throwable =>
        logger.warn(s"[$QueryName] could not read merge metrics from $targetFqn.snapshots: ${e.getMessage}")
        audit.logMerge(ServiceName, targetFqn, batchId, 0L, 0L, 0L)
    }
  }
}

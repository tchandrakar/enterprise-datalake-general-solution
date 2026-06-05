package com.hilabs.lakehouse.gold.GoldProvider360

import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.apache.spark.sql.{Column, DataFrame, SparkSession}

import scala.util.control.NonFatal

import com.hilabs.lakehouse.common.audit.AuditLogger
import com.hilabs.lakehouse.common.{Checkpoints, Config, IcebergCatalog, MergeHelpers}

/**
 * The `gold.provider_360` materialiser — one row per NPI rolling up
 * Practitioner / Organization / Location / Endpoint / PractitionerRole (DAC
 * enrolment + MIPS) plus lifetime Open Payments totals.
 *
 * Lifted verbatim (logic-wise) from the monolithic `gold-transformer`'s
 * `GoldProvider360` transform; the only structural change is that this is now a
 * standalone streaming app with its own MERGE-metrics audit emission.
 *
 * Streaming shape
 * ---------------
 * The driving stream is `silver.fhir_practitioner` read as an Iceberg
 * incremental-snapshot stream. The micro-batch only carries the NPIs touched
 * since the last committed snapshot; the heavy reference joins happen inside
 * `foreachBatch`, where we are free to read the other Silver tables in batch
 * mode and predicate-prune them against the touched NPIs. Driving off a single
 * stream keeps offset/watermark bookkeeping trivial: any staleness on a joined
 * reference table self-heals on the next micro-batch (Iceberg + MoR MERGE make
 * the re-MERGE cheap).
 *
 * MERGE key: `npi`. Idempotency guard: `src._gold_ingest_ts > tgt._gold_ingest_ts`.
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

  /** Logical name — CLI flag value, checkpoint key, audit service/query name. */
  val name: String        = "provider_360"
  val serviceName: String = "gold-provider-360"
  def queryName: String   = s"gold_$name"

  def targetTable(cfg: Config.AppConfig): String =
    Schema.targetTable(cfg)

  /** Checkpoint under `s3a://warehouse/_checkpoints/gold-provider-360/lakehouse_gold_provider_360`. */
  def checkpointLocation(cfg: Config.AppConfig): String =
    Checkpoints.locationFor(serviceName, s"lakehouse_gold_$name", cfg)

  // ---------------------------------------------------------------------------
  // Streaming wiring
  // ---------------------------------------------------------------------------

  /**
   * The streaming source: incremental snapshots of `silver.fhir_practitioner`.
   * We project down to just the change key so the planner prunes the rest; the
   * substantive read happens batch-side in [[foreachBatchLogic]].
   */
  def sourceStream(spark: SparkSession, cfg: Config.AppConfig): DataFrame = {
    val practitionerStream = spark.readStream
      .format("iceberg")
      .option("stream-from-timestamp", "0")
      .table(SilverSources.Practitioner)

    // The Silver FHIR tables are pure FHIR R4 / US Core resources: they carry NO
    // flat `npi` column. The NPI lives inside the `identifier` array as the
    // element whose system is the US-NPI system. Derive it here so the change
    // key the stream carries is the NPI, exactly as the downstream MERGE expects.
    practitionerStream
      .select(npiFromIdentifier(col("identifier")).as("npi"))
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
  // Per-batch logic — shape the wide row, MERGE, emit merge_metrics.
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

    val viewName     = s"src_provider_360_b$batchId"
    val touchedNpis  = batchDf.select("npi").distinct().cache()
    val touchedCount = touchedNpis.count()
    logger.info(s"[$name] batch=$batchId touched_npis=$touchedCount")

    // Static (batch-mode) reads of the rest of the Silver layer. The inner /
    // left joins against `touchedNpis` push the NPI predicate down so these
    // reads stay cheap even though the base tables are large.
    val practitioner     = spark.read.format("iceberg").table(SilverSources.Practitioner)
    val organization     = spark.read.format("iceberg").table(SilverSources.Organization)
    val location         = spark.read.format("iceberg").table(SilverSources.Location)
    val practitionerRole = spark.read.format("iceberg").table(SilverSources.PractitionerRole)
    val endpoint         = spark.read.format("iceberg").table(SilverSources.Endpoint)
    val paymentNotice    = spark.read.format("iceberg").table(SilverSources.PaymentNotice)

    // The Silver tables are FHIR R4 / US Core resources — there is no flat `npi`
    // column on any of them, and the rollup attributes live inside nested FHIR
    // structs. We derive the join NPI from each resource's natural FHIR carrier
    // (the resource's own `identifier` array, or the NPI on the relevant
    // Reference for child resources) and project each gold column out of its
    // real FHIR field. The output row shape (1 per NPI, the full
    // gold.provider_360 column set) is unchanged.
    val practitionerNarrowed = practitioner
      .withColumn("npi", npiFromIdentifier(col("identifier")))
      .join(touchedNpis, Seq("npi"), "inner")
      .select(
        col("npi"),
        practitionerLegalName(col("name")).as("legal_name"),
        // Primary specialty: NUCC taxonomy code from the first qualification slot.
        firstTaxonomyCode(col("qualification")).as("primary_specialty"),
        allTaxonomyCodes(col("qualification")).as("taxonomies")
      )

    // Organization name keyed by the organization's own NPI identifier. (Empty
    // in the current dataset; the left-join below then leaves it null.)
    val organizationNarrowed = organization
      .withColumn("npi", npiFromIdentifier(col("identifier")))
      .filter(col("npi").isNotNull)
      .join(touchedNpis, Seq("npi"), "inner")
      .select(
        col("npi"),
        coalesce(col("name"), lit(null).cast("string")).as("organization_name")
      )

    // Locations roll up into ARRAY<STRUCT<state, postal_code, location_id>>.
    // The "primary" practice state/county is the first non-null row. FHIR
    // Location is keyed to a provider via its managingOrganization NPI, the
    // practice state/postal/county come from the Location.address struct, and
    // the location id is Location.id.
    val locByNpi = location
      .withColumn("npi", referenceNpi(col("managingorganization")))
      .filter(col("npi").isNotNull)
      .join(touchedNpis, Seq("npi"), "inner")
      .groupBy("npi")
      .agg(
        collect_list(
          struct(
            col("address.state").as("state"),
            col("address.postalCode").as("postal_code"),
            col("id").as("location_id")
          )
        ).as("locations"),
        first(col("address.state"), ignoreNulls = true).as("primary_practice_state"),
        first(col("address.district"), ignoreNulls = true).as("primary_practice_county")
      )

    // FHIR Endpoint is tied to a provider via its managingOrganization NPI; the
    // gold "endpoint" string is Endpoint.address (the connection URL/address).
    val endpointByNpi = endpoint
      .withColumn("npi", referenceNpi(col("managingorganization")))
      .filter(col("npi").isNotNull && col("address").isNotNull)
      .join(touchedNpis, Seq("npi"), "inner")
      .groupBy("npi")
      .agg(collect_list(col("address")).as("endpoints"))

    // PractitionerRole carries the practitioner NPI on its `practitioner`
    // Reference. The silver-fhir data does not surface DAC-enrolment or a MIPS
    // score (no such FHIR element/extension exists in the mapped resource), so
    // those two columns stay well-typed nulls/false to preserve the gold schema.
    // We still left-join the role table so a touched NPI with a role is retained.
    val roleByNpi = practitionerRole
      .withColumn("npi", referenceNpi(col("practitioner")))
      .filter(col("npi").isNotNull)
      .join(touchedNpis, Seq("npi"), "inner")
      .groupBy("npi")
      .agg(
        // No DAC/MIPS source in silver-fhir — emit the schema-preserving defaults.
        lit(false).as("dac_enrolled"),
        lit(null).cast("decimal(5,2)").as("mips_score")
      )

    // FHIR PaymentNotice ties an Open Payments record to a provider via its
    // `provider` Reference NPI; amount is PaymentNotice.amount.value and the
    // payment date is PaymentNotice.paymentdate.
    val paymentRollup = paymentNotice
      .withColumn("npi", referenceNpi(col("provider")))
      .filter(col("npi").isNotNull)
      .join(touchedNpis, Seq("npi"), "inner")
      .groupBy("npi")
      .agg(
        count(lit(1)).as("payments_received_count_lifetime"),
        sum(col("amount.value")).cast("decimal(18,2)").as("payments_received_amount_lifetime"),
        max(col("paymentdate")).as("last_payment_date")
      )

    val joined: DataFrame = practitionerNarrowed
      .join(organizationNarrowed, Seq("npi"), "left_outer")
      .join(locByNpi, Seq("npi"), "left_outer")
      .join(endpointByNpi, Seq("npi"), "left_outer")
      .join(roleByNpi, Seq("npi"), "left_outer")
      .join(paymentRollup, Seq("npi"), "left_outer")
      .select(
        col("npi"),
        col("legal_name"),
        col("organization_name"),
        col("primary_specialty"),
        col("primary_practice_state"),
        col("primary_practice_county"),
        coalesce(col("taxonomies"), array().cast("array<string>")).as("taxonomies"),
        coalesce(
          col("locations"),
          array().cast("array<struct<state:string,postal_code:string,location_id:string>>")
        ).as("locations"),
        coalesce(col("endpoints"), array().cast("array<string>")).as("endpoints"),
        coalesce(col("dac_enrolled"), lit(false)).as("dac_enrolled"),
        col("mips_score").cast("decimal(5,2)").as("mips_score"),
        coalesce(col("payments_received_count_lifetime"), lit(0L)).as("payments_received_count_lifetime"),
        coalesce(col("payments_received_amount_lifetime"), lit(0).cast("decimal(18,2)"))
          .as("payments_received_amount_lifetime"),
        col("last_payment_date"),
        current_timestamp().as("_gold_ingest_ts")
      )

    joined.createOrReplaceTempView(viewName)

    val sql = mergeSql(cfg, viewName)
    logger.debug(s"[$name] MERGE SQL:\n$sql")

    val before = latestSnapshot(spark, targetFqn)
    // foreachBatch: the temp view lives in `joined.sparkSession` (the per-batch
    // cloned session), not the outer `spark` — run the MERGE on that same session
    // or Spark throws [TABLE_OR_VIEW_NOT_FOUND] for the source view.
    joined.sparkSession.sql(sql)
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
      target      = targetTable(cfg),
      businessKey = Seq("npi"),
      nonKeyColumns = Seq(
        "legal_name",
        "organization_name",
        "primary_specialty",
        "primary_practice_state",
        "primary_practice_county",
        "taxonomies",
        "locations",
        "endpoints",
        "dac_enrolled",
        "mips_score",
        "payments_received_count_lifetime",
        "payments_received_amount_lifetime",
        "last_payment_date",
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

  // ---------------------------------------------------------------------------
  // FHIR field extractors
  //
  // The Silver layer stores pure FHIR R4 / US Core resources. None of them
  // expose a flat `npi` column; the NPI lives inside the FHIR `identifier`
  // array (system = US-NPI) and the rollup attributes live in nested structs.
  // These helpers translate those FHIR shapes into the flat columns the gold
  // transform joins on and writes.
  // ---------------------------------------------------------------------------

  /**
   * Extract the NPI value from a FHIR `identifier` array column. Picks the
   * element whose `system` is the US-NPI system (case-insensitively, also
   * tolerating the short `NPI`/`us-npi` forms), falling back to the first
   * identifier whose system simply contains "npi". Returns null when no NPI
   * identifier is present.
   *
   * @param identifier a `array<struct<... system, value ...>>` Column.
   */
  private[GoldProvider360] def npiFromIdentifier(identifier: Column): Column = {
    val npiOnly = filter(
      identifier,
      id => lower(coalesce(id.getField("system"), lit(""))).contains("npi")
    )
    element_at(npiOnly, 1).getField("value")
  }

  /**
   * Extract the provider NPI carried on a FHIR Reference struct. Prefers the
   * `reference.identifier.value` (populated when `identifier.system` is the
   * US-NPI system), falling back to parsing it out of the `reference` string
   * (`ResourceType/<npi>`). Returns null when neither is present.
   *
   * @param reference a `struct<reference, type, identifier:struct<system,value>, display>` Column.
   */
  private[GoldProvider360] def referenceNpi(reference: Column): Column = {
    val identValue = reference.getField("identifier").getField("value")
    val identSys   = reference.getField("identifier").getField("system")
    val fromIdent  =
      when(lower(coalesce(identSys, lit(""))).contains("npi"), identValue)
    // Fallback: the literal id after the last '/' in `ResourceType/<npi>`.
    val fromRef    = element_at(split(reference.getField("reference"), "/"), -1)
    coalesce(fromIdent, fromRef)
  }

  /**
   * Provider legal name from the FHIR `name` array (HumanName). Uses the first
   * entry's `text` if present, otherwise composes `family, given...`.
   *
   * @param name a `array<struct<use, text, family, given:array<string> ...>>` Column.
   */
  private[GoldProvider360] def practitionerLegalName(name: Column): Column = {
    val first      = element_at(name, 1)
    val family     = first.getField("family")
    val givenNames = array_join(coalesce(first.getField("given"), array().cast("array<string>")), " ")
    val composed   = trim(concat_ws(", ", family, givenNames))
    coalesce(first.getField("text"), nullIfBlank(composed))
  }

  /**
   * All NUCC taxonomy codes from the FHIR `qualification` array
   * (`qualification[].code.coding[].code`), de-duplicated and null-stripped.
   *
   * @param qualification a `array<struct<code:struct<coding:array<struct<code ...>>>>>` Column.
   */
  private[GoldProvider360] def allTaxonomyCodes(qualification: Column): Column =
    array_distinct(
      filter(
        transform(
          coalesce(qualification, array().cast(qualificationArrayType)),
          q => q.getField("code").getField("coding").getItem(0).getField("code")
        ),
        c => c.isNotNull
      )
    )

  /** The single "primary" taxonomy code — the first non-null qualification code. */
  private[GoldProvider360] def firstTaxonomyCode(qualification: Column): Column =
    element_at(allTaxonomyCodes(qualification), 1)

  /** Trim-aware "" -> null. */
  private def nullIfBlank(c: Column): Column =
    when(length(trim(coalesce(c, lit("")))) === 0, lit(null).cast("string")).otherwise(c)

  /**
   * Empty-array literal type for `qualification`. Only the
   * `code.coding[0].code` path is read, so the struct only needs to expose that
   * spine for the `coalesce(..., empty)` no-op fallback to type-check.
   */
  private val qualificationArrayType: String =
    "array<struct<code:struct<coding:array<struct<code:string>>>>>"

  /** FQNs of the canonical Silver FHIR tables we read from. */
  object SilverSources {
    val Practitioner      = IcebergCatalog.qualifyTable("lakehouse", IcebergCatalog.Namespace.Silver, "fhir_practitioner")
    val Organization      = IcebergCatalog.qualifyTable("lakehouse", IcebergCatalog.Namespace.Silver, "fhir_organization")
    val Location          = IcebergCatalog.qualifyTable("lakehouse", IcebergCatalog.Namespace.Silver, "fhir_location")
    val PractitionerRole  = IcebergCatalog.qualifyTable("lakehouse", IcebergCatalog.Namespace.Silver, "fhir_practitioner_role")
    val Endpoint          = IcebergCatalog.qualifyTable("lakehouse", IcebergCatalog.Namespace.Silver, "fhir_endpoint")
    val PaymentNotice     = IcebergCatalog.qualifyTable("lakehouse", IcebergCatalog.Namespace.Silver, "fhir_payment_notice")

    val All: Seq[String] = Seq(Practitioner, Organization, Location, PractitionerRole, Endpoint, PaymentNotice)
  }

  /** Per-commit Iceberg snapshot counters used to derive merge_metrics. */
  private final case class SnapshotStat(snapshotId: Long, added: Long, updated: Long, deleted: Long)
}

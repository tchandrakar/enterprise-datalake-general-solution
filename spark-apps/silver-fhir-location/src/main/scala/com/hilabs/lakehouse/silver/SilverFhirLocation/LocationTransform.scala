package com.hilabs.lakehouse.silver.SilverFhirLocation

import org.apache.spark.sql.functions.col
import org.apache.spark.sql.{DataFrame, SparkSession}

import com.hilabs.lakehouse.common.fhir.SilverTransform
import com.hilabs.lakehouse.common.{Config, EnvelopeColumns, IcebergCatalog}

/**
 * The `silver.fhir_location` streaming transform (US Core Location).
 *
 * Extends [[SilverTransform]], which wires the whole pipeline:
 *   incremental Iceberg `readStream` on the anchor Bronze table ->
 *   `foreachBatch` -> [[buildResourceDF]] (this class) -> `validateResources`
 *   (registered `Location` rules in `FhirValidation`) -> route failures to
 *   `audit.dlq_events` + `silver.fhir_dead_letters` -> `MERGE INTO` on the
 *   business key -> emit `batch_history` + `merge_metrics` audit rows.
 *
 * Materialization (per docs/03-fhir-silver-INDEX.md): Location depends only on
 * Organization for `managingOrganization`, which we model as a logical
 * `Reference(Organization/<NPI>)` (no hard join needed — the NPI is the org id).
 *
 * Anchor + secondary sources:
 *   - anchor  = `bronze.nppes_npi_monthly`        -> primary practice (seq = 0)
 *   - second  = `bronze.nppes_practice_location`  -> secondary practices (seq>=1)
 *
 * The anchor drives the micro-batch cadence. Inside each batch we additionally
 * read the secondary table as a BOUNDED snapshot, filtered to the NPIs present
 * in the current anchor delta (the orchestration doc's "keystone" pattern), so a
 * monthly NPPES refresh re-derives both the primary and the secondary Locations
 * for the touched NPIs in one MERGE.
 */
final class LocationTransform(
  anchorBronzeTable:    String = LocationTransform.DefaultAnchorTable,
  secondaryBronzeTable: String = LocationTransform.DefaultSecondaryTable
) extends SilverTransform {

  override val targetTable: String      = Schema.TableName            // "fhir_location"
  override val resourceType: String     = "Location"
  override val usCoreProfile: Option[String] = Some(Schema.ProfileUrl)

  /** head = anchor (drives the stream); tail = bounded snapshot read in-batch. */
  override val bronzeSources: Seq[String] = Seq(anchorBronzeTable, secondaryBronzeTable)

  /** MERGE join key on the target — the Location id (`nppes-pl-<NPI>-<seq>`). */
  override val businessKeys: Seq[String] = Seq("id")

  /** NPPES arrives monthly as a full overwrite snapshot; do NOT skip it. */
  override val skipOverwriteSnapshots: Boolean = false

  // ---------------------------------------------------------------------------
  // buildResourceDF: anchor micro-batch -> FHIR Location DataFrame (seq 0 + >=1)
  // ---------------------------------------------------------------------------

  override def buildResourceDF(spark: SparkSession, microBatchDF: DataFrame): DataFrame = {
    // Disable auto-broadcast joins for this transform. The anchor-status
    // enrichment (`enrichSecondaryWithNpiStatus`) joins a small driver-side
    // frame (distinct NPIs from this batch) that Spark would auto-broadcast.
    // Under local[*] memory pressure + the streaming ContextCleaner, that
    // broadcast block can be evicted mid-write ("Block broadcast_NN does not
    // exist"), which cancels the in-flight S3 write tasks (SdkInterruptedException)
    // and fails the whole batch. A sort-merge join has no broadcast block to lose.
    // Env-overridable (e.g. set a byte threshold to re-enable) without a rebuild.
    val autoBroadcast = sys.env.getOrElse("SILVER_LOCATION_AUTOBROADCAST", "-1")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", autoBroadcast)
    microBatchDF.sparkSession.conf.set("spark.sql.autoBroadcastJoinThreshold", autoBroadcast)

    val anchorFqn = IcebergCatalog.qualifyTable(
      configFromSpark(spark), IcebergCatalog.Namespace.Bronze, anchorBronzeTable)

    // (1) Primary practice locations (seq = 0) straight from the anchor delta.
    val primaryNorm = Mapping.normalizePrimary(microBatchDF)
    val primaryFhir = Mapping.assembleFhir(primaryNorm, anchorFqn)

    // (2) Secondary locations (seq >= 1) from the practice-location sidecar,
    //     bounded to the NPIs touched in this batch, enriched with NPI status
    //     from the anchor delta. If the sidecar table does not yet exist (early
    //     bootstrap / before bronze has ingested it), skip gracefully.
    val secondaryFhirOpt: Option[DataFrame] = {
      val secFqn = IcebergCatalog.qualifyTable(
        configFromSpark(spark), IcebergCatalog.Namespace.Bronze, secondaryBronzeTable)
      if (!spark.catalog.tableExists(secFqn)) {
        logger.warn(s"[$queryName] secondary table $secFqn not found; emitting primary (seq=0) only")
        None
      } else {
        // Collect the touched NPI set to the driver as plain values and filter the
        // sidecar with an `isin` predicate (NOT a DataFrame join). This is the
        // anchor delta — a small, bounded set per micro-batch — so the collect is
        // cheap.
        //
        // CRITICAL: do not prefilter the sidecar by *joining* against a frame
        // derived from `primaryNorm`. The secondary is later enriched
        // (`enrichSecondaryWithNpiStatus`) by joining against the anchor status
        // frame, which is ALSO derived from `primaryNorm`. A join-based prefilter
        // would carry `primaryNorm`'s logical plan into the secondary, so both
        // sides of the enrichment join would share that sub-plan. Spark's
        // self-join attribute dedup then fails to bind the equi-join key and
        // plans a Cartesian/BroadcastNestedLoop product, fanning ~Nx2000 rows and
        // OOM-ing the local[*] driver at the MERGE write. Using a value-based
        // `isin` keeps the sidecar lineage independent of `primaryNorm`.
        val touchedNpis: Array[String] = primaryNorm
          .select(col("n_npi"))
          .distinct()
          .as(org.apache.spark.sql.Encoders.STRING)
          .collect()

        val secAll = spark.read.format("iceberg").table(secFqn)
        val sec =
          if (touchedNpis.isEmpty) secAll.limit(0)
          else {
            // Splat an immutable Seq into the `isin` varargs, NOT the raw Array:
            // a raw Array splat triggers a defensive-copy deprecation and, on
            // Scala 2.13 + Spark, can surface as a mutable.ArraySeq vararg
            // ClassCastException. `.toIndexedSeq` yields an immutable.Seq.
            secAll.filter(col(Mapping.Pracloc.Npi).isin(touchedNpis.toIndexedSeq: _*))
          }

        val anchorStatus = Mapping.npiStatusFrame(primaryNorm)
        Some(Mapping.buildSecondary(spark, sec, anchorStatus, anchorFqn))
      }
    }

    secondaryFhirOpt match {
      case Some(sec) => primaryFhir.unionByName(sec)
      case None      => primaryFhir
    }
  }

  // ---------------------------------------------------------------------------
  // MERGE: faithful to docs/03-fhir-silver-1-nppes-to-fhir.md "MERGE INTO".
  //
  // The base trait's generic mergeSql copies every non-key column blindly. The
  // Location MERGE we want is the doc's resource MERGE:
  //   - ON tgt.id = src.id
  //   - tombstone DELETE when src._is_deleted
  //   - WHEN MATCHED (and the source is not older): rewrite payload, bump
  //     meta.versionId, force active/status off when newly deactivated, carry
  //     envelope; an out-of-order guard prevents a lagging stream regressing
  //     newer state.
  //   - WHEN NOT MATCHED: INSERT with versionId already '1' (set in Mapping).
  //
  // We special-case `meta` (versionId increment + preserve security/tag) and
  // `status` (forced 'inactive' on tombstone) and copy the remaining non-key,
  // non-meta columns generically from the projected source.
  // ---------------------------------------------------------------------------

  override def mergeSql(srcView: String, tgt: String, nonKeyColumns: Seq[String]): String = {
    val src = "src"
    val tg  = "tgt"

    // Columns we assign explicitly (handled below) — everything else is copied.
    val special = Set("meta", "status", EnvelopeColumns.Silver.IsDeleted)
    val copyCols = nonKeyColumns.filterNot(special.contains)

    val srcEventTs = EnvelopeColumns.Bronze.SrcEventTs
    val isDeleted  = EnvelopeColumns.Silver.IsDeleted

    val updateAssignments: String = {
      val generic = copyCols.map(c => s"$tg.$c = $src.$c")
      val metaAssign =
        s"""$tg.meta = named_struct(
           |  'versionId',   cast(cast(coalesce($tg.meta.versionId,'0') as int) + 1 as string),
           |  'lastUpdated', $src.meta.lastUpdated,
           |  'source',      $src.meta.source,
           |  'profile',     array('${Schema.ProfileUrl}'),
           |  'security',    $tg.meta.security,
           |  'tag',         $tg.meta.tag
           |)""".stripMargin
      val statusAssign =
        s"$tg.status = CASE WHEN $src.$isDeleted THEN 'inactive' ELSE $src.status END"
      val deletedAssign = s"$tg.$isDeleted = $src.$isDeleted"
      (generic :+ metaAssign :+ statusAssign :+ deletedAssign).mkString(",\n  ")
    }

    s"""MERGE INTO $tgt AS $tg
       |USING (SELECT * FROM $srcView) AS $src
       |ON $tg.id = $src.id
       |WHEN MATCHED AND $src.$isDeleted = true THEN DELETE
       |WHEN MATCHED AND ($src.$srcEventTs IS NULL OR $tg.$srcEventTs IS NULL OR $src.$srcEventTs >= $tg.$srcEventTs)
       |THEN UPDATE SET
       |  $updateAssignments
       |WHEN NOT MATCHED THEN INSERT *""".stripMargin
  }

  // ---------------------------------------------------------------------------
  // Helpers
  // ---------------------------------------------------------------------------

  /**
   * Reconstruct the catalog name from the live Spark session (set by
   * `Spark.buildSparkSession`) so qualifyTable doesn't need the AppConfig
   * threaded through `buildResourceDF` (the base trait does not pass it).
   */
  private def configFromSpark(spark: SparkSession): Config.AppConfig = {
    val catalog = spark.conf.get("spark.sql.defaultCatalog", "lakehouse")
    LocationTransform.minimalConfig(catalog)
  }
}

object LocationTransform {

  /**
   * Bronze anchor table (primary practice address). Matches the bronze-ingestor
   * `DatasetId` table name for the NPPES monthly full file. Overridable via
   * `SILVER_LOCATION_ANCHOR_TABLE` so a differently-named bronze table can be
   * pointed at without a rebuild.
   */
  val DefaultAnchorTable: String =
    sys.env.getOrElse("SILVER_LOCATION_ANCHOR_TABLE", "nppes_npi_monthly")

  /**
   * Bronze secondary table (practice-location sidecar). Overridable via
   * `SILVER_LOCATION_SECONDARY_TABLE`.
   *
   * NOTE: the spec text references `bronze.nppes_pracloc`; the scaffolded
   * bronze-ingestor registers this table as `nppes_practice_location`
   * (see bronze schemas/NppesPracticeLocationSchema). We default to the actual
   * scaffold name and leave the env override for any rename.
   */
  val DefaultSecondaryTable: String =
    sys.env.getOrElse("SILVER_LOCATION_SECONDARY_TABLE", "nppes_practice_location")

  /** A minimal AppConfig carrying only the catalog name (used for qualifyTable). */
  private[SilverFhirLocation] def minimalConfig(catalogName: String): Config.AppConfig =
    Config.AppConfig(
      appName = "silver-fhir-location",
      kafka   = Config.KafkaConfig(bootstrapServers = ""),
      minio   = Config.MinioConfig(endpoint = "", accessKey = "", secretKey = ""),
      catalog = Config.CatalogConfig(
        name     = catalogName,
        jdbcUrl  = "",
        jdbcUser = "",
        jdbcPass = ""
      )
    )
}

package com.hilabs.lakehouse.silver.practitionerrole

import org.apache.spark.sql.{DataFrame, SparkSession}

import com.hilabs.lakehouse.common.EnvelopeColumns
import com.hilabs.lakehouse.common.MergeHelpers
import com.hilabs.lakehouse.common.fhir.{FhirColumns, SilverTransform}

/**
 * The concrete [[SilverTransform]] for `silver.fhir_practitioner_role`,
 * derived from NPPES bronze.
 *
 * It plugs the [[Mapping]] projection into the shared streaming machinery
 * (incremental Iceberg read on the anchor Bronze table -> `foreachBatch` ->
 * validate -> MERGE -> audit). The only resource-specific overrides are:
 *
 *   - [[buildResourceDF]] delegates to [[Mapping.buildResourceDF]];
 *   - [[mergeSql]] implements the doc's `meta.versionId` bump-on-change /
 *     keep-on-idempotent-replay semantics (the default helper would otherwise
 *     overwrite `meta` with the source's first-version meta on every UPDATE).
 *
 * Validation, DLQ routing, batch_history + merge_metrics emission, checkpointing
 * and the out-of-order guard all come from the base trait unchanged.
 */
class SilverFhirPractitionerRoleTransform extends SilverTransform {

  override def targetTable: String = Schema.TableName

  override def resourceType: String = Schema.ResourceType

  override def usCoreProfile: Option[String] = Some(FhirColumns.UsCoreProfiles.PractitionerRole)

  /**
   * The NPPES NPI monthly file is the anchor (and only) Bronze source. It is the
   * same anchor as Practitioner/Organization/Location, but each Silver service
   * keeps its own checkpoint so they advance independently.
   */
  override def bronzeSources: Seq[String] = Seq(Mapping.BronzeSource)

  override def businessKeys: Seq[String] = Schema.BusinessKey

  /**
   * NPPES arrives monthly as a full snapshot (`overwrite` Iceberg snapshots). We
   * do NOT skip overwrite snapshots, so a monthly refresh re-derives the roles.
   * Mirrors the base default but stated explicitly for this large anchor.
   */
  override def skipOverwriteSnapshots: Boolean = false

  override def buildResourceDF(spark: SparkSession, microBatchDF: DataFrame): DataFrame =
    Mapping.buildResourceDF(spark, microBatchDF)

  /**
   * MERGE with PractitionerRole-specific `meta` handling, per
   * docs/03-fhir-silver-1-nppes-to-fhir.md §"MERGE INTO pattern":
   *
   *   - ON MATCH: update every payload + lineage column from src, BUT recompute
   *     `meta` so `versionId` is string-incremented and `lastUpdated/source` come
   *     from the new event, while `security/tag` are preserved from the target.
   *   - tombstone DELETE when `src._is_deleted = true`.
   *   - out-of-order guard `src._src_event_ts >= tgt._src_event_ts` so a lagging
   *     replay can't regress newer state.
   *   - ON NO MATCH: insert with the source's first-version meta (versionId='1',
   *     already produced by [[Mapping]]).
   *
   * Built by hand (not via `MergeHelpers.buildMergeSql`) because the meta column
   * needs a computed assignment rather than a straight `tgt.meta = src.meta`.
   */
  override def mergeSql(srcView: String, tgt: String, nonKeyColumns: Seq[String]): String = {
    val profileUrl = usCoreProfile.getOrElse("")
    val srcEventTs = EnvelopeColumns.Bronze.SrcEventTs
    val isDeleted  = EnvelopeColumns.Silver.IsDeleted

    // UPDATE assignments for every non-key column EXCEPT meta (meta is computed).
    val updatableCols = nonKeyColumns.filterNot(_ == "meta")
    val updAssignments = updatableCols.map(c => s"  tgt.$c = src.$c").mkString(",\n")

    val metaUpdate =
      s"""  tgt.meta = named_struct(
         |    'versionId',   cast(cast(coalesce(tgt.meta.versionId,'0') as int) + 1 as string),
         |    'lastUpdated', src.$srcEventTs,
         |    'source',      src.${EnvelopeColumns.Silver.SrcBronzeTable},
         |    'profile',     array('$profileUrl'),
         |    'security',    tgt.meta.security,
         |    'tag',         tgt.meta.tag
         |  )""".stripMargin

    val on = MergeHelpers.buildMergePredicate(
      MergeHelpers.MergeSpec(target = tgt, businessKey = businessKeys, nonKeyColumns = nonKeyColumns)
    )

    val ins = MergeHelpers.buildInsertAssignments(
      MergeHelpers.MergeSpec(target = tgt, businessKey = businessKeys, nonKeyColumns = nonKeyColumns)
    )

    s"""MERGE INTO $tgt AS tgt
       |USING (SELECT * FROM $srcView) AS src
       |ON $on
       |WHEN MATCHED AND src.$isDeleted = true THEN DELETE
       |WHEN MATCHED AND (src.$srcEventTs >= tgt.$srcEventTs) THEN UPDATE SET
       |$updAssignments,
       |$metaUpdate
       |WHEN NOT MATCHED THEN INSERT $ins""".stripMargin
  }
}

package com.hilabs.lakehouse.silver.SilverFhirHealthcareService

import org.apache.spark.sql.functions._
import org.apache.spark.sql.{Column, DataFrame, SparkSession}

import com.hilabs.lakehouse.common.EnvelopeColumns
import com.hilabs.lakehouse.common.fhir.{FhirValidation, SilverTransform}

/**
 * The DAC -> FHIR HealthcareService Silver transform.
 *
 * Extends [[SilverTransform]], which owns the full streaming wiring:
 * incremental Iceberg `readStream` on the anchor Bronze table -> `foreachBatch`
 * -> validate -> MERGE INTO -> emit `batch_history` / `merge_metrics` / `dlq`
 * audit rows. This class only supplies the resource-specific pieces:
 *
 *   - [[targetTable]] / [[resourceType]] / [[usCoreProfile]] / [[businessKeys]],
 *   - [[bronzeSources]] (the DAC national file is the single anchor),
 *   - [[buildResourceDF]] — the Bronze->FHIR projection (delegates to
 *     [[Mapping]] + adds the silver envelope), and
 *   - [[validateResources]] — HealthcareService structural rules, which are NOT
 *     in [[FhirValidation.byResourceType]] (that registry stops at Practitioner/
 *     Organization/Location/PractitionerRole/Endpoint), so we register them here.
 *
 * Materialization order (docs/03-fhir-silver-INDEX.md): HealthcareService
 * depends on Organization (for `providedBy`). It is created from DAC only — no
 * NPPES analog — so this transform is purely CREATE/replace keyed on the unique
 * resource `id`; there is no cross-source array enrichment to merge, which is
 * why the inherited full-column MERGE (keyed on `id`, tombstone on `_is_deleted`,
 * out-of-order guard on `_src_event_ts`) is exactly right.
 */
object Transform extends SilverTransform {

  override def targetTable: String = Schema.TableName

  override def resourceType: String = Schema.ResourceType

  override def usCoreProfile: Option[String] = Some(Schema.UsCoreProfile)

  /** Single anchor: the DAC national downloadable bronze table. */
  override def bronzeSources: Seq[String] = Seq(Mapping.BronzeTable)

  override def businessKeys: Seq[String] = Schema.BusinessKey

  /** DAC arrives weekly as a full snapshot; re-derive Silver on each refresh. */
  override def skipOverwriteSnapshots: Boolean = false

  // ---------------------------------------------------------------------------
  // Bronze -> FHIR projection
  // ---------------------------------------------------------------------------

  /**
   * Project a DAC bronze micro-batch into a fully-formed HealthcareService
   * DataFrame whose schema matches [[Schema.sparkSchema]] (resource payload +
   * the four silver-envelope columns).
   *
   * Pipeline:
   *   1. [[Mapping.explodeServices]] — one row per (NPI, group, CCN|telehealth),
   *   2. [[Mapping.toResourceDF]]    — project to the FHIR payload + provenance,
   *   3. `EnvelopeColumns.addSilverEnvelope` — hash the natural key (`id`) and
   *      stamp `_silver_ingest_ts`, `_src_bronze_table`, `_is_deleted`.
   */
  override def buildResourceDF(spark: SparkSession, microBatchDF: DataFrame): DataFrame = {
    val exploded  = Mapping.explodeServices(microBatchDF)
    val projected = Mapping.toResourceDF(exploded)

    val withEnvelope = EnvelopeColumns.addSilverEnvelope(
      df             = projected,
      srcBronzeTable = s"bronze.${Mapping.BronzeTable}",
      naturalKeyCols = Mapping.naturalKeyColumns,
      isDeleted      = lit(false)
    )

    // Re-order to the canonical schema column order so the MERGE column list is
    // stable and the DataFrame lines up with the Iceberg table exactly.
    withEnvelope.select(Schema.fieldNames.map(col): _*)
  }

  // ---------------------------------------------------------------------------
  // Validation — HealthcareService rules (not in the base FhirValidation map)
  // ---------------------------------------------------------------------------

  /**
   * US Core HealthcareService structural invariants the Silver DDL relies on.
   *
   * Note `providedBy` is 0..1 in FHIR/US Core — we do NOT hard-require it (a
   * no-group telehealth service legitimately has no Organization to attribute
   * to). Instead we require the row be *meaningful*: it must carry either a
   * `providedBy` reference OR at least one specialty, so we never persist an
   * empty service shell.
   */
  val healthcareServiceRules: Seq[FhirValidation.Rule] = Seq(
    FhirValidation.Rule("HealthcareService.id is required",
      FhirValidation.present("id")),
    FhirValidation.Rule("HealthcareService.active is required",
      col("active").isNotNull),
    FhirValidation.Rule("HealthcareService must have a providedBy reference OR at least one specialty",
      providedByPresent || FhirValidation.nonEmptyArray("specialty")),
    FhirValidation.Rule("HealthcareService.meta.profile must include us-core-healthcareservice",
      metaProfileHasUsCore)
  )

  /** `providedBy` is present when its `reference` string is non-null/non-blank. */
  private def providedByPresent: Column = {
    val ref = col("providedBy.reference")
    ref.isNotNull && length(trim(ref)) > 0
  }

  /** `meta.profile` array contains the us-core-healthcareservice profile URL. */
  private def metaProfileHasUsCore: Column = {
    val profile = col("meta.profile")
    profile.isNotNull && array_contains(profile, Schema.UsCoreProfile)
  }

  /**
   * Override the base pass-through (HealthcareService is absent from the
   * registry) with our own rule set. Returns `(validDF, dlqDF)`; the DLQ side
   * carries [[FhirValidation.ErrorsColumn]] for the inherited DLQ routing.
   */
  override def validateResources(df: DataFrame): (DataFrame, DataFrame) =
    FhirValidation.partition(df, healthcareServiceRules)
}

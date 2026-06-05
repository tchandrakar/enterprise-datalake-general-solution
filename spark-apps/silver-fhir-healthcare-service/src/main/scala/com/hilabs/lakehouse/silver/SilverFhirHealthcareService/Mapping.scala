package com.hilabs.lakehouse.silver.SilverFhirHealthcareService

import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{ArrayType, StringType}
import org.apache.spark.sql.{Column, DataFrame}

import com.hilabs.lakehouse.common.EnvelopeColumns
import com.hilabs.lakehouse.common.fhir.FhirColumns
import com.hilabs.lakehouse.common.fhir.FhirColumns.{IdentifierSystems, UsCoreProfiles}

/**
 * Bronze (`bronze.dac_national_downloadable`) -> FHIR HealthcareService column
 * expressions, implementing docs/03-fhir-silver-2-dac-to-fhir.md
 * §"New: silver.fhir_healthcare_service" + the exhaustive DAC->FHIR column map.
 *
 * Cardinality (from the doc):
 *   one row per distinct `(Practitioner NPI, Group PAC ID, Hospital CCN)` for
 *   each hospital affiliation, PLUS one "telehealth" service per
 *   `(Practitioner NPI, Group PAC ID)` when the DAC telehealth flag is true and
 *   no CCN-anchored row covers it.
 *
 *   id strategy: `dac-hcs-<npi>-<groupPacId|'nogroup'>-<ccn|'telehealth'>-<seq>`.
 *
 * IMPORTANT — Hospital CCN columns are NOT present in the current DAC bronze
 * schema. The cached header `resources/schemas/dac_national.fileheader.csv`
 * (com.hilabs.lakehouse.bronze.schemas.DacNationalSchema, 31 cols) has no
 * `hosp_afl_*` / CCN field. The doc's column map references
 * "Hospital affiliation CCN 1..5", which belongs to a different CMS DAC export
 * variant. We therefore:
 *   - detect CCN columns at runtime (forward-compatible — if a future bronze
 *     refresh adds them, the explosion picks them up automatically), and
 *   - when absent, emit telehealth-only HealthcareService rows so the pipeline
 *     produces valid output against the real 31-col file.
 * Every CCN-dependent decision is flagged `// TODO(cross-ref)`.
 */
object Mapping {

  /** Bronze table this transform reads (unqualified). */
  val BronzeTable: String = "dac_national_downloadable"

  // ---------------------------------------------------------------------------
  // Bronze column names — the exact CSV header of the DAC national file.
  // (See resources/schemas/dac_national.fileheader.csv in bronze-ingestor.)
  // Spark backtick-quotes the ones with spaces / slashes.
  // ---------------------------------------------------------------------------
  private object Col {
    val Npi          = col("NPI")
    val GroupPacId   = col("org_pac_id")        // DAC "Group PAC ID"
    val FacilityName = col("`Facility Name`")
    val PriSpec      = col("pri_spec")
    val SecSpec1     = col("sec_spec_1")
    val SecSpec2     = col("sec_spec_2")
    val SecSpec3     = col("sec_spec_3")
    val SecSpec4     = col("sec_spec_4")
    val Telehealth   = col("Telehlth")          // 'Y'/'N'/'M' or blank
    val AddrLine1    = col("adr_ln_1")          // used as the secondary order key
    val Phone        = col("`Telephone Number`")
    val AddrId       = col("adrs_id")           // DAC practice-address id (primary order key)
  }

  /**
   * CCN columns the doc references but the current bronze file does not carry.
   * If a future DAC variant lands these, listing them here makes the explosion
   * pick them up with no further code change. // TODO(cross-ref)
   */
  private val CandidateCcnColumns: Seq[String] =
    Seq("hosp_afl_1", "hosp_afl_2", "hosp_afl_3", "hosp_afl_4", "hosp_afl_5")

  /** Telehealth 'Y'/'N'/'M' (or null/blank) -> Boolean. 'Y' (any case) == true. */
  private def telehealthBool(c: Column): Column =
    when(c.isNull, lit(null).cast("boolean"))
      .when(upper(trim(c)) === "Y", lit(true))
      .otherwise(lit(false))

  /** A NUCC-or-CMS specialty CodeableConcept with `text` only (coding backfilled later). */
  private def specialtyText(c: Column): Column =
    FhirColumns.codeableConceptOf(
      // No NUCC mapping table yet (open question #2 in the doc) -> text-only CC.
      lit(null).cast(ArrayType(com.hilabs.lakehouse.common.fhir.FhirTypes.coding)),
      text = c
    )

  // ---------------------------------------------------------------------------
  // Stage 1: explode the DAC row into one record per (NPI, group, anchor) where
  // anchor is either a hospital CCN or the synthetic 'telehealth' anchor.
  // ---------------------------------------------------------------------------

  /**
   * Build the per-service "skeleton" frame: one row per HealthcareService to be
   * created, carrying the discriminating keys (`hcs_npi`, `hcs_group_pac_id`,
   * `hcs_ccn`, `hcs_is_telehealth`, `hcs_seq`) plus the raw DAC columns needed
   * downstream. Keeps the JSON-struct construction (stage 2) separate from the
   * row-explosion logic so each is independently testable.
   *
   * @param microBatch a DAC bronze micro-batch (the anchor stream delta)
   */
  def explodeServices(microBatch: DataFrame): DataFrame = {
    val present = microBatch.columns.toSet

    // Which CCN columns actually exist on this bronze snapshot? // TODO(cross-ref)
    val ccnCols: Seq[String] = CandidateCcnColumns.filter(present.contains)

    val base = microBatch
      .filter(Col.Npi.isNotNull && length(trim(Col.Npi)) > 0)
      .withColumn("hcs_npi", trim(Col.Npi))
      .withColumn("hcs_group_pac_id",
        when(Col.GroupPacId.isNull || length(trim(Col.GroupPacId)) === 0, lit(null).cast("string"))
          .otherwise(trim(Col.GroupPacId)))
      .withColumn("hcs_telehealth_bool", telehealthBool(Col.Telehealth))

    if (ccnCols.nonEmpty) {
      // ----- CCN columns present: one row per non-null CCN, plus telehealth-only
      //       fallback when telehealth==true and the row had no CCNs. // TODO(cross-ref)
      val ccnArray = arrayExceptNulls(ccnCols.map(c => trim(col(c))))
      val withCcnArr = base.withColumn("_ccn_arr", ccnArray)

      val ccnRows = withCcnArr
        .filter(size(col("_ccn_arr")) > 0)
        .withColumn("hcs_ccn", explode(col("_ccn_arr")))
        .withColumn("hcs_is_telehealth", lit(false))
        .drop("_ccn_arr")

      val telehealthOnlyRows = withCcnArr
        .filter(size(col("_ccn_arr")) === 0 && col("hcs_telehealth_bool") === true)
        .withColumn("hcs_ccn", lit(null).cast("string"))
        .withColumn("hcs_is_telehealth", lit(true))
        .drop("_ccn_arr")

      sequenceWithinProvider(ccnRows.unionByName(telehealthOnlyRows))
    } else {
      // ----- No CCN columns in this bronze variant: telehealth-only services.
      //       Every DAC row whose telehealth flag is true yields exactly one
      //       (NPI, group, 'telehealth') service. // TODO(cross-ref)
      val telehealthRows = base
        .filter(col("hcs_telehealth_bool") === true)
        .withColumn("hcs_ccn", lit(null).cast("string"))
        .withColumn("hcs_is_telehealth", lit(true))

      sequenceWithinProvider(telehealthRows)
    }
  }

  /** `array(...)` of the given columns with NULL / blank entries removed. */
  private def arrayExceptNulls(cols: Seq[Column]): Column = {
    val arr = array(cols.map(_.cast(StringType)): _*)
    filter(arr, x => x.isNotNull && length(trim(x)) > 0)
  }

  /**
   * Assign a stable `hcs_seq` within each (npi, group, ccn|telehealth) bucket so
   * the id is deterministic across re-runs. For the dominant case there is
   * exactly one row per bucket and seq == 0; the window only matters when the
   * same tuple appears on multiple practice-address rows.
   */
  private def sequenceWithinProvider(df: DataFrame): DataFrame = {
    import org.apache.spark.sql.expressions.Window
    val w = Window
      .partitionBy(col("hcs_npi"), col("hcs_group_pac_id"),
        coalesce(col("hcs_ccn"), lit("telehealth")))
      .orderBy(coalesce(Col.AddrId, lit("")), coalesce(Col.AddrLine1, lit("")))
    df.withColumn("hcs_seq", (row_number().over(w) - lit(1)))
  }

  // ---------------------------------------------------------------------------
  // Stage 2: project the exploded frame into the FHIR HealthcareService schema.
  // ---------------------------------------------------------------------------

  /**
   * The deterministic resource id:
   * `dac-hcs-<npi>-<groupPacId|'nogroup'>-<ccn|'telehealth'>-<seq3>`.
   */
  def resourceId: Column =
    concat_ws("-",
      lit("dac-hcs"),
      col("hcs_npi"),
      coalesce(col("hcs_group_pac_id"), lit("nogroup")),
      coalesce(col("hcs_ccn"), lit("telehealth")),
      lpad(col("hcs_seq").cast("string"), 3, "0")
    )

  /**
   * `providedBy`:
   *   - CCN row     -> Organization/dac-org-ccn-<CCN> (identifier system = ccn)
   *   - telehealth  -> Organization/dac-org-<GroupPacId> when a group exists,
   *                    else a NULL-reference org (no group). // TODO(cross-ref)
   */
  private def providedByRef: Column =
    when(col("hcs_ccn").isNotNull,
      FhirColumns.reference(
        resourceType = "Organization",
        id           = concat(lit("dac-org-ccn-"), col("hcs_ccn")),
        idSystem     = IdentifierSystems.Ccn,
        display      = lit(null).cast("string")  // hospital name TBD (stub org)
      )
    ).when(col("hcs_group_pac_id").isNotNull,
      FhirColumns.reference(
        resourceType = "Organization",
        id           = concat(lit("dac-org-"), col("hcs_group_pac_id")),
        idSystem     = IdentifierSystems.PacId,
        display      = Col.FacilityName
      )
    ).otherwise(
      // No CCN and no group: nothing authoritative to point at; leave a typed
      // NULL Reference struct so the column schema stays mergeable.
      lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.reference)
    )

  /**
   * `identifier[]` — an enrollment-scoped service identifier keyed by the group
   * PAC ID. Positional call on the all-Column `identifier(system, value, use)`
   * overload to avoid named-arg overload ambiguity.
   */
  private def identifierArray: Column =
    array(
      FhirColumns.identifier(
        IdentifierSystems.PacId,
        coalesce(col("hcs_group_pac_id"), lit(null).cast("string")),
        "secondary"
      )
    )

  /**
   * `type[]` — constant "Hospital-affiliated clinical service" on CCN rows
   * (service-category code 17 "General Practice", with the doc's `text`).
   * Telehealth-only rows carry no `type` coding (their nature is expressed via
   * `characteristic`).
   */
  private def typeArrayWithText: Column =
    when(col("hcs_ccn").isNotNull,
      array(
        FhirColumns.codeableConceptOf(
          array(
            // positional call on the all-Column `coding` overload (system, code, display)
            FhirColumns.coding(
              lit("http://terminology.hl7.org/CodeSystem/service-category"),
              lit("17"),
              lit("General Practice")
            )
          ),
          lit("Hospital-affiliated clinical service")
        )
      )
    ).otherwise(
      lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.codeableConceptArray)
    )

  /** `specialty[]` — primary + up to four secondary DAC specialties (text-only). */
  private def specialtyArray: Column = {
    val specs = Seq(Col.PriSpec, Col.SecSpec1, Col.SecSpec2, Col.SecSpec3, Col.SecSpec4)
    // Keep order; drop the ones with a null/blank specialty text.
    val structs = specs.map(specialtyText)
    filter(array(structs: _*), x => x.getField("text").isNotNull && length(trim(x.getField("text"))) > 0)
  }

  /**
   * `location[]` — Reference to the DAC-derived Location id. The exact Location
   * id depends on the silver.fhir_location DAC matcher (nppes reuse vs. new
   * `dac-loc-<groupPacId>-<seq>`). Until that matcher is finalized we point at
   * the group-scoped new-Location id, which is the create path the location
   * mapper falls back to. // TODO(cross-ref): swap to the matched nppes-pl id
   * when the location-match table lands.
   */
  private def locationArray: Column =
    when(col("hcs_group_pac_id").isNotNull,
      array(
        FhirColumns.reference(
          resourceType = "Location",
          id           = concat_ws("-",
                           lit("dac-loc"),
                           col("hcs_group_pac_id"),
                           lpad(col("hcs_seq").cast("string"), 3, "0")),
          idSystem     = lit(null).cast("string"),
          display      = lit(null).cast("string")
        )
      )
    ).otherwise(
      lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.referenceArray)
    )

  /** `telecom[]` — DAC practice phone as a single work ContactPoint, if present. */
  private def telecomArray: Column = {
    // positional call on the all-Column `contactPoint` overload
    // (system, value, use, rank) to avoid named-arg overload ambiguity.
    val phone = FhirColumns.contactPoint(lit("phone"), Col.Phone, "work", lit(1))
    filter(array(phone), x => x.getField("value").isNotNull && length(trim(x.getField("value"))) > 0)
  }

  /**
   * `characteristic[]` — a "Telehealth"/Virtual service-mode characteristic when
   * the telehealth flag is true (mirrored from PractitionerRole per the doc).
   */
  private def characteristicArray: Column =
    when(col("hcs_telehealth_bool") === true,
      array(
        FhirColumns.codeableConceptOf(
          array(
            FhirColumns.coding(
              lit("http://terminology.hl7.org/CodeSystem/service-mode"),
              lit("remote"),
              lit("Virtual")
            )
          ),
          text = lit("Telehealth")
        )
      )
    ).otherwise(
      lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.codeableConceptArray)
    )

  /** `extension[]` — telehealth-offered boolean (CMS minted url) when known. */
  private def extensionArray: Column = {
    val telehealthExt = FhirColumns.extension(
      url          = "http://cms.gov/extensions/telehealth-offered",
      valueBoolean = col("hcs_telehealth_bool")
    )
    // Only emit the extension when the flag is non-null.
    filter(array(telehealthExt), x => x.getField("valueBoolean").isNotNull)
  }

  /** `meta` — first-version meta carrying the us-core-healthcareservice profile. */
  private def metaStruct(srcEventTs: Column): Column =
    FhirColumns.initialMeta(
      lastUpdated = srcEventTs,
      source      = lit(s"bronze.$BronzeTable"),
      profileUrl  = UsCoreProfiles.HealthcareService
    )

  /**
   * Project the exploded service frame into the full HealthcareService payload
   * (schema == [[Schema.sparkSchema]] minus the silver-envelope columns, which
   * [[Transform]] appends via `EnvelopeColumns.addSilverEnvelope`). All FHIR
   * fields the DAC source cannot populate are emitted as typed NULLs of the
   * exact datatype so the result MERGEs without a cast.
   *
   * @param exploded         output of [[explodeServices]]
   * @param srcEventTsCol     bronze `_src_event_ts` (envelope) column name
   * @param srcDatasetVerCol  bronze `_src_dataset_ver` (envelope) column name
   */
  def toResourceDF(
    exploded:        DataFrame,
    srcEventTsCol:   String = EnvelopeColumns.Bronze.SrcEventTs,
    srcDatasetVerCol:String = EnvelopeColumns.Bronze.SrcDatasetVer
  ): DataFrame = {
    val srcEventTs =
      if (exploded.columns.contains(srcEventTsCol)) col(srcEventTsCol).cast("timestamp")
      else current_timestamp()
    val srcDatasetVer =
      if (exploded.columns.contains(srcDatasetVerCol)) col(srcDatasetVerCol).cast("string")
      else lit(null).cast("string")

    exploded.select(
      resourceId.as("id"),
      metaStruct(srcEventTs).as("meta"),
      identifierArray.as("identifier"),
      lit(true).as("active"),
      providedByRef.as("providedBy"),
      lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.codeableConceptArray).as("category"),
      typeArrayWithText.as("type"),
      specialtyArray.as("specialty"),
      locationArray.as("location"),
      // name: facility name when known, else a synthetic telehealth label.
      when(col("hcs_ccn").isNotNull, Col.FacilityName)
        .when(col("hcs_is_telehealth") === true,
          concat(lit("Telehealth services - NPI "), col("hcs_npi")))
        .otherwise(Col.FacilityName).as("name"),
      lit(null).cast("string").as("comment"),
      lit(null).cast("string").as("extraDetails"),
      telecomArray.as("telecom"),
      lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.referenceArray).as("coverageArea"),
      lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.codeableConceptArray).as("serviceProvisionCode"),
      lit(null).cast(Schema.sparkSchema("eligibility").dataType).as("eligibility"),
      lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.codeableConceptArray).as("program"),
      characteristicArray.as("characteristic"),
      lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.codeableConceptArray).as("communication"),
      lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.codeableConceptArray).as("referralMethod"),
      lit(null).cast("boolean").as("appointmentRequired"),
      lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.referenceArray).as("endpoint"),
      extensionArray.as("extension"),
      // source provenance (envelope is added later by addSilverEnvelope)
      srcEventTs.as(EnvelopeColumns.Bronze.SrcEventTs),
      srcDatasetVer.as("_src_dataset_ver")
    )
  }

  /**
   * Columns that form the natural-key hash for idempotent re-runs:
   * `sha256(NPI || '|' || GROUP_PAC_ID || '|' || CCN-or-telehealth || '|' || dataset_ver)`.
   * Practitioner-role enrichment hashes differently; the HealthcareService key
   * is its own (NPI, group, anchor) identity. Used by
   * `EnvelopeColumns.addSilverEnvelope`.
   */
  val naturalKeyColumns: Seq[String] = Seq("id")
}

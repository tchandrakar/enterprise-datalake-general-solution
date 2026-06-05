package com.hilabs.lakehouse.silver.practitionerrole

import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{ArrayType, IntegerType, StringType, TimestampType}

import com.hilabs.lakehouse.common.EnvelopeColumns
import com.hilabs.lakehouse.common.fhir.{FhirColumns, FhirTypes}
import com.hilabs.lakehouse.common.fhir.FhirColumns.{IdentifierSystems => Sys, UsCoreProfiles => Prof}

/**
 * Bronze (`bronze.nppes_npi_monthly`) -> FHIR R4 PractitionerRole column map.
 *
 * This is THE JOIN resource. Per docs/03-fhir-silver-1-nppes-to-fhir.md
 * §"silver.fhir_practitioner_role":
 *
 *   "One row per (Practitioner NPI, Organization NPI, Location id,
 *    taxonomy_code). For Type 1 NPPES rows with no Organization affiliation,
 *    generate a self-PractitionerRole with organization=NULL,
 *    location=[Reference(Location/nppes-pl-<NPI>-0)]."
 *
 * The NPPES monthly file carries up to 15 taxonomy slots per NPI. We therefore
 * **explode** each NPI row into one PractitionerRole per *populated* taxonomy
 * slot (`Healthcare Provider Taxonomy Code_<n>`), preserving the slot index as
 * the `seq` segment of the synthetic id. Each exploded row keeps the slot's
 * license number / state / primary-taxonomy switch / taxonomy-group so the
 * code / specialty / period / extension projections are slot-local.
 *
 * Cross-resource references (`practitioner`, `organization`, `location`,
 * `healthcareService`, `endpoint`) are *logical* references built from the NPI
 * itself — the keystone pattern from docs/02-design-4-streaming-orchestration.md.
 * We do NOT join the Location / Organization / HealthcareService Silver tables
 * inside this micro-batch (those are materialized by their own services, in the
 * order fixed by docs/03-fhir-silver-INDEX.md); the FHIR `Reference.reference`
 * string is sufficient and any unresolved target is a downstream concern.
 *
 * Identity & role semantics:
 *   - Entity Type Code = 1 (Individual): `practitioner = Reference(Practitioner/<NPI>)`.
 *     NPPES does not expose an employing Organization for individuals, so the
 *     role is a **self-role**: `organization = NULL` and `location =
 *     [Reference(Location/nppes-pl-<NPI>-0)]`.
 *   - Entity Type Code = 2 (Organization): an NPPES Type-2 row is itself an
 *     organization and has no rendering practitioner, so it does NOT seed a
 *     PractitionerRole here (PractitionerRole rows that *link* a practitioner to
 *     a Type-2 org are produced by the DAC enrichment service, which knows the
 *     (practitioner, group) edges). We filter Type-2 rows out.
 */
object Mapping {

  /** Source bronze table (unqualified). */
  val BronzeSource: String = "nppes_npi_monthly"

  /** Number of NPPES taxonomy slots in the current CMS publication. */
  val TaxonomySlots: Int = 15

  // NPPES dates are MMDDYYYY strings.
  private val NppesDateFmt = "MMddyyyy"

  // The primary practice Location id NPPES seeds for every NPI (seq=0).
  private val LocationIdPrefix = "nppes-pl-"

  // ---------------------------------------------------------------------------
  // Typed-NULL helpers — a bare lit(null) is NullType and corrupts a struct's
  // schema; these name the exact FhirTypes shapes so casts stay Iceberg-mergeable.
  // Declared first so they are initialised before the projections that use them.
  // ---------------------------------------------------------------------------
  private val CcType        = FhirTypes.codeableConcept
  private val ExtType       = FhirTypes.extension
  private val NarrativeType = FhirTypes.narrative
  private val ReferenceType = FhirTypes.reference
  private val ReferenceArr  = FhirTypes.referenceArray
  private val CcArr         = FhirTypes.codeableConceptArray
  private val AvailableArr  = ArrayType(FhirTypes.availableTime, containsNull = true)
  private val NotAvailArr   = ArrayType(FhirTypes.notAvailable, containsNull = true)

  // PractitionerRole extension URLs (datalake-local; mirror the doc's "[.../...]").
  private object Ext {
    val PrimaryRole       = "http://hilabs.com/fhir/StructureDefinition/practitionerrole-primary-role"
    val License           = "http://hilabs.com/fhir/StructureDefinition/practitionerrole-license"
    val LicenseState      = "http://hilabs.com/fhir/StructureDefinition/practitionerrole-license-state"
    val TaxonomySwitchRaw = "http://hilabs.com/fhir/StructureDefinition/primary-taxonomy-switch"
  }

  // ---------------------------------------------------------------------------
  // Per-slot bronze column names (snake_case, as sanitised by the bronze
  // SchemaLoader from the CMS file header). Slots are 1-based in NPPES.
  // ---------------------------------------------------------------------------
  private def taxonomyCodeCol(n: Int)  = s"healthcare_provider_taxonomy_code_$n"
  private def licenseNumberCol(n: Int) = s"provider_license_number_$n"
  private def licenseStateCol(n: Int)  = s"provider_license_number_state_code_$n"
  private def primarySwitchCol(n: Int) = s"healthcare_provider_primary_taxonomy_switch_$n"
  private def taxonomyGroupCol(n: Int) = s"healthcare_provider_taxonomy_group_$n"

  // Root NPPES columns shared by every slot.
  private val NpiCol           = "npi"
  private val EntityTypeCol    = "entity_type_code"
  private val EnumerationCol   = "provider_enumeration_date"
  private val DeactivationCol  = "npi_deactivation_date"
  private val ReactivationCol  = "npi_reactivation_date"
  private val CertificationCol = "certification_date"
  private val PracTelephoneCol = "provider_business_practice_location_address_telephone_number"
  private val PracFaxCol       = "provider_business_practice_location_address_fax_number"

  // ---------------------------------------------------------------------------
  // Small column helpers
  // ---------------------------------------------------------------------------

  /** Trimmed, blank-as-null scalar string column. */
  private def s(colName: String): Column = {
    val c = trim(col(colName))
    when(c === lit(""), lit(null).cast(StringType)).otherwise(c)
  }

  /** Parse an NPPES `MMDDYYYY` string column into a `DATE` (null-safe). */
  private def nppesDate(colName: String): Column = to_date(trim(col(colName)), NppesDateFmt)

  /** Parse an NPPES `MMDDYYYY` string column into a `TIMESTAMP` (null-safe). */
  private def nppesTs(colName: String): Column = to_timestamp(trim(col(colName)), NppesDateFmt)

  // ---------------------------------------------------------------------------
  // Step 1 — explode each NPI into one row per populated taxonomy slot
  // ---------------------------------------------------------------------------

  /**
   * Fan out one Bronze NPI row into one row per populated taxonomy slot,
   * attaching slot-local columns under stable names (`_tax_seq`, `_tax_code`,
   * `_lic_num`, `_lic_state`, `_prim_switch`, `_tax_group`). Type-2 rows are
   * dropped (see object doc). A row with *no* populated taxonomy slot still
   * yields one role with `_tax_seq = 0` and a NULL taxonomy, so solo
   * practitioners without a coded taxonomy are not silently lost — the
   * validator (PractitionerRole.code required) routes truly code-less rows to
   * the DLQ.
   */
  private[practitionerrole] def explodeTaxonomySlots(spark: SparkSession, bronze: DataFrame): DataFrame = {
    val slotStructs: Seq[Column] = (1 to TaxonomySlots).map { n =>
      struct(
        lit(n).as("seq"),
        s(taxonomyCodeCol(n)).as("tax_code"),
        s(licenseNumberCol(n)).as("lic_num"),
        s(licenseStateCol(n)).as("lic_state"),
        s(primarySwitchCol(n)).as("prim_switch"),
        s(taxonomyGroupCol(n)).as("tax_group")
      )
    }

    val individualsOnly = bronze.filter(trim(col(EntityTypeCol)) === lit("1"))
    val withSlots       = individualsOnly.withColumn("_slots", array(slotStructs: _*))

    val populated = filter(col("_slots"), x => x.getField("tax_code").isNotNull)
    val fallback  = array(struct(
      lit(0).as("seq"),
      lit(null).cast(StringType).as("tax_code"),
      lit(null).cast(StringType).as("lic_num"),
      lit(null).cast(StringType).as("lic_state"),
      lit(null).cast(StringType).as("prim_switch"),
      lit(null).cast(StringType).as("tax_group")
    ))

    withSlots
      .withColumn("_eff_slots", when(size(populated) > 0, populated).otherwise(fallback))
      .withColumn("_slot", explode(col("_eff_slots")))
      .withColumn("_tax_seq",     col("_slot.seq"))
      .withColumn("_tax_code",    col("_slot.tax_code"))
      .withColumn("_lic_num",     col("_slot.lic_num"))
      .withColumn("_lic_state",   col("_slot.lic_state"))
      .withColumn("_prim_switch", col("_slot.prim_switch"))
      .withColumn("_tax_group",   col("_slot.tax_group"))
      .drop("_slots", "_eff_slots", "_slot")
  }

  // ---------------------------------------------------------------------------
  // Step 2 — project an exploded row into the FHIR PractitionerRole schema
  // ---------------------------------------------------------------------------

  /**
   * Project the exploded (one-row-per-slot) DataFrame into the
   * `silver.fhir_practitioner_role` payload schema (still carrying the two
   * bronze lineage timestamps + an `_is_deleted_flag` for the envelope step).
   * Field names / order / types match the payload prefix of
   * [[Schema.sparkSchema]].
   */
  private[practitionerrole] def projectFhir(exploded: DataFrame): DataFrame = {
    import FhirColumns._

    val npi        = s(NpiCol)
    val taxSeq     = col("_tax_seq")
    val taxCode    = col("_tax_code")
    val taxGroup   = col("_tax_group")
    val licNum     = col("_lic_num")
    val licState   = col("_lic_state")
    val primSwitch = upper(coalesce(col("_prim_switch"), lit("")))

    // Bronze lineage (present on the streamed rows).
    val srcEventTs =
      if (exploded.columns.contains(EnvelopeColumns.Bronze.SrcEventTs))
        col(EnvelopeColumns.Bronze.SrcEventTs)
      else current_timestamp()
    val srcDatasetVer =
      if (exploded.columns.contains(EnvelopeColumns.Bronze.SrcDatasetVer))
        col(EnvelopeColumns.Bronze.SrcDatasetVer)
      else lit(null).cast(StringType)

    // --- deactivation / reactivation -> active + tombstone -------------------
    val deactDate = nppesDate(DeactivationCol)
    val reactDate = nppesDate(ReactivationCol)
    val isDeleted = deactDate.isNotNull && !(reactDate.isNotNull && reactDate > deactDate)
    val active    = when(isDeleted, lit(false)).otherwise(lit(true))

    // --- synthetic id: <practNPI>-<orgNPI|self>-<locId>-<seq> -----------------
    // Self-role for Type-1: org segment = "self"; loc segment = nppes-pl-<NPI>-0.
    val locId = concat(lit(LocationIdPrefix), npi, lit("-0"))
    val id    = concat_ws("-", npi, lit("self"), locId, taxSeq.cast(StringType))

    // --- references ----------------------------------------------------------
    val practitionerRef = reference("Practitioner", npi, idSystem = Sys.UsNpi)
    // Self-role => organization is a typed-NULL Reference struct.
    val organizationRef = lit(null).cast(ReferenceType)
    // Primary practice Location reference (exact id `Location/nppes-pl-<NPI>-0`).
    val primaryLocationRef = struct(
      concat(lit("Location/"), locId).as("reference"),
      lit("Location").as("type"),
      struct(Sys.UsNpi.as("system"), npi.as("value")).as("identifier"),
      lit(null).cast(StringType).as("display")
    )
    val locationArr = array(primaryLocationRef)

    // --- code[] = the slot's NUCC taxonomy -----------------------------------
    val codeArr = when(taxCode.isNotNull,
      array(codeableConcept(Sys.NuccTaxonomy, taxCode, display = null))
    ).otherwise(array().cast(CcArr))

    // --- specialty[] = NUCC taxonomy (mirror of code) + NUCC taxonomy group ---
    val specialtyPrimary = when(taxCode.isNotNull,
      codeableConcept(Sys.NuccTaxonomy, taxCode, display = null)).otherwise(lit(null).cast(CcType))
    val specialtyGroup = when(taxGroup.isNotNull,
      codeableConcept(Sys.NuccTaxonomyGroup, taxGroup, display = null)).otherwise(lit(null).cast(CcType))
    // Keep the CodeableConcepts whose `coding` array is non-null (drop NULLs).
    val specialtyArr = collectNonNullStructs("coding", specialtyPrimary, specialtyGroup)

    // --- period: Certification Date (when primary switch=Y) else Enumeration --
    val certTs      = nppesTs(CertificationCol)
    val enumTs      = nppesTs(EnumerationCol)
    val periodStart = when(primSwitch === lit("Y"), coalesce(certTs, enumTs)).otherwise(enumTs)
    val periodEnd   = when(isDeleted, nppesTs(DeactivationCol)).otherwise(lit(null).cast(TimestampType))
    val periodCol   = periodDateTime(periodStart, periodEnd)

    // --- telecom: practice-location phone + fax ------------------------------
    // Use the Column-system overload so `rank` can be a Column (1 for phone, a
    // typed NULL for fax). collectNonNullStructs drops the struct whose `value`
    // is NULL, so a missing phone/fax simply doesn't emit a ContactPoint.
    val telecomArr = collectNonNullStructs("value",
      contactPoint(lit("phone"), s(PracTelephoneCol), use = "work", rank = lit(1)),
      contactPoint(lit("fax"),   s(PracFaxCol),       use = "work", rank = lit(null).cast(IntegerType))
    )

    // --- endpoint[] / healthcareService[] : not derivable from NPPES here -----
    // TODO(cross-ref): once silver.fhir_endpoint exposes a per-NPI endpoint-id
    // index, populate endpoint[] = Reference(Endpoint/nppes-ep-<NPI>-<seq>).
    val endpointArr = array().cast(ReferenceArr)
    // TODO(cross-ref): DAC enrichment populates healthcareService[] from
    // Hospital affiliation CCN 1..5 (docs 2 §Enrichment); NPPES has no HCS edge.
    val healthcareServiceArr = array().cast(ReferenceArr)

    // --- identifier[]: carry the practitioner NPI as a secondary id ----------
    val identifierArr = array(identifier(Sys.UsNpi, npi, use = "secondary"))

    // --- extension[]: primary-role flag + license number/state + raw switch ---
    val extPrimaryRole =
      when(primSwitch === lit("Y"), extension(Ext.PrimaryRole, valueBoolean = lit(true)))
        .otherwise(lit(null).cast(ExtType))
    // valueIdentifier stores the license number (NPPES gives no license system).
    val extLicense =
      when(licNum.isNotNull, extension(Ext.License, valueIdentifier = referenceIdentifier(Sys.UsNpi, licNum)))
        .otherwise(lit(null).cast(ExtType))
    val extLicenseState =
      when(licState.isNotNull, extension(Ext.LicenseState, valueString = licState))
        .otherwise(lit(null).cast(ExtType))
    val extSwitchRaw =
      when(col("_prim_switch").isNotNull, extension(Ext.TaxonomySwitchRaw, valueString = col("_prim_switch")))
        .otherwise(lit(null).cast(ExtType))
    val extensionArr = filter(
      array(extPrimaryRole, extLicense, extLicenseState, extSwitchRaw),
      x => x.isNotNull
    )

    // --- meta (INSERT-side initial meta; MERGE bumps versionId on update) -----
    val metaCol = initialMeta(srcEventTs, lit(BronzeSource), Prof.PractitionerRole)

    exploded.select(
      id.as("id"),
      metaCol.as("meta"),
      lit(null).cast(StringType).as("implicitRules"),
      lit(null).cast(StringType).as("language"),
      lit(null).cast(NarrativeType).as("text"),
      identifierArr.as("identifier"),
      active.as("active"),
      periodCol.as("period"),
      practitionerRef.as("practitioner"),
      organizationRef.as("organization"),
      codeArr.as("code"),
      specialtyArr.as("specialty"),
      locationArr.as("location"),
      healthcareServiceArr.as("healthcareService"),
      telecomArr.as("telecom"),
      lit(null).cast(AvailableArr).as("availableTime"),
      lit(null).cast(NotAvailArr).as("notAvailable"),
      lit(null).cast(StringType).as("availabilityExceptions"),
      endpointArr.as("endpoint"),
      extensionArr.as("extension"),
      // carry bronze lineage through for the envelope + MERGE out-of-order guard
      srcEventTs.as(EnvelopeColumns.Bronze.SrcEventTs),
      srcDatasetVer.as(EnvelopeColumns.Bronze.SrcDatasetVer),
      isDeleted.as("_is_deleted_flag")
    )
  }

  // ---------------------------------------------------------------------------
  // Public entry — Bronze micro-batch -> fully-formed FHIR DataFrame
  // ---------------------------------------------------------------------------

  /**
   * Full Bronze -> FHIR projection: explode taxonomy slots, project to the FHIR
   * schema, then stamp the silver envelope. `_hash_natural_key` is computed by
   * `EnvelopeColumns.addSilverEnvelope` over the doc's natural-key tuple
   * `(practNPI, orgNPI|self, locId, taxonomyCode)`; the helper key columns are
   * materialised, hashed, then dropped so the output matches the target schema.
   */
  def buildResourceDF(spark: SparkSession, bronzeMicroBatch: DataFrame): DataFrame = {
    val exploded  = explodeTaxonomySlots(spark, bronzeMicroBatch)
    val projected = projectFhir(exploded)

    // Natural-key tuple per the doc:
    //   sha256(practNPI || ':' || coalesce(orgNPI,'self') || ':' || locId || ':' || taxonomyCode)
    val withKeyParts = projected
      .withColumn("_nk_pract", col("practitioner.identifier.value"))
      .withColumn("_nk_org",   lit("self"))
      .withColumn("_nk_loc",   element_at(col("location.reference"), 1))
      .withColumn("_nk_tax",   coalesce(element_at(col("code"), 1).getField("coding").getItem(0).getField("code"), lit("")))

    val withEnvelope = EnvelopeColumns.addSilverEnvelope(
      withKeyParts,
      srcBronzeTable = BronzeSource,
      naturalKeyCols = Seq("_nk_pract", "_nk_org", "_nk_loc", "_nk_tax"),
      isDeleted      = col("_is_deleted_flag")
    )

    // Project to exactly the target columns.
    withEnvelope.select(Schema.columnNames.map(col): _*)
  }
}

package com.hilabs.lakehouse.silver

import scala.util.Try

import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{ArrayType, StringType}
import org.apache.spark.sql.{Column, DataFrame, SparkSession}

import com.hilabs.lakehouse.common.EnvelopeColumns
import com.hilabs.lakehouse.common.fhir.FhirColumns
import com.hilabs.lakehouse.common.fhir.FhirColumns.{IdentifierSystems => Sys}

/**
 * Bronze → FHIR `Practitioner` column expressions.
 *
 * Authoritative spec: docs/03-fhir-silver-1-nppes-to-fhir.md
 * §"silver.fhir_practitioner" (NPPES → FHIR mapping table) and
 * docs/03-fhir-silver-2-dac-to-fhir.md §"Enrichment to silver.fhir_practitioner"
 * (PAC ID, Enrollment ID, medical-school qualification, credential).
 *
 * Bronze inputs (real bronze table names — see `DatasetId` / `SchemaRegistry`):
 *   - `bronze.nppes_npi_monthly`        — anchor; Entity Type 1 rows only.
 *   - `bronze.nppes_othername`          — alt names appended to `name[]` (rare on
 *                                          Type-1 individuals).
 *   - `bronze.dac_national_downloadable`— Medicare PECOS enrichment (MERGE-by-NPI).
 *
 * Bronze column names are the snake_case sanitisation the bronze ingestor applies
 * to the CMS file headers (see bronze `SchemaLoader.sanitiseColumnName`), e.g.
 * `"Healthcare Provider Taxonomy Code_1"` -> `healthcare_provider_taxonomy_code_1`.
 *
 * The output DataFrame's columns + nested struct shapes match [[Schema.sparkSchema]]
 * so it MERGEs straight into the Iceberg table. The six envelope columns are added
 * here: four via `EnvelopeColumns.addSilverEnvelope` (`_silver_ingest_ts`,
 * `_src_bronze_table`, `_hash_natural_key`, `_is_deleted`) and two carried through
 * from the Bronze envelope (`_src_event_ts`, `_src_dataset_ver`).
 */
object Mapping {

  // Real bronze table names (unqualified). The anchor is nppes_npi_monthly.
  val BronzeNppesNpi:      String = "nppes_npi_monthly"
  val BronzeNppesOthername: String = "nppes_othername"
  val BronzeDacNational:   String = "dac_national_downloadable"

  // Extension URL namespace minted for this datalake (documented in the doc).
  private val ExtBase = "http://hilabs.com/fhir/StructureDefinition/nppes-"

  // Number of repeating slots in the NPPES file.
  private val TaxonomySlots   = 1 to 15
  private val OtherIdSlots    = 1 to 50

  // ---------------------------------------------------------------------------
  // Public entry point
  // ---------------------------------------------------------------------------

  /**
   * Project an NPPES anchor micro-batch (already filtered to whatever the stream
   * delivered) into the FHIR Practitioner shape, enrich it with DAC + othername,
   * add the silver envelope, and return a DataFrame whose schema matches
   * [[Schema.sparkSchema]].
   *
   * @param spark      session (used for the bounded snapshot reads of the
   *                   non-anchor bronze tables)
   * @param micro      the NPPES anchor micro-batch (bronze.nppes_npi_monthly rows
   *                   carrying the Bronze envelope columns)
   * @param catalog    catalog name (e.g. "lakehouse") for qualifying the
   *                   non-anchor bronze reads
   */
  def buildPractitioner(spark: SparkSession, micro: DataFrame, catalog: String): DataFrame = {
    // Entity Type 1 (Individual) only; drop the legacy NULL-NPI / NULL-type edge.
    val base = micro
      .filter(trim(col("entity_type_code")) === lit("1"))
      .filter(col("npi").isNotNull && length(trim(col("npi"))) > 0)

    // Deactivation drives active=false and the soft-delete tombstone.
    val isDeactivated: Column = present("npi_deactivation_date")
    // Reactivation after a deactivation flips active back on.
    val isReactivated: Column = present("npi_reactivation_date")
    val activeFlag: Column =
      when(isReactivated, lit(true))
        .when(isDeactivated, lit(false))
        .otherwise(lit(true))

    // meta.lastUpdated = max(Enumeration Date, Last Update Date) parsed as ts.
    val lastUpdated: Column = greatest(
      toTs("provider_enumeration_date"),
      toTs("last_update_date")
    )

    // ---- core resource columns (NPPES only) ----
    val withCore = base
      .withColumn("id", col("npi"))
      .withColumn("meta", FhirColumns.initialMeta(lastUpdated, lit(BronzeNppesNpi), Schema.UsCoreProfile))
      .withColumn("implicitRules", lit(null).cast(StringType))
      .withColumn("language", lit(null).cast(StringType))
      .withColumn("text", FhirColumns.narrative(lit(null).cast(StringType), lit(null).cast(StringType)))
      .withColumn("identifier", nppesIdentifiers())
      .withColumn("active", activeFlag)
      .withColumn("name", nppesNames())
      .withColumn("telecom", nppesTelecom())
      .withColumn("address", nppesAddress())
      .withColumn("gender", genderExpr())
      .withColumn("birthDate", lit(null).cast("date")) // not in NPPES; US Core completeness
      .withColumn("photo", lit(null).cast(ArrayType(com.hilabs.lakehouse.common.fhir.FhirTypes.attachment)))
      .withColumn("qualification", nppesQualifications())
      .withColumn("communication", lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.codeableConceptArray))
      .withColumn("extension", nppesExtensions())

    // ---- othername enrichment (alt names appended to name[]) ----
    val withOther = enrichWithOthername(spark, withCore, catalog)

    // ---- DAC enrichment (identifiers + qualification + credential suffix) ----
    val enriched = enrichWithDac(spark, withOther, catalog)

    // ---- silver envelope ----
    // addSilverEnvelope sets _silver_ingest_ts, _src_bronze_table,
    // _hash_natural_key (= sha2-256 of NPI) and _is_deleted.
    val withEnvelope = EnvelopeColumns.addSilverEnvelope(
      df             = enriched,
      srcBronzeTable = BronzeNppesNpi,
      naturalKeyCols = Seq("id"),
      isDeleted      = isDeactivated && !isReactivated
    )

    // _src_event_ts and _src_dataset_ver are carried through from the Bronze
    // envelope (addSilverEnvelope does not set them, but the target DDL + the
    // SilverTransform MERGE out-of-order guard need them).
    val withLineage = withEnvelope
      .withColumn(EnvelopeColumns.Bronze.SrcEventTs,
        col(EnvelopeColumns.Bronze.SrcEventTs).cast("timestamp"))
      .withColumn(EnvelopeColumns.Bronze.SrcDatasetVer,
        col(EnvelopeColumns.Bronze.SrcDatasetVer).cast("string"))

    // Project exactly the target columns, in target order.
    withLineage.select(Schema.sparkSchema.fieldNames.map(col): _*)
  }

  // ---------------------------------------------------------------------------
  // identifier[]  (NPI, EIN, 50 other-provider-identifiers)
  // ---------------------------------------------------------------------------

  private def nppesIdentifiers(): Column = {
    val npiId = FhirColumns.identifier(
      system = Sys.UsNpi, value = col("npi"), use = "official"
    )
    val einId = FhirColumns.identifier(
      system = Sys.EinOid, value = blankToNull("employer_identification_number_ein"),
      use = "official", typeCode = Some("EN")
    )
    val otherIds: Seq[Column] = OtherIdSlots.map(otherProviderIdentifier)
    // Drop EIN / other-id structs whose `value` is null so we never emit empty
    // Identifier elements; the NPI is always present on a Type-1 row.
    val collected = FhirColumns.collectNonNullStructs("value", (npiId +: einId +: otherIds): _*)
    collected
  }

  /** One `Other Provider Identifier_<n>` -> Identifier, with system by type code. */
  private def otherProviderIdentifier(n: Int): Column = {
    val value  = blankToNull(s"other_provider_identifier_$n")
    val typ    = blankToNull(s"other_provider_identifier_type_code_$n")
    val issuer = blankToNull(s"other_provider_identifier_issuer_$n")
    val state  = blankToNull(s"other_provider_identifier_state_$n")

    // Type Code -> Identifier.system (per the doc's mapping table + open Q#7):
    //   02/05 -> medicaid-id ; 06 -> medicare-id ; 04 -> oid 2.16.840.1.113883.3.249 ;
    //   01 ("Other") -> placeholder us-npes-other, issuer string -> assigner.display.
    val systemCol: Column =
      when(typ === "02" || typ === "05", lit("http://cms.gov/identifiers/medicaid-id"))
        .when(typ === "06", lit("http://cms.gov/identifiers/medicare-id"))
        .when(typ === "04", lit("urn:oid:2.16.840.1.113883.3.249"))
        .when(typ === "01", lit("http://hl7.org/fhir/sid/us-npes-other"))
        .otherwise(lit("http://hl7.org/fhir/sid/us-npes-other"))

    // type.coding[0] carries the raw NPPES type code (system = the NPPES
    // other-provider-identifier code system) so the original code is preserved.
    val typeCC: Column = FhirColumns.codeableConcept(
      system  = lit("http://hl7.org/fhir/sid/us-npes-other-type"),
      code    = typ,
      display = lit(null).cast(StringType)
    )

    // Build the full Identifier, then re-stamp type + system + identifier-state
    // extension stash on assigner.display. We construct it directly so the
    // type.coding raw code is retained.
    struct(
      lit(null).cast(StringType).as("use"),
      typeCC.as("type"),
      systemCol.as("system"),
      value.as("value"),
      FhirColumns.period(lit(null).cast("date")).as("period"),
      FhirColumns.assignerReference(display = issuer).as("assigner")
    )
  }

  // ---------------------------------------------------------------------------
  // name[]  (official legal name + one other-name)
  // ---------------------------------------------------------------------------

  private def nppesNames(): Column = {
    // name[0] — official legal name. Credential trails as a second suffix entry.
    val officialName = FhirColumns.humanName(
      family = blankToNull("provider_last_name_legal_name"),
      given  = FhirColumns.arrayOfNonNull(
        blankToNull("provider_first_name"),
        blankToNull("provider_middle_name")
      ),
      use    = "official",
      prefix = FhirColumns.arrayOfNonNull(blankToNull("provider_name_prefix_text")),
      suffix = FhirColumns.arrayOfNonNull(
        blankToNull("provider_name_suffix_text"),
        blankToNull("provider_credential_text")
      )
    )

    // name[1] — "other name" block. use mapped from Other Last Name Type Code
    // (open-question #2): 1->old, 2->usual, 3->maiden, 4->anonymous, 5->anonymous.
    val otherUse: Column =
      when(col("provider_other_last_name_type_code") === "1", lit("old"))
        .when(col("provider_other_last_name_type_code") === "2", lit("usual"))
        .when(col("provider_other_last_name_type_code") === "3", lit("maiden"))
        .when(col("provider_other_last_name_type_code") === "4", lit("anonymous"))
        .when(col("provider_other_last_name_type_code") === "5", lit("anonymous"))
        .otherwise(lit(null).cast(StringType))

    val otherName = struct(
      otherUse.as("use"),
      lit(null).cast(StringType).as("text"),
      blankToNull("provider_other_last_name").as("family"),
      FhirColumns.arrayOfNonNull(
        blankToNull("provider_other_first_name"),
        blankToNull("provider_other_middle_name")
      ).as("given"),
      FhirColumns.arrayOfNonNull(blankToNull("provider_other_name_prefix_text")).as("prefix"),
      FhirColumns.arrayOfNonNull(
        blankToNull("provider_other_name_suffix_text"),
        blankToNull("provider_other_credential_text")
      ).as("suffix"),
      FhirColumns.period(lit(null).cast("date")).as("period")
    )

    // Keep name[0] (official) always; append name[1] only when an other name is
    // actually present (other-family OR other-given). Filtering name[1] alone —
    // not name[0] — guarantees a Type-1 row keeps its legal name even if a
    // surname field is blank but given names exist.
    val hasOtherName =
      blankToNull("provider_other_last_name").isNotNull ||
        blankToNull("provider_other_first_name").isNotNull
    when(hasOtherName, array(officialName, otherName))
      .otherwise(array(officialName))
  }

  // ---------------------------------------------------------------------------
  // telecom[]  (business mailing phone + fax)
  // ---------------------------------------------------------------------------

  private def nppesTelecom(): Column = {
    val phone = FhirColumns.contactPoint(
      "phone", blankToNull("provider_business_mailing_address_telephone_number"), "work", 1)
    val fax = FhirColumns.contactPoint(
      "fax", blankToNull("provider_business_mailing_address_fax_number"), "work", 2)
    FhirColumns.collectNonNullStructs("value", phone, fax)
  }

  // ---------------------------------------------------------------------------
  // address[]  (business mailing address)
  // ---------------------------------------------------------------------------

  private def nppesAddress(): Column = {
    val addr = FhirColumns.address(
      line       = FhirColumns.arrayOfNonNull(
        blankToNull("provider_first_line_business_mailing_address"),
        blankToNull("provider_second_line_business_mailing_address")
      ),
      city       = blankToNull("provider_business_mailing_address_city_name"),
      state      = blankToNull("provider_business_mailing_address_state_name"),
      postalCode = blankToNull("provider_business_mailing_address_postal_code"),
      country    = blankToNull("provider_business_mailing_address_country_code_if_outside_u_s"),
      use        = "work",
      addrType   = "postal"
    )
    array(addr)
  }

  // ---------------------------------------------------------------------------
  // gender
  // ---------------------------------------------------------------------------

  private def genderExpr(): Column =
    when(upper(trim(col("provider_sex_code"))) === "M", lit("male"))
      .when(upper(trim(col("provider_sex_code"))) === "F", lit("female"))
      .otherwise(lit("unknown"))

  // ---------------------------------------------------------------------------
  // qualification[]  (15 taxonomy slots + 15 taxonomy-group slots)
  // ---------------------------------------------------------------------------

  private def nppesQualifications(): Column = {
    val taxQuals: Seq[Column]   = TaxonomySlots.map(taxonomyQualification)
    val groupQuals: Seq[Column] = TaxonomySlots.map(taxonomyGroupQualification)
    // Keep only slots whose code.coding[0].code is present.
    filter(
      array((taxQuals ++ groupQuals): _*),
      q => q.getField("code").getField("coding").getItem(0).getField("code").isNotNull
    )
  }

  /** Taxonomy slot n -> qualification with code (NUCC) + license identifier. */
  private def taxonomyQualification(n: Int): Column = {
    val taxCode  = blankToNull(s"healthcare_provider_taxonomy_code_$n")
    val license  = blankToNull(s"provider_license_number_$n")
    val licState = blankToNull(s"provider_license_number_state_code_$n")
    val primSw   = blankToNull(s"healthcare_provider_primary_taxonomy_switch_$n")

    val code = FhirColumns.codeableConcept(Sys.NuccTaxonomy, taxCode, lit(null).cast(StringType))

    // qualification.identifier[0] = the state license, with the state stashed on
    // an extension-bearing... but Identifier has no extension in this DDL, so the
    // license state goes to issuer.display and the primary-taxonomy-switch is
    // recorded on the value's assigner display is not appropriate; we keep the
    // license value as the qualification identifier and the state as issuer.display.
    val licIdent = FhirColumns.identifier(
      system = lit("http://hl7.org/fhir/sid/us-license"),
      value  = license,
      use    = "official",
      assignerDisplay = licState
    )
    val identArr = FhirColumns.collectNonNullStructs("value", licIdent)

    // issuer.display carries the license state (the licensing board's jurisdiction).
    val issuer = FhirColumns.reference(
      resourceType = "Organization",
      id           = lit(null).cast(StringType),
      display      = licState
    )

    struct(
      identArr.as("identifier"),
      code.as("code"),
      // period.start: Certification Date applies to the last taxonomy slot when
      // its primary switch is Y; otherwise null (kept simple per the doc note).
      FhirColumns.period(
        when(primSw === "Y", toDate("certification_date")).otherwise(lit(null).cast("date"))
      ).as("period"),
      issuer.as("issuer")
    )
  }

  /** Taxonomy-group slot n -> qualification (NUCC taxonomy-group system). */
  private def taxonomyGroupQualification(n: Int): Column = {
    val grp = blankToNull(s"healthcare_provider_taxonomy_group_$n")
    val code = FhirColumns.codeableConcept(Sys.NuccTaxonomyGroup, grp, lit(null).cast(StringType))
    struct(
      lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.identifierArray).as("identifier"),
      code.as("code"),
      FhirColumns.period(lit(null).cast("date")).as("period"),
      FhirColumns.reference("Organization", lit(null).cast(StringType)).as("issuer")
    )
  }

  // ---------------------------------------------------------------------------
  // extension[]  (sole proprietor, replacement NPI, deactivation, reactivation,
  // deactivation reason, certification date)
  // ---------------------------------------------------------------------------

  private def nppesExtensions(): Column = {
    val soleProp = FhirColumns.extension(
      url          = ExtBase + "sole-proprietor",
      valueBoolean = when(upper(trim(col("is_sole_proprietor"))) === "Y", lit(true))
        .when(upper(trim(col("is_sole_proprietor"))) === "X", lit(null).cast("boolean"))
        .when(col("is_sole_proprietor").isNull, lit(null).cast("boolean"))
        .otherwise(lit(false))
    )
    val replacement = FhirColumns.extension(
      url             = ExtBase + "replacement-npi",
      valueIdentifier = FhirColumns.referenceIdentifier(Sys.UsNpi, blankToNull("replacement_npi"))
    )
    val deactReason = FhirColumns.extension(
      url                  = ExtBase + "deactivation-reason",
      valueCodeableConcept = FhirColumns.codeableConcept(
        system  = lit("http://hl7.org/fhir/sid/nppes-deactivation-reason"),
        code    = blankToNull("npi_deactivation_reason_code"),
        display = lit(null).cast(StringType))
    )
    val deactDate = FhirColumns.extension(
      url       = ExtBase + "deactivation-date",
      valueDate = toDate("npi_deactivation_date")
    )
    val reactDate = FhirColumns.extension(
      url       = ExtBase + "reactivation-date",
      valueDate = toDate("npi_reactivation_date")
    )
    val certDate = FhirColumns.extension(
      url       = ExtBase + "certification-date",
      valueDate = toDate("certification_date")
    )

    // Keep extensions whose populated value is present. Each extension has a
    // distinct populated value[x]; filter on a per-extension discriminator.
    filter(
      array(soleProp, replacement, deactReason, deactDate, reactDate, certDate),
      e => e.getField("valueBoolean").isNotNull ||
           e.getField("valueDate").isNotNull ||
           e.getField("valueIdentifier").getField("value").isNotNull ||
           e.getField("valueCodeableConcept").getField("coding").getItem(0).getField("code").isNotNull
    )
  }

  // ---------------------------------------------------------------------------
  // Othername enrichment
  // ---------------------------------------------------------------------------

  /**
   * Append `nppes_othername` rows to `name[]` for Type-1 individuals. Per the
   * doc, organization-name rows mostly flow to Organization; for a Practitioner
   * we only keep them as a `name[].text` (use='usual') entry, which is rare.
   * Aggregated per NPI and concat'ed onto the existing name array.
   */
  private def enrichWithOthername(spark: SparkSession, df: DataFrame, catalog: String): DataFrame = {
    val otherFqn = s"$catalog.bronze.$BronzeNppesOthername"
    if (!safeTableExists(spark, otherFqn)) return df

    val other = spark.read.format("iceberg").table(otherFqn)
      .select(
        col("npi").as("__on_npi"),
        blankToNullCol(col("provider_other_organization_name")).as("__on_name"),
        blankToNullCol(col("provider_other_organization_name_type_code")).as("__on_type"),
        col("created_date").as("__on_created")
      )
      .filter(col("__on_name").isNotNull)

    // Build a HumanName-shaped struct (use='usual', text=org name) per row, then
    // collect to an array keyed by NPI.
    val onName = struct(
      lit("usual").as("use"),
      col("__on_name").as("text"),
      lit(null).cast(StringType).as("family"),
      lit(null).cast(ArrayType(StringType)).as("given"),
      lit(null).cast(ArrayType(StringType)).as("prefix"),
      lit(null).cast(ArrayType(StringType)).as("suffix"),
      FhirColumns.period(toDateCol(col("__on_created"))).as("period")
    )

    val byNpi = other
      .groupBy(col("__on_npi").as("npi"))
      .agg(collect_list(onName).as("__other_names"))

    df.join(byNpi, Seq("npi"), "left_outer")
      .withColumn(
        "name",
        when(col("__other_names").isNotNull && size(col("__other_names")) > 0,
          concat(col("name"), col("__other_names")))
          .otherwise(col("name"))
      )
      .drop("__other_names")
  }

  // ---------------------------------------------------------------------------
  // DAC enrichment (Medicare PECOS): PAC ID, Enrollment ID, medical school
  // qualification + graduation year, live credential.
  // ---------------------------------------------------------------------------

  /**
   * Enrich the Practitioner with DAC fields, MERGE-by-NPI. DAC is keyed on NPI;
   * a practitioner can have multiple enrollment rows, so we aggregate per NPI:
   *   - PAC ID (one; `Ind_PAC_ID` is stable across enrollments)
   *   - Enrollment IDs (array-append, do not dedupe)
   *   - Medical school + graduation year -> a `qualification[+]` (MD)
   *   - DAC credential -> appended to `name[official].suffix[]` when novel
   *
   * DAC bronze column names (sanitised from dac_national.fileheader.csv):
   *   npi, ind_pac_id, ind_enrl_id, cred, med_sch, grd_yr, suff, ...
   */
  private def enrichWithDac(spark: SparkSession, df: DataFrame, catalog: String): DataFrame = {
    val dacFqn = s"$catalog.bronze.$BronzeDacNational"
    if (!safeTableExists(spark, dacFqn)) return df

    val dac = spark.read.format("iceberg").table(dacFqn)
      .select(
        col("npi").as("__dac_npi"),
        blankToNullCol(col("ind_pac_id")).as("__pac_id"),
        blankToNullCol(col("ind_enrl_id")).as("__enrl_id"),
        blankToNullCol(col("cred")).as("__cred"),
        blankToNullCol(col("med_sch")).as("__med_sch"),
        blankToNullCol(col("grd_yr")).as("__grd_yr")
      )
      .filter(col("__dac_npi").isNotNull)

    // Aggregate per NPI: one PAC ID, distinct enrollment ids, one med school /
    // grad year (max non-null), one credential (max non-null).
    val byNpi = dac
      .groupBy(col("__dac_npi").as("npi"))
      .agg(
        max(col("__pac_id")).as("__pac_id"),
        collect_set(col("__enrl_id")).as("__enrl_ids"),
        max(col("__med_sch")).as("__med_sch"),
        max(col("__grd_yr")).as("__grd_yr"),
        max(col("__cred")).as("__cred")
      )

    val joined = df.join(byNpi, Seq("npi"), "left_outer")

    // ----- identifiers: PAC ID + Enrollment ID(s) -----
    val pacIdent = FhirColumns.identifier(
      system = Sys.PacId, value = col("__pac_id"), use = "official",
      typeCode = Some("PRN")
    )
    // Build an Enrollment Identifier per enrollment id in the set.
    val enrlIdents = transform(
      coalesce(col("__enrl_ids"), array().cast(ArrayType(StringType))),
      eid => FhirColumns.identifier(system = Sys.EnrollmentId, value = eid, use = "secondary")
    )
    val pacAsArray = FhirColumns.collectNonNullStructs("value", pacIdent)
    val dacIdents  = concat(pacAsArray, enrlIdents)

    // ----- medical-school qualification (MD), grad year -> period.start -----
    val medSchoolQual = struct(
      lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.identifierArray).as("identifier"),
      FhirColumns.codeableConceptOf(
        codingArray = array(FhirColumns.coding(
          system  = lit("http://terminology.hl7.org/CodeSystem/v2-0360"),
          code    = lit("MD"),
          display = lit("Doctor of Medicine"))),
        text = col("__med_sch")
      ).as("code"),
      FhirColumns.period(
        when(col("__grd_yr").isNotNull && length(trim(col("__grd_yr"))) === 4,
          to_date(concat(col("__grd_yr"), lit("-01-01")), "yyyy-MM-dd"))
          .otherwise(lit(null).cast("date"))
      ).as("period"),
      FhirColumns.reference("Organization", lit(null).cast(StringType), display = col("__med_sch")).as("issuer")
    )
    val medSchoolArr = filter(array(medSchoolQual), q => q.getField("code").getField("text").isNotNull)

    // ----- live DAC credential -> name[official].suffix[+] when novel -----
    // Rebuild name[]: for the element with use='official', append the DAC
    // credential to suffix[] if not already present.
    val emptyStrArr = array().cast(ArrayType(StringType))
    val credentialedName = transform(
      col("name"),
      nm => {
        val curSuffix = coalesce(nm.getField("suffix"), emptyStrArr)
        val appended  = concat(curSuffix, FhirColumns.arrayOfNonNull(col("__cred")))
        val newSuffix = when(array_contains(curSuffix, col("__cred")), nm.getField("suffix"))
          .otherwise(appended)
        when(
          nm.getField("use") === "official" && col("__cred").isNotNull,
          struct(
            nm.getField("use").as("use"),
            nm.getField("text").as("text"),
            nm.getField("family").as("family"),
            nm.getField("given").as("given"),
            nm.getField("prefix").as("prefix"),
            newSuffix.as("suffix"),
            nm.getField("period").as("period")
          )
        ).otherwise(nm)
      }
    )

    joined
      .withColumn("identifier",
        when(col("__pac_id").isNotNull || size(coalesce(col("__enrl_ids"), emptyStrArr)) > 0,
          concat(col("identifier"), dacIdents))
          .otherwise(col("identifier")))
      .withColumn("qualification",
        when(col("__med_sch").isNotNull,
          concat(col("qualification"), medSchoolArr))
          .otherwise(col("qualification")))
      .withColumn("name", credentialedName)
      .drop("__pac_id", "__enrl_ids", "__med_sch", "__grd_yr", "__cred")
  }

  // ---------------------------------------------------------------------------
  // Small column helpers
  // ---------------------------------------------------------------------------

  /**
   * Table-existence check that never throws. `spark.catalog.tableExists` can
   * raise (e.g. `CatalogNotFoundException`) when the catalog itself is absent —
   * which is the case in the JVM-only unit test (no `lakehouse` catalog wired)
   * and on a first cold start before the bronze table has been created. Either
   * way we want to simply skip the optional enrichment, not fail the batch.
   */
  private def safeTableExists(spark: SparkSession, fqn: String): Boolean =
    Try(spark.catalog.tableExists(fqn)).getOrElse(false)

  /** A scalar string column, with blank/whitespace coerced to NULL. */
  private def blankToNull(name: String): Column = blankToNullCol(col(name))

  private def blankToNullCol(c: Column): Column =
    when(c.isNull || length(trim(c)) === 0, lit(null).cast(StringType)).otherwise(trim(c))

  /** Present == non-null and not blank. */
  private def present(name: String): Column = {
    val c = col(name)
    c.isNotNull && length(trim(c)) > 0
  }

  /** NPPES dates are `MM/DD/YYYY`; parse to a DATE (NULL on blank/unparseable). */
  private def toDate(name: String): Column = toDateCol(col(name))

  private def toDateCol(c: Column): Column = {
    val s = trim(c)
    when(c.isNull || length(s) === 0, lit(null).cast("date"))
      .otherwise(coalesce(
        to_date(s, "MM/dd/yyyy"),
        to_date(s, "yyyy-MM-dd")
      ))
  }

  /** NPPES dates parsed up to a TIMESTAMP (for meta.lastUpdated). */
  private def toTs(name: String): Column =
    toDateCol(col(name)).cast("timestamp")
}

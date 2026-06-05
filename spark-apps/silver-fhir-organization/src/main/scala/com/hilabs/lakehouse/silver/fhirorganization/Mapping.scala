package com.hilabs.lakehouse.silver.fhirorganization

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{StringType, TimestampType}

import com.hilabs.lakehouse.common.EnvelopeColumns
import com.hilabs.lakehouse.common.fhir.FhirColumns
import com.hilabs.lakehouse.common.fhir.FhirColumns._

/**
 * Bronze -> FHIR Organization column expressions.
 *
 * Implements the three source maps that all land in `silver.fhir_organization`
 * (per `docs/03-fhir-silver-INDEX.md` enrichment column):
 *
 *   1. [[nppesType2ToOrganization]] — NPPES `Entity Type Code = 2` orgs
 *      (`docs/03-fhir-silver-1-nppes-to-fhir.md` §"silver.fhir_organization").
 *      `id = NPI`. The anchor stream.
 *   2. [[dacGroupToOrganization]] — DAC group practices, one Org per Group PAC
 *      ID (`docs/03-fhir-silver-2-dac-to-fhir.md` §"Group-level"). `id =
 *      'dac-org-'||groupPacId`. Plus hospital-CCN stub orgs.
 *   3. [[manufacturerToOrganization]] — Open-Payments manufacturer / GPO
 *      side-effect upsert (`docs/03-fhir-silver-3-openpayments-to-fhir.md`
 *      §"Manufacturer Organization rows"). `id = 'op-mfg-'||mfgId`.
 *
 * Each producer returns a DataFrame whose schema is exactly
 * [[Schema.sparkSchema]] (resource payload + the 6 silver-envelope columns), so
 * the union is directly MERGE-able into the Iceberg table. The envelope is
 * stamped with [[EnvelopeColumns.addSilverEnvelope]] (SHA2-256 natural key) plus
 * the two extra lineage columns the doc's DDL carries (`_src_event_ts`,
 * `_src_dataset_ver`).
 *
 * Column-name policy: Bronze keeps CMS headers sanitised to snake_case
 * (`SchemaLoader.sanitiseColumnName`), so every `col("...")` below uses the
 * snake_case Bronze name, not the original CMS label.
 */
object Mapping {

  // ---------------------------------------------------------------------------
  // Identifier.system URIs (re-exported from the shared catalog for readability)
  // ---------------------------------------------------------------------------
  private val UsNpiSystem        = "http://hl7.org/fhir/sid/us-npi"
  private val EinOidSystem       = "urn:oid:2.16.840.1.113883.4.4"
  private val NuccTaxonomySystem = "http://nucc.org/provider-taxonomy"
  private val NuccGroupSystem    = "http://nucc.org/provider-taxonomy-group"
  private val PacIdSystem        = "http://cms.gov/identifiers/pac-id"
  private val CcnSystem          = "http://cms.gov/identifiers/ccn"
  private val OpManufacturerSys  = "http://cms.gov/identifiers/op-manufacturer-id"
  private val OrgTypeSystem      = "http://terminology.hl7.org/CodeSystem/organization-type"
  private val ContactEntitySys   = "http://terminology.hl7.org/CodeSystem/contactentity-type"

  /** us-core-organization profile URL. */
  val ProfileUrl: String = FhirColumns.UsCoreProfiles.Organization

  // NPPES "Other Provider Identifier Type Code" -> Identifier.system, per the
  // Practitioner table mapping in docs 1 (re-used verbatim for Organization).
  //   02/05 -> Medicaid ; 06 -> Medicare ; 04 -> OID 2.16.840.1.113883.3.249 ;
  //   01    -> placeholder us-npes-other (issuer text -> assigner.display)
  private val MedicaidSystem   = "http://cms.gov/identifiers/medicaid-id"
  private val MedicareSystem   = "http://cms.gov/identifiers/medicare-id"
  private val UpinOscarOid     = "urn:oid:2.16.840.1.113883.3.249"
  private val OtherIdSystem    = "http://hl7.org/fhir/sid/us-npes-other"

  /** Number of NPPES taxonomy / taxonomy-group / other-id repeating slots. */
  private val TaxonomySlots = 15
  private val OtherIdSlots   = 50

  // Extension URLs minted in docs 1/2/3 for Organization.
  private object Ext {
    val ReplacementNpi      = "http://hl7.org/fhir/us/nppes/StructureDefinition/nppes-replacement-npi"
    val DeactivationReason  = "http://hl7.org/fhir/us/nppes/StructureDefinition/nppes-deactivation-reason"
    val DeactivationDate    = "http://hl7.org/fhir/us/nppes/StructureDefinition/deactivation-date"
    val ReactivationDate    = "http://hl7.org/fhir/us/nppes/StructureDefinition/reactivation-date"
    val OrganizationSubpart = "http://hl7.org/fhir/us/nppes/StructureDefinition/organization-subpart"
    val AuthOfficialTitle   = "http://hl7.org/fhir/us/nppes/StructureDefinition/auth-official-title"
    val IdentifierState     = "http://hl7.org/fhir/us/nppes/StructureDefinition/identifier-state"
    val GroupMemberCount    = "http://cms.gov/extensions/group-member-count"
  }

  // ---------------------------------------------------------------------------
  // Small reusable helpers
  // ---------------------------------------------------------------------------

  /** Parse an NPPES `MM/DD/YYYY` date string into a Spark DATE column. */
  private def npesDate(name: String): Column = to_date(col(name), "MM/dd/yyyy")

  /** A blank-or-null string column collapses to a typed NULL. */
  private def blankToNull(c: Column): Column =
    when(c.isNull || length(trim(c)) === 0, lit(null).cast(StringType)).otherwise(trim(c))

  private def colTrim(name: String): Column = blankToNull(col(name))

  /** True when an NPPES deactivation date is present (drives active / tombstone). */
  private def isDeactivated(deactCol: String): Column =
    col(deactCol).isNotNull && length(trim(col(deactCol))) > 0

  /**
   * `active`: false when deactivated and not subsequently reactivated, else
   * true. (Reactivation date > deactivation date flips it back per docs 1.)
   */
  private def activeFlag(deactCol: String, reactCol: String): Column =
    when(isDeactivated(deactCol) &&
         (col(reactCol).isNull || length(trim(col(reactCol))) === 0), lit(false))
      .otherwise(lit(true))

  /** us-core-organization `meta` for the INSERT path (versionId='1'). */
  private def orgMeta(srcEventTs: Column, srcTable: Column): Column =
    FhirColumns.initialMeta(srcEventTs, srcTable, ProfileUrl)

  // ===========================================================================
  // 1. NPPES Entity Type 2 -> Organization
  // ===========================================================================

  /**
   * Project NPPES `bronze.nppes_npi_monthly` rows with `entity_type_code = '2'`
   * into FHIR Organization. `srcBronzeTable` is the FQN stamped into the
   * envelope (`meta.source` and `_src_bronze_table`).
   */
  def nppesType2ToOrganization(microBatch: DataFrame, srcBronzeTable: String): DataFrame = {
    val df = microBatch.filter(trim(col("entity_type_code")) === "2")

    // meta.lastUpdated / _src_event_ts: greatest of enumeration + last-update,
    // falling back to the bronze envelope's _src_event_ts when both are blank.
    val lastUpdated = coalesce(
      greatest(npesDate("last_update_date"), npesDate("provider_enumeration_date")).cast(TimestampType),
      col(EnvelopeColumns.Bronze.SrcEventTs)
    )

    // ----- identifier[] : NPI (0) + EIN (1) + up to 50 Other Provider IDs -----
    val npiIdent = identifier(
      system = lit(UsNpiSystem), value = col("npi"), use = "official"
    )
    val einIdent = identifier(
      system = lit(EinOidSystem), value = colTrim("employer_identification_number_ein"),
      use = "secondary", typeCode = Some("TAX")
    )
    val otherIdents: Seq[Column] = (1 to OtherIdSlots).map { n =>
      val v       = colTrim(s"other_provider_identifier_$n")
      val typeCd  = colTrim(s"other_provider_identifier_type_code_$n")
      val issuer  = colTrim(s"other_provider_identifier_issuer_$n")
      val stateCd = colTrim(s"other_provider_identifier_state_$n")
      val sys = when(typeCd === "02" || typeCd === "05", lit(MedicaidSystem))
        .when(typeCd === "06", lit(MedicareSystem))
        .when(typeCd === "04", lit(UpinOscarOid))
        .otherwise(lit(OtherIdSystem)) // 01 "Other" + anything unmapped
      // identifier[].extension is not modelled on the leaf Identifier struct; the
      // state code is folded into the issuer display when present so it is not lost.
      val issuerWithState = when(stateCd.isNotNull && issuer.isNotNull,
        concat(issuer, lit(" ("), stateCd, lit(")")))
        .otherwise(coalesce(issuer, stateCd))
      identifier(
        system = sys, value = v, use = "secondary",
        typeText = typeCd, assignerDisplay = issuerWithState
      )
    }

    val identifierArr = filter(
      concat(
        // NPI + EIN gated by their value being present
        filter(array(npiIdent, einIdent), x => x.getField("value").isNotNull),
        filter(array(otherIdents: _*), x => x.getField("value").isNotNull)
      ),
      x => x.getField("value").isNotNull
    )

    // ----- type[] : NUCC taxonomy codes (15) + taxonomy groups (15) -----
    val taxTypes: Seq[Column] = (1 to TaxonomySlots).flatMap { n =>
      val code   = colTrim(s"healthcare_provider_taxonomy_code_$n")
      val switch = colTrim(s"healthcare_provider_primary_taxonomy_switch_$n")
      val cc = codeableConceptOf(
        array(coding(
          system  = lit(NuccTaxonomySystem),
          code    = code,
          display = lit(null).cast(StringType),
          userSelected = when(upper(switch) === "Y", lit(true)).otherwise(lit(false))
        ))
      )
      val grp = colTrim(s"healthcare_provider_taxonomy_group_$n")
      val grpCc = codeableConcept(NuccGroupSystem, grp, display = null)
      Seq(cc, grpCc)
    }
    // keep only entries whose first coding code is non-null
    val typeArr = filter(array(taxTypes: _*), x => element_at(x.getField("coding"), 1).getField("code").isNotNull)

    // ----- name -----
    val nameCol = colTrim("provider_organization_name_legal_business_name")

    // ----- telecom[] : phone (rank 1) + fax, dropping the absent one -----
    val telecomArr = collectNonNullStructs("value",
      contactPoint("phone", colTrim("provider_business_mailing_address_telephone_number"), "work", 1),
      contactPoint("fax",   colTrim("provider_business_mailing_address_fax_number"),       "work", 2)
    )

    // ----- address[0] : business mailing address (use=work, type=postal) -----
    val addrArr = array(address(
      line       = arrayOfNonNull(
                     colTrim("provider_first_line_business_mailing_address"),
                     colTrim("provider_second_line_business_mailing_address")),
      city       = colTrim("provider_business_mailing_address_city_name"),
      state      = colTrim("provider_business_mailing_address_state_name"),
      postalCode = colTrim("provider_business_mailing_address_postal_code"),
      country    = coalesce(colTrim("provider_business_mailing_address_country_code_if_outside_u_s"), lit("US")),
      use        = "work",
      addrType   = "postal"
    ))

    // ----- partOf : Parent Organization LBN + TIN; reference left NULL -----
    val parentTin = colTrim("parent_organization_tin")
    val parentLbn = colTrim("parent_organization_lbn")
    val partOfCol = when(parentTin.isNotNull || parentLbn.isNotNull,
      referenceByIdentifier("Organization", lit(EinOidSystem), parentTin, display = parentLbn)
    ).otherwise(lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.reference))

    // ----- contact[0] : Authorized Official -----
    val aoFamily = colTrim("authorized_official_last_name")
    val aoName = humanName(
      family = aoFamily,
      given  = arrayOfNonNull(colTrim("authorized_official_first_name"), colTrim("authorized_official_middle_name")),
      prefix = arrayOfNonNull(colTrim("authorized_official_name_prefix_text")),
      suffix = arrayOfNonNull(colTrim("authorized_official_name_suffix_text"), colTrim("authorized_official_credential_text"))
    )
    val aoTelecom = collectNonNullStructs("value",
      contactPoint("phone", colTrim("authorized_official_telephone_number"), "work", 1))
    val contactStruct = struct(
      codeableConcept(ContactEntitySys, lit("ADMIN"), lit("Administrative")).as("purpose"),
      aoName.as("name"),
      aoTelecom.as("telecom"),
      lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.address).as("address")
    )
    val contactArr = when(aoFamily.isNotNull, array(contactStruct))
      .otherwise(array().cast(s"array<${Schema.orgContact.catalogString}>"))

    // ----- extension[] : replacement NPI, deactivation reason/date, reactivation, subpart, auth title -----
    val extReplacement = extension(Ext.ReplacementNpi,
      valueIdentifier = referenceIdentifier(lit(UsNpiSystem), colTrim("replacement_npi")))
    val extDeactReason = extension(Ext.DeactivationReason,
      valueCodeableConcept = codeableConcept(
        lit("http://hl7.org/fhir/us/nppes/CodeSystem/deactivation-reason"),
        colTrim("npi_deactivation_reason_code"), display = null))
    val extDeactDate = extension(Ext.DeactivationDate, valueDate = npesDate("npi_deactivation_date"))
    val extReactDate = extension(Ext.ReactivationDate, valueDate = npesDate("npi_reactivation_date"))
    val extSubpart   = extension(Ext.OrganizationSubpart,
      valueBoolean = when(upper(colTrim("is_organization_subpart")) === "Y", lit(true))
        .when(upper(colTrim("is_organization_subpart")) === "N", lit(false))
        .otherwise(lit(null).cast("boolean")))
    val extAuthTitle = extension(Ext.AuthOfficialTitle, valueString = colTrim("authorized_official_title_or_position"))
    val extensionArr = filter(
      array(extReplacement, extDeactReason, extDeactDate, extReactDate, extSubpart, extAuthTitle),
      x => x.getField("valueString").isNotNull ||
           x.getField("valueDate").isNotNull ||
           x.getField("valueBoolean").isNotNull ||
           x.getField("valueIdentifier").getField("value").isNotNull ||
           x.getField("valueCodeableConcept").getField("coding").isNotNull &&
             element_at(x.getField("valueCodeableConcept").getField("coding"), 1).getField("code").isNotNull
    )

    val deleted = isDeactivated("npi_deactivation_date")

    val projected = df.select(
      col("npi").as("id"),
      orgMeta(lastUpdated, lit(srcBronzeTable)).as("meta"),
      lit(null).cast(StringType).as("implicitRules"),
      lit(null).cast(StringType).as("language"),
      lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.narrative).as("text"),
      identifierArr.as("identifier"),
      activeFlag("npi_deactivation_date", "npi_reactivation_date").as("active"),
      typeArr.as("type"),
      nameCol.as("name"),
      lit(null).cast("array<string>").as("alias"),
      telecomArr.as("telecom"),
      addrArr.as("address"),
      partOfCol.as("partOf"),
      contactArr.as("contact"),
      lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.referenceArray).as("endpoint"),
      extensionArr.as("extension"),
      // carry the bronze lineage forward for the envelope helper
      lastUpdated.as(EnvelopeColumns.Bronze.SrcEventTs),
      col(EnvelopeColumns.Bronze.SrcDatasetVer),
      deleted.as("__is_deleted")
    )

    withSilverEnvelope(projected, srcBronzeTable)
  }

  // ===========================================================================
  // 2. DAC group practices -> Organization (one per Group PAC ID) + CCN stubs
  // ===========================================================================

  /**
   * Project DAC `bronze.dac_national_downloadable` into group-level Organizations,
   * aggregated to one row per `org_pac_id` (Group PAC ID). Hospital-affiliation
   * CCN stub Organizations are emitted by [[dacHospitalStubs]].
   */
  def dacGroupToOrganization(dac: DataFrame, srcBronzeTable: String): DataFrame = {
    val srcEventTs = coalesce(col(EnvelopeColumns.Bronze.SrcEventTs), current_timestamp())
    val datasetVer = col(EnvelopeColumns.Bronze.SrcDatasetVer)

    val withGroup = dac
      .filter(colTrim("org_pac_id").isNotNull)
      .withColumn("__group_pac_id", colTrim("org_pac_id"))
      .withColumn("__facility",     colTrim("facility_name"))
      .withColumn("__num_members",  colTrim("num_org_mem").cast("int"))
      .withColumn("__src_event_ts", srcEventTs)
      .withColumn("__dataset_ver",  datasetVer)

    // Aggregate per Group PAC ID: latest non-null name wins; runners-up -> alias[].
    val grouped = withGroup.groupBy(col("__group_pac_id")).agg(
      max(col("__facility")).as("__name"),
      collect_set(col("__facility")).as("__name_set"),
      max(col("__num_members")).as("__members"),
      max(col("__src_event_ts")).as("__event_ts"),
      max(col("__dataset_ver")).as("__dataset_ver")
    )

    val groupPac = col("__group_pac_id")
    val orgId    = concat(lit("dac-org-"), groupPac)

    val identifierArr = array(
      identifier(system = lit(PacIdSystem), value = groupPac, use = "official",
        typeCode = Some("PRN"))
    )
    val typeArr = array(
      codeableConcept(OrgTypeSystem, lit("prov"), lit("Healthcare Provider"))
        // attach the descriptive text via codeableConceptOf to set text too
    ).cast(s"array<${com.hilabs.lakehouse.common.fhir.FhirTypes.codeableConcept.catalogString}>")
    // alias[] = group names other than the chosen canonical name
    val aliasArr = array_remove(col("__name_set"), col("__name").cast(StringType))
    val extensionArr = filter(
      array(extension(Ext.GroupMemberCount, valueInteger = col("__members"))),
      x => x.getField("valueInteger").isNotNull
    )

    val projected = grouped.select(
      orgId.as("id"),
      orgMeta(col("__event_ts"), lit(srcBronzeTable)).as("meta"),
      lit(null).cast(StringType).as("implicitRules"),
      lit(null).cast(StringType).as("language"),
      lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.narrative).as("text"),
      identifierArr.as("identifier"),
      lit(true).as("active"),
      typeArr.as("type"),
      col("__name").as("name"),
      when(size(aliasArr) > 0, aliasArr).otherwise(lit(null).cast("array<string>")).as("alias"),
      lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.contactPointArray).as("telecom"),
      lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.addressArray).as("address"),
      lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.reference).as("partOf"),
      array().cast(s"array<${Schema.orgContact.catalogString}>").as("contact"),
      lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.referenceArray).as("endpoint"),
      extensionArr.as("extension"),
      col("__event_ts").as(EnvelopeColumns.Bronze.SrcEventTs),
      col("__dataset_ver").as(EnvelopeColumns.Bronze.SrcDatasetVer),
      lit(false).as("__is_deleted")
    )

    withSilverEnvelope(projected, srcBronzeTable)
  }

  /**
   * Hospital-CCN stub Organizations (one per distinct CCN across the DAC
   * `Hospital affiliation CCN 1..5` columns), so `HealthcareService.providedBy`
   * resolves. `name` is NULL until a hospital dataset lands.
   *
   * TODO(cross-ref): the DAC bronze header sanitised by the foundation phase did
   * not expose the `Hospital affiliation CCN n` columns in the cached sidecar
   * (only the first 31 group/identity columns are present). We resolve them
   * defensively by column-name probe; when absent this yields an empty stub set,
   * which is the correct no-op until the DAC file is re-headered with the CCN
   * block. See docs/03-fhir-silver-2-dac-to-fhir.md §"Hospital stub Organizations".
   */
  def dacHospitalStubs(dac: DataFrame, srcBronzeTable: String): DataFrame = {
    val ccnCols: Seq[String] = (1 to 5)
      .map(n => s"hospital_affiliation_ccn_$n")
      .filter(dac.columns.contains)

    val srcEventTs = coalesce(col(EnvelopeColumns.Bronze.SrcEventTs), current_timestamp())
    val datasetVer = col(EnvelopeColumns.Bronze.SrcDatasetVer)

    val ccnDf: DataFrame =
      if (ccnCols.isEmpty) {
        // No CCN columns in this bronze publication -> empty stub set.
        dac.sparkSession.createDataFrame(
          dac.sparkSession.sparkContext.emptyRDD[org.apache.spark.sql.Row],
          Schema.sparkSchema
        )
      } else {
        val stacked = ccnCols
          .map(c => dac.select(colTrim(c).as("__ccn"), srcEventTs.as("__event_ts"), datasetVer.as("__dataset_ver")))
          .reduce(_ unionByName _)
          .filter(col("__ccn").isNotNull)
          .dropDuplicates("__ccn")

        val ccn   = col("__ccn")
        val orgId = concat(lit("dac-org-ccn-"), ccn)
        val identifierArr = array(identifier(system = lit(CcnSystem), value = ccn, use = "official"))
        val typeArr = array(codeableConcept(OrgTypeSystem, lit("prov"), lit("Healthcare Provider")))

        val projected = stacked.select(
          orgId.as("id"),
          orgMeta(col("__event_ts"), lit(srcBronzeTable)).as("meta"),
          lit(null).cast(StringType).as("implicitRules"),
          lit(null).cast(StringType).as("language"),
          lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.narrative).as("text"),
          identifierArr.as("identifier"),
          lit(true).as("active"),
          typeArr.as("type"),
          lit(null).cast(StringType).as("name"), // unknown until reconciled
          lit(null).cast("array<string>").as("alias"),
          lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.contactPointArray).as("telecom"),
          lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.addressArray).as("address"),
          lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.reference).as("partOf"),
          array().cast(s"array<${Schema.orgContact.catalogString}>").as("contact"),
          lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.referenceArray).as("endpoint"),
          lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.extensionArray).as("extension"),
          col("__event_ts").as(EnvelopeColumns.Bronze.SrcEventTs),
          col("__dataset_ver").as(EnvelopeColumns.Bronze.SrcDatasetVer),
          lit(false).as("__is_deleted")
        )
        withSilverEnvelope(projected, srcBronzeTable)
      }
    ccnDf
  }

  // ===========================================================================
  // 3. Open Payments manufacturer / GPO -> Organization (side-effect upsert)
  // ===========================================================================

  /**
   * Project Open-Payments `bronze.open_payments_general` into manufacturer / GPO
   * Organizations, aggregated to one row per
   * `applicable_manufacturer_or_applicable_gpo_making_payment_id`. `id =
   * 'op-mfg-'||id`. Faithful to docs 3 §"Manufacturer Organization rows".
   *
   * TODO(cross-ref): the OP bronze sidecar in the foundation phase carries the
   * sanitised CMS headers; the exact snake_case names for the manufacturer
   * columns are probed at runtime to stay resilient to header drift. The
   * canonical names are listed in [[OpCols]].
   */
  def manufacturerToOrganization(op: DataFrame, srcBronzeTable: String): DataFrame = {
    import OpCols._
    // Resolve each logical column to whichever snake_case header is present.
    val idC      = firstPresent(op, MfgId)
    val nameC    = firstPresent(op, MfgName)
    val stateC   = firstPresent(op, MfgState)
    val countryC = firstPresent(op, MfgCountry)
    val pubDateC = firstPresent(op, PaymentPublicationDate)

    if (idC.isEmpty) {
      // Manufacturer id column absent -> nothing to upsert this run.
      return op.sparkSession.createDataFrame(
        op.sparkSession.sparkContext.emptyRDD[org.apache.spark.sql.Row], Schema.sparkSchema)
    }

    val mfgId   = blankToNull(col(idC.get))
    val lastSeen = pubDateC.map(c => to_date(col(c), "MM/dd/yyyy").cast(TimestampType))
      .getOrElse(current_timestamp())

    val staged = op
      .filter(mfgId.isNotNull)
      .withColumn("__mfg_id",   mfgId)
      .withColumn("__name",     nameC.map(colTrim).getOrElse(lit(null).cast(StringType)))
      .withColumn("__state",    stateC.map(colTrim).getOrElse(lit(null).cast(StringType)))
      .withColumn("__country",  countryC.map(colTrim).getOrElse(lit(null).cast(StringType)))
      .withColumn("__last_seen", lastSeen)
      .groupBy(col("__mfg_id")).agg(
        first(col("__name"),    ignoreNulls = true).as("__name"),
        first(col("__state"),   ignoreNulls = true).as("__state"),
        first(col("__country"), ignoreNulls = true).as("__country"),
        max(col("__last_seen")).as("__last_seen")
      )

    val id    = concat(lit("op-mfg-"), col("__mfg_id"))
    val identifierArr = array(
      identifier(system = lit(OpManufacturerSys), value = col("__mfg_id"), use = "official"))
    val typeArr = array(codeableConcept(OrgTypeSystem, lit("prov"), lit("Healthcare Provider")))
    val addrArr = array(address(
      line = lit(null).cast("array<string>"), state = col("__state"),
      country = col("__country"), use = "work", addrType = "postal"))

    val projected = staged.select(
      id.as("id"),
      orgMeta(col("__last_seen"), lit(srcBronzeTable)).as("meta"),
      lit(null).cast(StringType).as("implicitRules"),
      lit(null).cast(StringType).as("language"),
      lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.narrative).as("text"),
      identifierArr.as("identifier"),
      lit(true).as("active"),
      typeArr.as("type"),
      col("__name").as("name"),
      lit(null).cast("array<string>").as("alias"),
      lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.contactPointArray).as("telecom"),
      addrArr.as("address"),
      lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.reference).as("partOf"),
      array().cast(s"array<${Schema.orgContact.catalogString}>").as("contact"),
      lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.referenceArray).as("endpoint"),
      lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.extensionArray).as("extension"),
      col("__last_seen").as(EnvelopeColumns.Bronze.SrcEventTs),
      lit("op-manufacturer").as(EnvelopeColumns.Bronze.SrcDatasetVer),
      lit(false).as("__is_deleted")
    )

    withSilverEnvelope(projected, srcBronzeTable)
  }

  // ---------------------------------------------------------------------------
  // Envelope wiring shared by all three producers
  // ---------------------------------------------------------------------------

  /**
   * Stamp the silver envelope on a projected DataFrame that already carries
   * `_src_event_ts`, `_src_dataset_ver` and a transient `__is_deleted` column,
   * and return it in the exact [[Schema.sparkSchema]] column order.
   *
   * `_hash_natural_key = sha2(id, 256)` — `id` is already the resolved business
   * key (NPI for NPPES, `dac-org-<pac>` / `dac-org-ccn-<ccn>` for DAC,
   * `op-mfg-<id>` for manufacturers), so the hash is stable across re-runs.
   * The transient `__is_deleted` drives the `_is_deleted` tombstone column and is
   * then dropped so the output matches [[Schema.sparkSchema]] exactly.
   */
  private def withSilverEnvelope(projected: DataFrame, srcBronzeTable: String): DataFrame = {
    val deletedCol = coalesce(col("__is_deleted"), lit(false))
    EnvelopeColumns
      .addSilverEnvelope(
        projected,
        srcBronzeTable = srcBronzeTable,
        naturalKeyCols = Seq("id"),
        isDeleted      = deletedCol
      )
      .drop("__is_deleted")
      .select(Schema.columnNames.map(col): _*)
  }

  // ---------------------------------------------------------------------------
  // Open Payments column-name candidates (snake_case sanitised CMS headers).
  // ---------------------------------------------------------------------------
  private[fhirorganization] object OpCols {
    val MfgId: Seq[String] = Seq(
      "applicable_manufacturer_or_applicable_gpo_making_payment_id",
      "submitting_applicable_manufacturer_or_applicable_gpo_id"
    )
    val MfgName: Seq[String] = Seq(
      "applicable_manufacturer_or_applicable_gpo_making_payment_name",
      "submitting_applicable_manufacturer_or_applicable_gpo_name"
    )
    val MfgState: Seq[String]   = Seq("applicable_manufacturer_or_applicable_gpo_making_payment_state")
    val MfgCountry: Seq[String] = Seq("applicable_manufacturer_or_applicable_gpo_making_payment_country")
    val PaymentPublicationDate: Seq[String] = Seq("payment_publication_date")

    /** First candidate column name present on the DataFrame, if any. */
    def firstPresent(df: DataFrame, candidates: Seq[String]): Option[String] =
      candidates.find(df.columns.contains)
  }
}

package com.hilabs.lakehouse.silver.SilverFhirPaymentNotice

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

import com.hilabs.lakehouse.common.EnvelopeColumns
import com.hilabs.lakehouse.common.fhir.{FhirColumns, FhirTypes}

/**
 * Bronze -> FHIR PaymentNotice (SunshineActPayment profile) column expressions.
 *
 * Implements the Bronze->FHIR column map and the staged projection of
 * `docs/03-fhir-silver-3-openpayments-to-fhir.md` §"Bronze -> FHIR column map"
 * and §"MERGE INTO pattern" as Spark `Column`s. The output of [[project]] is a
 * DataFrame whose schema equals [[Schema.paymentNoticeStruct]] (FHIR payload +
 * the six silver-envelope columns this table carries: _silver_ingest_ts,
 * _src_bronze_table, _src_event_ts, _src_dataset_ver, _hash_natural_key,
 * _is_deleted), so it MERGEs straight into the Iceberg table with no cast /
 * `to_json` round-trip.
 *
 * Source columns are the exact 91 Bronze headers from
 * `bronze.open_payments_general` (see
 * `bronze-ingestor/.../schemas/open_payments_general.fileheader.csv`). All
 * Bronze columns are STRING except `Program_Year` (INT); we cast where a typed
 * FHIR slot is required.
 *
 * NOTE on one Bronze header vs the doc: the doc abbreviates the third-party name
 * column as `Name_of_Third_Party_Entity_Receiving_Payment_or_Transfer_of_Not`;
 * the real Bronze header is
 * `Name_of_Third_Party_Entity_Receiving_Payment_or_Transfer_of_Value`. We use
 * the real header. Referenced via [[ColThirdPartyName]].
 */
object Mapping {

  // ---------------------------------------------------------------------------
  // Identifier.system + terminology URIs used here
  // ---------------------------------------------------------------------------
  private val SysSunshineRecordId = "http://cms.gov/sunshine-act/record-id"
  private val SysUsNpi            = "http://hl7.org/fhir/sid/us-npi"
  private val SysCcn              = "http://cms.gov/identifiers/ccn"
  private val SysOpTeachingHosp   = "http://cms.gov/identifiers/op-teaching-hospital-id"
  private val SysOpProfileId      = "http://cms.gov/identifiers/op-profile-id"
  private val SysOpManufacturerId = "http://cms.gov/identifiers/op-manufacturer-id"
  private val SysPaymentStatus    = "http://terminology.hl7.org/CodeSystem/paymentstatus"
  private val SysOrgType          = "http://terminology.hl7.org/CodeSystem/organization-type"

  // Profile extension URLs (SunshineActPayment differential)
  private val ExtBase                = "http://cms.gov/sunshine-act/StructureDefinition/"
  private val ExtNatureOfPayment     = ExtBase + "nature-of-payment"
  private val ExtManufacturerId      = ExtBase + "manufacturer-identifier"
  private val ExtFormOfPayment       = ExtBase + "form-of-payment"
  private val ExtDelayInPublication  = ExtBase + "delay-in-publication"
  private val ExtDisputeStatus       = ExtBase + "dispute-status"
  private val ExtTravelContext       = ExtBase + "travel-context"
  private val ExtAssociatedProduct   = ExtBase + "associated-product"
  private val ExtThirdPartyRecipient = ExtBase + "third-party-recipient"
  private val ExtCharityIndicator    = ExtBase + "charity-indicator"
  private val ExtContextualInfo      = ExtBase + "contextual-information"
  private val ExtProgramYear         = ExtBase + "program-year"
  private val ExtPaymentCount        = ExtBase + "payment-count"

  // ---------------------------------------------------------------------------
  // Bronze column-name constants (the handful referenced more than once / where
  // the doc and the real header disagree).
  // ---------------------------------------------------------------------------
  val ColRecordId: String        = "Record_ID"
  val ColChangeType: String      = "Change_Type"
  val ColThirdPartyName: String  =
    "Name_of_Third_Party_Entity_Receiving_Payment_or_Transfer_of_Value"

  private def c(name: String): Column = col(name)

  /** TRUE when the Bronze row is a CMS "Delete" change (tombstone). */
  private val isDelete: Column = upper(coalesce(c(ColChangeType), lit(""))) === lit("DELETE")

  // ===========================================================================
  // PaymentNotice projection
  // ===========================================================================

  /**
   * Project a Bronze `open_payments_general` micro-batch into the FHIR
   * PaymentNotice DataFrame. Rows with a NULL `Record_ID` are dropped here (the
   * doc's `WHERE Record_ID IS NOT NULL`); structural validation of the rest is
   * the caller's job (routes failures to the DLQ).
   *
   * The final `select` orders + names columns exactly as
   * [[Schema.paymentNoticeStruct]] so the result is MERGE-ready.
   */
  def project(microBatch: DataFrame): DataFrame = {
    // Single projection while the Bronze columns are still in scope. The six
    // silver-envelope columns are derived here (not via
    // EnvelopeColumns.addSilverEnvelope) because the doc's envelope carries
    // _src_event_ts + _src_dataset_ver and a *content* hash that the generic
    // helper does not produce, and they all reference Bronze columns that the
    // FHIR projection drops. Column order == Schema.paymentNoticeStruct, so the
    // result is MERGE-ready with no further reshaping.
    microBatch
      .filter(c(ColRecordId).isNotNull)
      .select(
        c(ColRecordId).cast(StringType).as("id"),
        metaCol.as("meta"),
        identifierCol.as("identifier"),
        statusCol.as("status"),
        nullReference.as("request"),
        nullReference.as("response"),
        createdCol.as("created"),
        providerCol.as("provider"),
        nullReference.as("payment"),
        paymentDateCol.as("paymentDate"),
        payeeCol.as("payee"),
        recipientCol.as("recipient"),
        amountCol.as("amount"),
        paymentStatusCol.as("paymentStatus"),
        extensionsCol.as("extension"),
        // ---- silver envelope (doc §"MERGE INTO pattern" staged block) ----
        current_timestamp().as(EnvelopeColumns.Silver.IngestTs),
        lit(Schema.SourceLineage).as(EnvelopeColumns.Silver.SrcBronzeTable),
        createdCol.as("_src_event_ts"),
        programYearStr.as("_src_dataset_ver"),
        contentHash.as(EnvelopeColumns.Silver.HashNaturalKey),
        isDelete.as(EnvelopeColumns.Silver.IsDeleted)
      )
  }

  // ---------------------------------------------------------------------------
  // Top-level element builders
  // ---------------------------------------------------------------------------

  /** `meta` - SunshineActPayment profile, lastUpdated/source from publication. */
  private def metaCol: Column =
    FhirColumns.resourceMeta(
      versionId   = lit(null).cast(StringType),
      lastUpdated = c("Payment_Publication_Date").cast(TimestampType),
      source      = lit(Schema.SourceLineage),
      profile     = array(lit(Schema.ProfileUrl))
    )

  /** `identifier[0]` - the Record_ID slice (system sunshine-act/record-id). */
  private def identifierCol: Column =
    array(
      FhirColumns.identifier(
        system = lit(SysSunshineRecordId),
        value  = c(ColRecordId).cast(StringType),
        use    = "official"
      )
    )

  /** `status` - cancelled on Delete, else active. */
  private def statusCol: Column =
    when(isDelete, lit("cancelled")).otherwise(lit("active"))

  /** `created` = Payment_Publication_Date as TIMESTAMP. */
  private def createdCol: Column = c("Payment_Publication_Date").cast(TimestampType)

  /** `paymentDate` = Date_of_Payment as DATE. */
  private def paymentDateCol: Column = c("Date_of_Payment").cast(DateType)

  /** `provider` = Reference(Organization/op-mfg-<ID>) for the manufacturer/GPO. */
  private def providerCol: Column =
    FhirColumns.reference(
      resourceType = "Organization",
      id           = concat(lit("op-mfg-"), c("Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_ID")),
      idSystem     = lit(SysOpManufacturerId),
      display      = c("Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_Name")
    ).withField(
      // The convenience builder sets identifier.value = id (the prefixed ref id);
      // the doc wants the bare manufacturer id as the identifier value.
      "identifier",
      FhirColumns.referenceIdentifier(
        lit(SysOpManufacturerId),
        c("Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_ID")
      )
    )

  /**
   * `recipient` - 3-branch resolution per the doc:
   *   1. Physician + NPI present     -> Reference(Practitioner/{NPI})  (us-npi)
   *   2. Teaching Hospital           -> Reference(Organization/teach-{CCN|ID})
   *   3. else (Profile_ID only)      -> Reference(Practitioner/op-profile-{id})
   */
  private def recipientCol: Column = {
    val typ        = coalesce(c("Covered_Recipient_Type"), lit(""))
    val isPhysician = typ.contains("Physician")
    val isTeaching  = typ.contains("Teaching Hospital")
    val npi         = c("Covered_Recipient_NPI")
    val ccn         = c("Teaching_Hospital_CCN")
    val teachId     = c("Teaching_Hospital_ID")
    val profileId   = c("Covered_Recipient_Profile_ID")
    val personName  = concat_ws(" ", c("Covered_Recipient_First_Name"), c("Covered_Recipient_Last_Name"))

    val physicianRef =
      FhirColumns.reference("Practitioner", npi, lit(SysUsNpi), personName)

    val teachingRef = struct(
      concat(lit("Organization/teach-"), coalesce(ccn, teachId)).as("reference"),
      lit("Organization").as("type"),
      FhirColumns.referenceIdentifier(
        when(ccn.isNotNull, lit(SysCcn)).otherwise(lit(SysOpTeachingHosp)),
        coalesce(ccn, teachId)
      ).as("identifier"),
      c("Teaching_Hospital_Name").as("display")
    )

    val profileRef =
      FhirColumns.reference("Practitioner",
        concat(lit("op-profile-"), profileId),
        lit(SysOpProfileId),
        personName
      ).withField(
        "identifier",
        FhirColumns.referenceIdentifier(lit(SysOpProfileId), profileId)
      )

    when(isPhysician && npi.isNotNull, physicianRef)
      .when(isTeaching, teachingRef)
      .otherwise(profileRef)
  }

  /** `payee` - left as a typed all-null Reference (same as recipient; doc). */
  private def payeeCol: Column = nullReference

  /** `amount` = Money(Total_Amount_of_Payment_USDollars, USD). */
  private def amountCol: Column =
    struct(
      c("Total_Amount_of_Payment_USDollars").cast(FhirTypes.MoneyDecimal).as("value"),
      lit("USD").as("currency")
    )

  /** `paymentStatus` - paid (active) / cleared (delete=withdrawn) per doc. */
  private def paymentStatusCol: Column =
    FhirColumns.codeableConceptOf(
      array(
        FhirColumns.coding(
          system  = lit(SysPaymentStatus),
          code    = when(isDelete, lit("cleared")).otherwise(lit("paid")),
          display = when(isDelete, lit("Cleared")).otherwise(lit("Paid")),
          userSelected = lit(false)
        )
      )
    )

  // ---------------------------------------------------------------------------
  // Lineage helpers
  // ---------------------------------------------------------------------------

  /** Program_Year as STRING for `_src_dataset_ver` (truncate(4,...) partition). */
  private def programYearStr: Column = c("Program_Year").cast(StringType)

  /**
   * Content hash for `_hash_natural_key`, exactly the doc's column set so the
   * MERGE's first MATCHED branch (hash-equal) is a true idempotent no-op on
   * replay of the same Bronze partition.
   */
  private def contentHash: Column =
    sha2(concat_ws("|",
      c(ColRecordId).cast(StringType),
      coalesce(c(ColChangeType), lit("")),
      coalesce(c("Total_Amount_of_Payment_USDollars").cast(StringType), lit("")),
      coalesce(c("Date_of_Payment").cast(StringType), lit("")),
      coalesce(c("Dispute_Status_for_Publication"), lit("")),
      coalesce(c("Delay_in_Publication_Indicator"), lit(""))
    ), 256)

  // ===========================================================================
  // Extension array (SunshineActPayment profile extensions)
  // ===========================================================================

  /**
   * Assemble the `extension[]` column. One struct per profile extension; empty
   * (no value) extensions are dropped so we don't store noise. Element order
   * follows the profile differential / CMS column order. Built explicitly (not
   * via FhirColumns.extension) because the PaymentNotice extension struct has
   * the extra `valuePositiveInt` slot and a nested `valueReference`.
   */
  private def extensionsCol: Column = {
    val all = array(
      // nature-of-payment (CodeableConcept) - 1..1
      extCodeable(ExtNatureOfPayment, c("Nature_of_Payment_or_Transfer_of_Value")),
      // manufacturer-identifier (Identifier) - 1..1
      extIdentifier(ExtManufacturerId, SysOpManufacturerId,
        c("Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_ID")),
      // form-of-payment (CodeableConcept) - 1..1
      extCodeable(ExtFormOfPayment, c("Form_of_Payment_or_Transfer_of_Value")),
      // program-year (positiveInt) - 1..1
      extPositiveInt(ExtProgramYear, c("Program_Year").cast(IntegerType)),
      // delay-in-publication (boolean) - 0..1
      extBoolean(ExtDelayInPublication, yesNoToBool(c("Delay_in_Publication_Indicator"))),
      // dispute-status (CodeableConcept) - 0..1
      extCodeable(ExtDisputeStatus, c("Dispute_Status_for_Publication")),
      // charity-indicator (boolean) - 0..1
      extBoolean(ExtCharityIndicator, yesNoToBool(c("Charity_Indicator"))),
      // contextual-information (string) - 0..1
      extString(ExtContextualInfo, c("Contextual_Information")),
      // payment-count (string note) - optional
      extString(ExtPaymentCount, c("Number_of_Payments_Included_in_Total_Amount")),
      // travel-context (complex: city/state/country) - 0..1
      travelContextExt,
      // third-party-recipient (Reference) - 0..1, only when indicator = Yes
      thirdPartyRecipientExt,
      // associated-product[0..4] (complex) - emitted when Related_Product != No
      associatedProductExt(1),
      associatedProductExt(2),
      associatedProductExt(3),
      associatedProductExt(4),
      associatedProductExt(5)
    )
    // Drop the elements whose `url` is NULL (i.e. the ones we chose to suppress).
    filter(all, x => x.getField("url").isNotNull)
  }

  // ----- leaf extension builders (full PaymentNotice extension struct) -------

  /** A fully-typed, all-NULL leaf extension struct (the suppressed sentinel). */
  private def emptyExt: Column = extStruct(url = lit(null).cast(StringType))

  /**
   * A text-only `CodeableConcept` whose `coding` is a typed NULL `ARRAY<Coding>`
   * (NOT an untyped empty `array()`, which would be `ARRAY<NULL>` and corrupt
   * the enclosing struct's schema). Open Payments nature/form/dispute values are
   * free text with no bound code system, so they ride in `.text` only.
   */
  private def textOnlyCodeable(text: Column): Column =
    FhirColumns.codeableConceptOf(
      lit(null).cast(ArrayType(FhirTypes.coding)),
      text = text
    )

  /**
   * Build a PaymentNotice extension struct with exactly the supplied value
   * slots populated; everything else lands as a typed NULL so the struct's
   * schema is identical to [[Schema.PaymentNoticeExtension]] regardless of which
   * `value[x]` was used.
   */
  private def extStruct(
    url:                  Column,
    valueString:          Column = null,
    valueBoolean:         Column = null,
    valueInteger:         Column = null,
    valuePositiveInt:     Column = null,
    valueDate:            Column = null,
    valueDateTime:        Column = null,
    valueDecimal:         Column = null,
    valueCodeableConcept: Column = null,
    valueIdentifier:      Column = null,
    valueReference:       Column = null,
    subExtensions:        Column = null
  ): Column = {
    def orNull(col: Column, dt: DataType): Column =
      if (col == null) lit(null).cast(dt) else col
    struct(
      url.as("url"),
      orNull(valueString, StringType).as("valueString"),
      orNull(valueBoolean, BooleanType).as("valueBoolean"),
      orNull(valueInteger, IntegerType).as("valueInteger"),
      orNull(valuePositiveInt, IntegerType).as("valuePositiveInt"),
      orNull(valueDate, DateType).as("valueDate"),
      orNull(valueDateTime, TimestampType).as("valueDateTime"),
      orNull(valueDecimal, FhirTypes.GeneralDecimal).as("valueDecimal"),
      orNull(valueCodeableConcept, FhirTypes.codeableConcept).as("valueCodeableConcept"),
      orNull(valueIdentifier, FhirTypes.identifier).as("valueIdentifier"),
      orNull(valueReference, FhirTypes.reference).as("valueReference"),
      orNull(subExtensions, ArrayType(FhirTypes.extension, containsNull = true)).as("extension")
    )
  }

  /** Emit a CodeableConcept extension iff the source text is present. */
  private def extCodeable(url: String, text: Column): Column =
    when(text.isNotNull && length(trim(text)) > 0,
      extStruct(
        url = lit(url),
        valueCodeableConcept = textOnlyCodeable(text)
      )
    ).otherwise(emptyExt)

  /** Emit an Identifier extension iff the value is present. */
  private def extIdentifier(url: String, system: String, value: Column): Column =
    when(value.isNotNull && length(trim(value)) > 0,
      extStruct(
        url = lit(url),
        valueIdentifier = FhirColumns.identifier(system = lit(system), value = value)
      )
    ).otherwise(emptyExt)

  /** Emit a boolean extension iff the boolean is non-null. */
  private def extBoolean(url: String, value: Column): Column =
    when(value.isNotNull, extStruct(url = lit(url), valueBoolean = value)).otherwise(emptyExt)

  /** Emit a string extension iff the value is present. */
  private def extString(url: String, value: Column): Column =
    when(value.isNotNull && length(trim(value)) > 0,
      extStruct(url = lit(url), valueString = value)
    ).otherwise(emptyExt)

  /** Emit a positiveInt extension iff the value is non-null and > 0. */
  private def extPositiveInt(url: String, value: Column): Column =
    when(value.isNotNull && value > 0,
      extStruct(url = lit(url), valuePositiveInt = value)
    ).otherwise(emptyExt)

  // ----- complex extensions (nested sub-extensions) --------------------------

  /**
   * A typed all-NULL leaf sub-extension (matches [[FhirTypes.extension]]). Used
   * as the "drop me" sentinel inside the nested `extension[]` array; the
   * surrounding `filter(..., url IS NOT NULL)` removes it. Built as a typed-null
   * cast so its struct schema is identical to the populated leaves (an untyped
   * `lit(null)` would be NullType and corrupt the array element type).
   */
  private def emptyLeafExt: Column = lit(null).cast(FhirTypes.extension)

  /** A leaf sub-extension (matches FhirTypes.extension) carrying a string. */
  private def subExtString(url: String, value: Column): Column =
    FhirColumns.extension(url = url, valueString = value)

  /** A leaf sub-extension carrying a text-only CodeableConcept. */
  private def subExtCodeable(url: String, text: Column): Column =
    FhirColumns.extension(url = url, valueCodeableConcept = textOnlyCodeable(text))

  /**
   * travel-context complex extension: sub-extensions city/state/country.
   * Suppressed (url NULL) when all three travel fields are absent.
   */
  private def travelContextExt: Column = {
    val city    = c("City_of_Travel")
    val state   = c("State_of_Travel")
    val country = c("Country_of_Travel")
    val anyPresent =
      city.isNotNull || state.isNotNull || country.isNotNull
    val subs = filter(
      array(
        subExtStringIf("city", city),
        subExtStringIf("state", state),
        subExtStringIf("country", country)
      ),
      x => x.getField("url").isNotNull
    )
    when(anyPresent, extStruct(url = lit(ExtTravelContext), subExtensions = subs))
      .otherwise(emptyExt)
  }

  /** Leaf sub-extension carrying a string, or an all-null leaf when absent. */
  private def subExtStringIf(url: String, value: Column): Column =
    when(value.isNotNull && length(trim(value)) > 0, subExtString(url, value))
      .otherwise(emptyLeafExt)

  /**
   * third-party-recipient extension: emitted only when
   * Third_Party_Payment_Recipient_Indicator = Yes and a name is present.
   * Resolved as a bare-display Reference (no identifier available).
   */
  private def thirdPartyRecipientExt: Column = {
    val indicator = upper(coalesce(c("Third_Party_Payment_Recipient_Indicator"), lit("")))
    val name      = c(ColThirdPartyName)
    val ref = struct(
      lit(null).cast(StringType).as("reference"),
      lit("Organization").as("type"),
      FhirColumns.referenceIdentifier(lit(null).cast(StringType), lit(null).cast(StringType)).as("identifier"),
      name.as("display")
    )
    when(indicator === lit("YES") && name.isNotNull && length(trim(name)) > 0,
      extStruct(url = lit(ExtThirdPartyRecipient), valueReference = ref)
    ).otherwise(emptyExt)
  }

  /**
   * associated-product[seq] complex extension (seq in 1..5). Sub-extensions:
   * indicator, type, therapeuticArea, name, ndc, pdi. Suppressed when
   * Related_Product_Indicator = No or the whole product slot is empty.
   */
  private def associatedProductExt(seq: Int): Column = {
    val indicator      = c(s"Covered_or_Noncovered_Indicator_$seq")
    val drugDevType    = c(s"Indicate_Drug_or_Biological_or_Device_or_Medical_Supply_$seq")
    val therapeutic    = c(s"Product_Category_or_Therapeutic_Area_$seq")
    val name           = c(s"Name_of_Drug_or_Biological_or_Device_or_Medical_Supply_$seq")
    val ndc            = c(s"Associated_Drug_or_Biological_NDC_$seq")
    val pdi            = c(s"Associated_Device_or_Medical_Supply_PDI_$seq")
    val relatedNo      = upper(coalesce(c("Related_Product_Indicator"), lit(""))) === lit("NO")
    val anyPresent =
      indicator.isNotNull || drugDevType.isNotNull || therapeutic.isNotNull ||
        name.isNotNull || ndc.isNotNull || pdi.isNotNull

    val subs = filter(
      array(
        subExtStringIf("indicator", indicator),
        subExtCodeableIf("type", drugDevType),
        subExtStringIf("therapeuticArea", therapeutic),
        subExtStringIf("name", name),
        subExtStringIf("ndc", ndc),
        subExtStringIf("pdi", pdi)
      ),
      x => x.getField("url").isNotNull
    )

    when(!relatedNo && anyPresent,
      extStruct(url = lit(ExtAssociatedProduct), subExtensions = subs)
    ).otherwise(emptyExt)
  }

  /** Leaf sub-extension carrying a CodeableConcept, or all-null leaf when absent. */
  private def subExtCodeableIf(url: String, text: Column): Column =
    when(text.isNotNull && length(trim(text)) > 0, subExtCodeable(url, text))
      .otherwise(emptyLeafExt)

  // ---------------------------------------------------------------------------
  // Small shared atoms
  // ---------------------------------------------------------------------------

  /** A fully-typed all-NULL Reference (request/response/payment/payee). */
  private def nullReference: Column =
    lit(null).cast(FhirTypes.reference)

  /** Map a CMS "Yes"/"No" string to a Boolean (NULL preserved). */
  private def yesNoToBool(col: Column): Column =
    when(col.isNull, lit(null).cast(BooleanType))
      .when(upper(trim(col)) === lit("YES"), lit(true))
      .when(upper(trim(col)) === lit("NO"), lit(false))
      .otherwise(lit(null).cast(BooleanType))

  // ===========================================================================
  // Manufacturer / GPO Organization side-effect (doc §"Manufacturer Organization
  // rows"). Projects the DISTINCT manufacturer set from a Bronze micro-batch
  // into rows matching Schema.OrganizationCreateTableDdl, ready to MERGE into
  // silver.fhir_organization.
  // ===========================================================================

  /**
   * Build the staged manufacturer Organization rows from a Bronze micro-batch.
   * Mirrors the doc's `manufacturers` CTE (DISTINCT on manufacturer id, taking
   * FIRST name/state/country and MAX publication date) + the `staged`
   * projection. Output column set == the silver.fhir_organization DDL.
   */
  def manufacturerOrganizations(microBatch: DataFrame): DataFrame = {
    val mfgId      = "Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_ID"
    val mfgName    = "Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_Name"
    val mfgState   = "Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_State"
    val mfgCountry = "Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_Country"

    val grouped = microBatch
      .filter(col(mfgId).isNotNull)
      .groupBy(col(mfgId).as("mfg_id"))
      .agg(
        first(col(mfgName),    ignoreNulls = true).as("mfg_name"),
        first(col(mfgState),   ignoreNulls = true).as("mfg_state"),
        first(col(mfgCountry), ignoreNulls = true).as("mfg_country"),
        max(col("Payment_Publication_Date").cast(TimestampType)).as("last_seen")
      )

    grouped.select(
      concat(lit("op-mfg-"), col("mfg_id")).as("id"),
      FhirColumns.resourceMeta(
        versionId   = lit(null).cast(StringType),
        lastUpdated = col("last_seen"),
        source      = lit(Schema.SourceLineage),
        profile     = array(lit(Schema.OrganizationProfileUrl))
      ).as("meta"),
      array(
        FhirColumns.identifier(system = lit(SysOpManufacturerId), value = col("mfg_id"), use = "official")
      ).as("identifier"),
      lit(true).as("active"),
      array(
        FhirColumns.codeableConceptOf(
          array(
            FhirColumns.coding(
              system  = lit(SysOrgType),
              code    = lit("prov"),
              display = lit("Healthcare Provider"),
              userSelected = lit(false)
            )
          ),
          text = lit("Applicable Manufacturer or GPO (CMS Sunshine Act reporting entity)")
        )
      ).as("type"),
      col("mfg_name").as("name"),
      lit(null).cast(ArrayType(StringType)).as("alias"),
      lit(null).cast(FhirTypes.contactPointArray).as("telecom"),
      array(
        FhirColumns.address(
          line       = lit(null).cast(ArrayType(StringType)),
          city       = lit(null).cast(StringType),
          state      = col("mfg_state"),
          postalCode = lit(null).cast(StringType),
          country    = col("mfg_country"),
          use        = "work",
          addrType   = "postal"
        )
      ).as("address"),
      lit(null).cast(FhirTypes.reference).as("partOf"),
      lit(null).cast(OrganizationContactArray).as("contact"),
      lit(null).cast(FhirTypes.referenceArray).as("endpoint"),
      current_timestamp().as("_silver_ingest_ts"),
      lit(Schema.SourceLineage).as("_src_bronze_table"),
      col("last_seen").as("_src_event_ts"),
      lit("op-manufacturer").as("_src_dataset_ver"),
      sha2(concat_ws("|",
        col("mfg_id"),
        coalesce(col("mfg_name"), lit("")),
        coalesce(col("mfg_state"), lit("")),
        coalesce(col("mfg_country"), lit(""))
      ), 256).as("_hash_natural_key"),
      lit(false).as("_is_deleted")
    )
  }

  /** The Organization.contact[] element type (matches the DDL) for typed NULLs. */
  private lazy val OrganizationContactArray: ArrayType = ArrayType(
    StructType(Seq(
      StructField("purpose", FhirTypes.codeableConcept),
      StructField("name", StructType(Seq(
        StructField("use", StringType),
        StructField("text", StringType),
        StructField("family", StringType),
        StructField("given", ArrayType(StringType)),
        StructField("prefix", ArrayType(StringType)),
        StructField("suffix", ArrayType(StringType)),
        StructField("period", FhirTypes.period)
      ))),
      StructField("telecom", FhirTypes.contactPointArray),
      StructField("address", FhirTypes.address)
    )),
    containsNull = true
  )

  /** The full silver.fhir_organization column order (for MERGE column lists). */
  val OrganizationColumns: Seq[String] = Seq(
    "id", "meta", "identifier", "active", "type", "name", "alias", "telecom",
    "address", "partOf", "contact", "endpoint",
    "_silver_ingest_ts", "_src_bronze_table", "_src_event_ts",
    "_src_dataset_ver", "_hash_natural_key", "_is_deleted"
  )
}

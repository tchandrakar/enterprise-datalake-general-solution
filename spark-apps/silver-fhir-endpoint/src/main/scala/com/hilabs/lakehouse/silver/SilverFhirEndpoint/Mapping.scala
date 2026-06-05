package com.hilabs.lakehouse.silver.SilverFhirEndpoint

import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{StringType, TimestampType}
import org.apache.spark.sql.{Column, DataFrame}

import com.hilabs.lakehouse.common.EnvelopeColumns
import com.hilabs.lakehouse.common.fhir.FhirColumns._

/**
 * Bronze (`bronze.nppes_endpoint`) -> FHIR R4 / US Core `Endpoint` column map.
 *
 * Faithful to `docs/03-fhir-silver-1-nppes-to-fhir.md`
 * §"silver.fhir_endpoint" — the "NPPES -> FHIR mapping (Endpoint)" table and the
 * always-set rules. One FHIR Endpoint row per `nppes_endpoint` Bronze row (1:1).
 *
 * Bronze columns (sanitised to snake_case by the bronze-ingestor SchemaLoader,
 * all StringType): npi, endpoint_type, endpoint_type_description, endpoint,
 * affiliation, endpoint_description, affiliation_legal_business_name, use_code,
 * use_description, other_use_description, content_type, content_description,
 * other_content_description, affiliation_address_line_one,
 * affiliation_address_line_two, affiliation_address_city,
 * affiliation_address_state, affiliation_address_country,
 * affiliation_address_postal_code  (19 columns) + the bronze envelope.
 *
 * The output of [[project]] is a DataFrame whose schema matches
 * [[Schema.sparkSchema]] (the 17 Endpoint payload columns + the 6 silver
 * envelope columns), ready to validate + MERGE.
 */
object Mapping {

  // ---------------------------------------------------------------------------
  // Bronze column-name constants (sanitised snake_case — see SchemaLoader).
  // ---------------------------------------------------------------------------
  object B {
    val Npi                          = "npi"
    val EndpointType                 = "endpoint_type"
    val EndpointTypeDescription      = "endpoint_type_description"
    val Endpoint                     = "endpoint"
    val Affiliation                  = "affiliation"
    val EndpointDescription          = "endpoint_description"
    val AffiliationLegalBusinessName = "affiliation_legal_business_name"
    val UseCode                      = "use_code"
    val UseDescription               = "use_description"
    val OtherUseDescription          = "other_use_description"
    val ContentType                  = "content_type"
    val ContentDescription           = "content_description"
    val OtherContentDescription      = "other_content_description"
    val AffiliationAddressLineOne     = "affiliation_address_line_one"
    val AffiliationAddressLineTwo     = "affiliation_address_line_two"
    val AffiliationAddressCity        = "affiliation_address_city"
    val AffiliationAddressState       = "affiliation_address_state"
    val AffiliationAddressCountry     = "affiliation_address_country"
    val AffiliationAddressPostalCode  = "affiliation_address_postal_code"
  }

  // ---------------------------------------------------------------------------
  // Coding / extension systems used by the Endpoint mapping.
  // ---------------------------------------------------------------------------
  /** FHIR endpoint-connection-type CodeSystem. */
  val EndpointConnectionTypeSystem =
    "http://terminology.hl7.org/CodeSystem/endpoint-connection-type"

  /** IHE content-type OID used for `payloadType.coding[0].system`. */
  val IheContentTypeSystem = "urn:oid:1.3.6.1.4.1.19376.1.2.3"

  /** Extension URL base for the datalake-minted Endpoint extensions. */
  private val ExtBase = "http://hilabs.com/fhir/StructureDefinition/nppes-endpoint"
  object ExtUrl {
    val RawEndpointType        = s"$ExtBase-raw-endpoint-type"
    val Affiliated             = s"$ExtBase-affiliated"
    val EndpointDescription    = s"$ExtBase-endpoint-description"
    val UseCode                = s"$ExtBase-use-code"
    val UseDescription         = s"$ExtBase-use-description"
    val OtherUseDescription    = s"$ExtBase-other-use-description"
    val OtherContentDescription = s"$ExtBase-other-content-description"
    val AffiliationAddress     = s"$ExtBase-affiliation-address"
  }

  // ---------------------------------------------------------------------------
  // Small reusable expression atoms
  // ---------------------------------------------------------------------------

  /** Trim-to-NULL: blank / whitespace-only Bronze strings become typed NULL. */
  private def n(colName: String): Column = {
    val c = trim(col(colName))
    when(c === lit(""), lit(null).cast(StringType)).otherwise(c)
  }

  /** Upper-cased, trimmed, blank->NULL view of a code column. */
  private def code(colName: String): Column = upper(n(colName))

  /** Y/N (any case) -> Boolean; NULL/other -> NULL. */
  private def yesNo(colName: String): Column = {
    val u = code(colName)
    when(u === lit("Y"), lit(true))
      .when(u === lit("N"), lit(false))
      .otherwise(lit(null).cast("boolean"))
  }

  // ---------------------------------------------------------------------------
  // id + deterministic per-NPI sequence
  // ---------------------------------------------------------------------------

  /**
   * `nppes_endpoint` is documented 1:1 but does not carry an explicit per-row
   * sequence and an NPI can publish multiple endpoints. We derive a stable
   * `seq` within each NPI from a deterministic hash of the natural key
   * (endpoint URL + endpoint type), mirroring the Location resource's
   * `(NPI, row_hash)` ordering rule. This keeps `id` idempotent across re-runs
   * of the same Bronze snapshot (the same row always hashes to the same seq
   * ordinal) without a non-deterministic `monotonically_increasing_id`.
   */
  private def seqColumn: Column = {
    // row_hash over the business-key tuple; ordered within NPI -> dense 0-based seq.
    val rowHash = sha2(
      concat_ws("||",
        coalesce(n(B.Endpoint), lit("")),
        coalesce(code(B.EndpointType), lit(""))
      ),
      256
    )
    val w = org.apache.spark.sql.expressions.Window
      .partitionBy(n(B.Npi))
      .orderBy(rowHash, n(B.Endpoint))
    (row_number().over(w) - lit(1))
  }

  /** `id = nppes-ep-<NPI>-<seq>`. */
  private def idColumn(seq: Column): Column =
    concat(lit("nppes-ep-"), coalesce(n(B.Npi), lit("UNKNOWN")), lit("-"), seq.cast(StringType))

  // ---------------------------------------------------------------------------
  // connectionType
  // ---------------------------------------------------------------------------

  /**
   * Map NPPES `Endpoint Type` -> FHIR `endpoint-connection-type` code:
   *   DIRECT  -> direct-project
   *   SOAP    -> hl7-fhir-msg
   *   FHIR    -> hl7-fhir-rest
   *   REST    -> hl7-fhir-rest
   *   CONNECT -> ihe-xcpd
   * Raw NPPES code is preserved on a nested extension; description -> display.
   */
  private def connectionTypeCode: Column = {
    val t = code(B.EndpointType)
    when(t === lit("DIRECT"), lit("direct-project"))
      .when(t === lit("SOAP"), lit("hl7-fhir-msg"))
      .when(t === lit("FHIR"), lit("hl7-fhir-rest"))
      .when(t === lit("REST"), lit("hl7-fhir-rest"))
      .when(t === lit("CONNECT"), lit("ihe-xcpd"))
      .otherwise(lit(null).cast(StringType))
  }

  /**
   * `connectionType` Coding. The raw NPPES endpoint type is preserved at
   * `connectionType.extension[.../raw-endpoint-type].valueString` per the doc —
   * but the canonical [[FhirColumns.coding]] struct has no `extension` slot, so
   * we instead stash the raw type on the resource-root `extension[]` (see
   * [[extensions]]) AND keep it on the coding's `version` slot is NOT used.
   * The Coding therefore carries system+code+display only; raw type is never
   * lost (it rides on the root extension `raw-endpoint-type`).
   */
  private def connectionType: Column =
    coding(
      system  = lit(EndpointConnectionTypeSystem),
      code    = connectionTypeCode,
      display = n(B.EndpointTypeDescription)
    )

  // ---------------------------------------------------------------------------
  // status (from Use Code, with deactivation override applied in project())
  // ---------------------------------------------------------------------------

  /**
   * Base status from `Use Code`: HOME|WORK|DIR|PUB|NULL -> active. The
   * deactivation override (-> `off`) is applied in [[project]] once the
   * tombstone flag is known. Per the doc, all recognised use codes map to
   * `active`; unrecognised codes also default `active` (the endpoint is live
   * unless deactivated).
   */
  private def baseStatus: Column = lit("active")

  // ---------------------------------------------------------------------------
  // identifier[] — NPI
  // ---------------------------------------------------------------------------

  private def identifiers: Column =
    array(
      identifier(
        system = IdentifierSystems.UsNpi,
        value  = n(B.Npi),
        use    = "official"
      )
    )

  // ---------------------------------------------------------------------------
  // managingOrganization
  // ---------------------------------------------------------------------------

  /**
   * `managingOrganization.reference = 'Organization/<NPI>'` and
   * `.identifier = {system: us-npi, value: NPI}`; `.display` = affiliation LBN.
   *
   * TODO(cross-ref): the doc allows `Practitioner/<NPI>` when the affiliated NPI
   * is an Entity-Type-1 (individual). `nppes_endpoint` does NOT carry the entity
   * type, so resolving Org-vs-Practitioner requires a join against
   * `bronze.nppes_npi.Entity Type Code`. That join is a separate cross-resource
   * concern (and `nppes_npi` is the anchor of the Organization/Practitioner
   * streams, not this one). We default to `Organization/<NPI>` — the doc's
   * stated default (line: "drives managingOrganization.reference =
   * 'Organization/<NPI>' (or Practitioner/<NPI> if Type 1)") and the dominant
   * case for published endpoints. A downstream gold step may repoint the small
   * Type-1 minority once the practitioner set is resolved.
   */
  private def managingOrganization: Column =
    reference(
      resourceType = "Organization",
      id           = n(B.Npi),
      idSystem     = IdentifierSystems.UsNpi,
      display      = n(B.AffiliationLegalBusinessName)
    )

  // ---------------------------------------------------------------------------
  // payloadType[] + payloadMimeType[]
  // ---------------------------------------------------------------------------

  /**
   * `payloadType[0]` carries the raw NPPES `Content Type` as the coding code
   * (system = IHE content-type OID), `Content Description` as the text, and the
   * `Other Content Description` as a nested extension is dropped onto the
   * resource-root extension array (see [[extensions]]) since the canonical
   * CodeableConcept struct has no extension slot.
   */
  private def payloadType: Column = {
    val cc = codeableConceptOf(
      codingArray = array(
        coding(
          system  = lit(IheContentTypeSystem),
          code    = code(B.ContentType),
          display = n(B.ContentDescription)
        )
      ),
      text = n(B.ContentDescription)
    )
    // Drop the element entirely when there is no content type at all. Both
    // branches are cast to the canonical payloadType array type so the
    // when/otherwise unifies on an identical DataType (no nullability-coercion
    // surprises from the literal IHE system on the coding).
    val ptType = Schema.sparkSchema("payloadType").dataType
    when(code(B.ContentType).isNull && n(B.ContentDescription).isNull,
      lit(null).cast(ptType))
      .otherwise(array(cc).cast(ptType))
  }

  /**
   * `payloadMimeType` derived from the content type per the doc:
   *   CCDA / C-CDA / CDA -> ['application/xml','text/xml']
   *   FHIR               -> ['application/fhir+json','application/fhir+xml']
   *   otherwise          -> NULL (unset)
   */
  private def payloadMimeType: Column = {
    val ct = code(B.ContentType)
    val isCcda = ct.contains("CCDA") || ct.contains("C-CDA") || ct.contains("CDA")
    val isFhir = ct.contains("FHIR")
    // Cast every branch to array<string> so when/otherwise unifies on one type.
    when(coalesce(isCcda, lit(false)),
        array(lit("application/xml"), lit("text/xml")).cast("array<string>"))
      .when(coalesce(isFhir, lit(false)),
        array(lit("application/fhir+json"), lit("application/fhir+xml")).cast("array<string>"))
      .otherwise(lit(null).cast("array<string>"))
  }

  // ---------------------------------------------------------------------------
  // extension[] — every NPPES column not otherwise persisted is stashed here so
  // nothing is silently dropped (the doc's "round-trippable" invariant).
  // ---------------------------------------------------------------------------

  private def extensions: Column = {
    val exts = Seq(
      // raw NPPES endpoint type code (the connectionType Coding can't hold it).
      extension(url = ExtUrl.RawEndpointType, valueString = code(B.EndpointType)),
      // affiliation Y/N flag.
      extension(url = ExtUrl.Affiliated, valueBoolean = yesNo(B.Affiliation)),
      // endpoint description (also used as name; kept here as fallback).
      extension(url = ExtUrl.EndpointDescription, valueString = n(B.EndpointDescription)),
      // use-code provenance.
      extension(url = ExtUrl.UseCode, valueString = code(B.UseCode)),
      extension(url = ExtUrl.UseDescription, valueString = n(B.UseDescription)),
      extension(url = ExtUrl.OtherUseDescription, valueString = n(B.OtherUseDescription)),
      // other content description (payloadType CC has no extension slot).
      extension(url = ExtUrl.OtherContentDescription, valueString = n(B.OtherContentDescription)),
      // affiliation postal address (Endpoint has no address struct beyond the URL).
      affiliationAddressExtension
    )
    // Drop extensions whose only populated value[x] is NULL so we never emit a
    // bare {url, all-null} element. We keep the affiliation-address extension
    // only when at least one of its lines is present (handled in its builder).
    filter(array(exts: _*), e => extensionHasValue(e))
  }

  /**
   * The affiliation address is modelled as a SINGLE leaf extension whose
   * `valueString` is a compact `line1|line2|city|state|country|postalCode`
   * join (the canonical leaf Extension has no nested `extension[]` slot, so the
   * per-field sub-extension shape in the doc is flattened into one delimited
   * string here). Null when every component is blank.
   */
  private def affiliationAddressExtension: Column = {
    val parts = concat_ws("|",
      coalesce(n(B.AffiliationAddressLineOne), lit("")),
      coalesce(n(B.AffiliationAddressLineTwo), lit("")),
      coalesce(n(B.AffiliationAddressCity), lit("")),
      coalesce(n(B.AffiliationAddressState), lit("")),
      coalesce(n(B.AffiliationAddressCountry), lit("")),
      coalesce(n(B.AffiliationAddressPostalCode), lit(""))
    )
    val anyPresent = coalesce(n(B.AffiliationAddressLineOne), lit(""))
      .notEqual("")
      .or(coalesce(n(B.AffiliationAddressCity), lit("")).notEqual(""))
      .or(coalesce(n(B.AffiliationAddressState), lit("")).notEqual(""))
      .or(coalesce(n(B.AffiliationAddressPostalCode), lit("")).notEqual(""))
    extension(
      url         = ExtUrl.AffiliationAddress,
      valueString = when(anyPresent, parts).otherwise(lit(null).cast(StringType))
    )
  }

  /** True iff the leaf extension carries at least one non-null value[x]. */
  private def extensionHasValue(e: Column): Column =
    e.getField("valueString").isNotNull ||
      e.getField("valueBoolean").isNotNull ||
      e.getField("valueInteger").isNotNull ||
      e.getField("valueDate").isNotNull ||
      e.getField("valueDateTime").isNotNull ||
      e.getField("valueDecimal").isNotNull ||
      e.getField("valueCodeableConcept").isNotNull ||
      e.getField("valueIdentifier").isNotNull ||
      e.getField("valueQuantity").isNotNull ||
      e.getField("valueMoney").isNotNull

  // ---------------------------------------------------------------------------
  // Top-level projection
  // ---------------------------------------------------------------------------

  /**
   * Project a `bronze.nppes_endpoint` micro-batch into the fully-formed
   * `fhir_endpoint` payload + silver-envelope DataFrame.
   *
   * @param bronze    the micro-batch from the Iceberg incremental stream. Must
   *                  carry the 19 sanitised Bronze columns + the bronze envelope
   *                  (`_src_event_ts`, `_src_dataset_ver`, ...).
   * @param srcBronzeTable  FQN of the Bronze source table (stamped on lineage).
   * @return DataFrame whose schema equals [[Schema.sparkSchema]] (DDL order).
   */
  def project(bronze: DataFrame, srcBronzeTable: String): DataFrame = {
    val seq      = seqColumn
    val id       = idColumn(seq)
    val srcEvTs  = srcEventTs(bronze)
    val datasetV = srcDatasetVer(bronze)

    // Deactivation/tombstone signal. nppes_endpoint carries no deactivation date
    // column of its own; the NPPES-record-level deactivation that the doc refers
    // to lives on `nppes_npi`. With only the endpoint Bronze row available, the
    // endpoint is considered live. We keep the plumbing so a future cross-join on
    // nppes_npi deactivation can flip this without reshaping the projection.
    // TODO(cross-ref): join bronze.nppes_npi to source `NPI Deactivation Date`
    // and set isDeleted=true / status='off' for deactivated affiliated NPIs.
    val isDeleted: Column = lit(false)
    val status: Column =
      when(isDeleted, lit("off")).otherwise(baseStatus)

    // `period.end` is set on deactivation; start is left null (NPPES gives no
    // endpoint activation date).
    val period: Column =
      periodDateTime(
        start = lit(null).cast(TimestampType),
        end   = when(isDeleted, srcEvTs).otherwise(lit(null).cast(TimestampType))
      )

    // ----- FHIR payload (17 cols) + the two bronze-envelope passthroughs the
    // shared addSilverEnvelope does not own + three hidden natural-key columns
    // that feed the envelope hash, then are dropped. -----
    val NkNpi  = "__nk_npi"
    val NkUrl  = "__nk_url"
    val NkType = "__nk_type"

    val withPayload = bronze.select(
      id.as("id"),
      initialMeta(lastUpdated = srcEvTs, source = lit(srcBronzeTable),
        profileUrl = Schema.UsCoreProfile).as("meta"),
      lit(null).cast(StringType).as("implicitRules"),
      lit(null).cast(StringType).as("language"),
      lit(null).cast(Schema.sparkSchema("text").dataType).as("text"),
      identifiers.as("identifier"),
      status.as("status"),
      connectionType.as("connectionType"),
      // name: prefer Endpoint Description, else the affiliation LBN.
      coalesce(n(B.EndpointDescription), n(B.AffiliationLegalBusinessName)).as("name"),
      managingOrganization.as("managingOrganization"),
      lit(null).cast(Schema.sparkSchema("contact").dataType).as("contact"),
      period.as("period"),
      payloadType.as("payloadType"),
      payloadMimeType.as("payloadMimeType"),
      n(B.Endpoint).as("address"),
      lit(null).cast("array<string>").as("header"),
      extensions.as("extension"),
      // bronze-envelope passthroughs the DDL keeps but addSilverEnvelope omits.
      srcEvTs.as(EnvelopeColumns.Bronze.SrcEventTs),
      datasetV.as(EnvelopeColumns.Bronze.SrcDatasetVer),
      // hidden natural-key components (NPI : URL : uppercased endpoint type),
      // matching the doc's fhir_endpoint key; consumed by addSilverEnvelope below.
      coalesce(n(B.Npi), lit("")).as(NkNpi),
      coalesce(n(B.Endpoint), lit("")).as(NkUrl),
      coalesce(code(B.EndpointType), lit("")).as(NkType)
    )

    // Standard silver envelope (adds _silver_ingest_ts, _src_bronze_table,
    // _hash_natural_key = sha256 over the three key cols, _is_deleted).
    val enveloped = EnvelopeColumns.addSilverEnvelope(
      withPayload,
      srcBronzeTable = srcBronzeTable,
      naturalKeyCols = Seq(NkNpi, NkUrl, NkType),
      isDeleted      = isDeleted
    )

    // Final projection in exact DDL/Schema order; drops the hidden key columns.
    enveloped.select(Schema.AllColumns.map(col): _*)
  }

  // ---------------------------------------------------------------------------
  // Bronze-envelope passthrough (the two envelope cols addSilverEnvelope omits).
  // Falls back to typed NULL / current ts when the column is absent (e.g. in a
  // unit test that synthesizes raw NPPES rows without an envelope).
  // ---------------------------------------------------------------------------

  private def srcEventTs(df: DataFrame): Column =
    if (df.columns.contains(EnvelopeColumns.Bronze.SrcEventTs))
      col(EnvelopeColumns.Bronze.SrcEventTs).cast(TimestampType)
    else current_timestamp()

  private def srcDatasetVer(df: DataFrame): Column =
    if (df.columns.contains(EnvelopeColumns.Bronze.SrcDatasetVer))
      col(EnvelopeColumns.Bronze.SrcDatasetVer).cast(StringType)
    else lit(null).cast(StringType)
}

package com.hilabs.lakehouse.common.fhir

import org.apache.spark.sql.Column
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{DataType, DateType, IntegerType, StringType, TimestampType}

/**
 * Spark `Column` builders that assemble the nested FHIR structs defined in
 * [[FhirTypes]] directly from Bronze columns, so a resource transform can write
 *
 * {{{
 *   import com.hilabs.lakehouse.common.fhir.FhirColumns._
 *   df.withColumn("identifier", array(
 *       identifier(system = lit("http://hl7.org/fhir/sid/us-npi"),
 *                  value  = col("NPI"),
 *                  use    = "official"),
 *       identifier(system = lit("urn:oid:2.16.840.1.113883.4.4"),
 *                  value  = col("EIN"),
 *                  typeCode = Some("EN"))))
 * }}}
 *
 * instead of hand-rolling 6-deep `named_struct(...)` expressions in every
 * mapper. Every builder produces a struct whose field names, order and Spark
 * types are byte-for-byte identical to the corresponding [[FhirTypes]] builder,
 * which is what lets the resulting `DataFrame` MERGE straight into the Iceberg
 * Silver tables without an implicit cast / `to_json` round-trip.
 *
 * Conventions:
 *   - Scalar leaf arguments are `Column` (so callers pass `col("X")`, `lit("Y")`
 *     or any expression). Discriminator codes that are nearly always literals
 *     in the mappers (`use`, `type.coding.code`, `system` on a Coding) are
 *     offered as `String` overloads that wrap in `lit(...)`; pass `null` and the
 *     field lands as a typed SQL NULL.
 *   - `null` arguments are coerced to the right typed `lit(null)` so the struct's
 *     schema never drifts (a bare `lit(null)` is `NullType`, which would make the
 *     enclosing struct non-mergeable). Use the `*OrNull` helpers below.
 *   - Builders never call `array(...)` for you (except the explicit `*Array`
 *     convenience wrappers) — the caller decides single vs collected, since many
 *     FHIR fields are 0..1 structs (Location.address, Organization.partOf) while
 *     others are 0..* (telecom, identifier).
 */
object FhirColumns {

  // ---------------------------------------------------------------------------
  // Null-coercion helpers: a bare `lit(null)` is NullType and corrupts the
  // enclosing struct's schema. These cast NULLs to the exact leaf type so the
  // assembled struct matches FhirTypes.* and stays Iceberg-mergeable.
  // ---------------------------------------------------------------------------

  private def orNull(c: Column, dt: DataType): Column =
    if (c == null) lit(null).cast(dt) else c

  private def str(c: Column): Column  = orNull(c, StringType)
  private def date(c: Column): Column = orNull(c, DateType)
  private def ts(c: Column): Column   = orNull(c, TimestampType)
  private def intg(c: Column): Column = orNull(c, IntegerType)

  /** Wrap a possibly-null `String` discriminator as a typed string `Column`. */
  private def litStr(s: String): Column =
    if (s == null) lit(null).cast(StringType) else lit(s)

  // ---------------------------------------------------------------------------
  // Coding / CodeableConcept
  // ---------------------------------------------------------------------------

  /**
   * Build a single FHIR `Coding` struct (matches [[FhirTypes.coding]]):
   * `STRUCT<system, version, code, display, userSelected>`.
   */
  def coding(
    system:       Column,
    code:         Column,
    display:      Column = null,
    version:      Column = null,
    userSelected: Column = null
  ): Column =
    struct(
      str(system).as("system"),
      str(version).as("version"),
      str(code).as("code"),
      str(display).as("display"),
      orNull(userSelected, org.apache.spark.sql.types.BooleanType).as("userSelected")
    )

  /** `String`-system/code convenience overload (the common literal case). */
  def coding(system: String, code: Column, display: Column): Column =
    coding(litStr(system), code, display)

  /**
   * Build a FHIR `CodeableConcept` (matches [[FhirTypes.codeableConcept]]):
   * `STRUCT<coding:ARRAY<Coding>, text>` from a single (system, code, display).
   */
  def codeableConcept(
    system:  Column,
    code:    Column,
    display: Column = null,
    text:    Column = null
  ): Column =
    struct(
      array(coding(system, code, display)).as("coding"),
      str(text).as("text")
    )

  /** `String`-system convenience overload. */
  def codeableConcept(system: String, code: Column, display: Column): Column =
    codeableConcept(litStr(system), code, display)

  /** A `CodeableConcept` from an already-built `ARRAY<Coding>` plus optional text. */
  def codeableConceptOf(codingArray: Column, text: Column = null): Column =
    struct(
      codingArray.as("coding"),
      str(text).as("text")
    )

  // ---------------------------------------------------------------------------
  // Period
  // ---------------------------------------------------------------------------

  /** `Period` with DATE bounds (matches [[FhirTypes.period]]). */
  def period(start: Column, end: Column = null): Column =
    struct(date(start).as("start"), date(end).as("end"))

  /** `Period` with TIMESTAMP bounds (matches [[FhirTypes.periodDateTime]]). */
  def periodDateTime(start: Column, end: Column = null): Column =
    struct(ts(start).as("start"), ts(end).as("end"))

  // ---------------------------------------------------------------------------
  // Reference
  // ---------------------------------------------------------------------------

  /**
   * Build a FHIR `Reference` (matches [[FhirTypes.reference]]):
   * `STRUCT<reference, type, identifier:STRUCT<system,value>, display>`.
   *
   * The convenience signature `reference(resourceType, id)` (per the task spec)
   * produces `reference = '<ResourceType>/<id>'` and fills
   * `identifier = {system: us-npi, value: <id>}` when `idSystem` is supplied,
   * which is the dominant Silver pattern (every NPI-keyed reference).
   */
  def reference(
    resourceType: String,
    id:           Column,
    idSystem:     Column = null,
    display:      Column = null
  ): Column = {
    val refStr =
      if (id == null) lit(null).cast(StringType)
      else concat(lit(s"$resourceType/"), id.cast(StringType))
    struct(
      refStr.as("reference"),
      litStr(resourceType).as("type"),
      referenceIdentifier(idSystem, id).as("identifier"),
      str(display).as("display")
    )
  }

  /**
   * Reference carrying only a logical identifier (no `Type/id` literal) — used
   * for `partOf` on Organization where NPPES gives a TIN but no parent NPI, so
   * `reference` is intentionally NULL and a downstream gold job resolves it.
   */
  def referenceByIdentifier(
    resourceType: String,
    idSystem:     Column,
    idValue:      Column,
    display:      Column = null
  ): Column =
    struct(
      lit(null).cast(StringType).as("reference"),
      litStr(resourceType).as("type"),
      referenceIdentifier(idSystem, idValue).as("identifier"),
      str(display).as("display")
    )

  /** The minimal `STRUCT<system, value>` that nests inside a Reference. */
  def referenceIdentifier(system: Column, value: Column): Column =
    struct(str(system).as("system"), str(value).as("value"))

  /** The lighter `Reference.assigner` shape `STRUCT<reference,type,display>`. */
  def assignerReference(
    reference: Column = null,
    refType:   Column = null,
    display:   Column = null
  ): Column =
    struct(
      str(reference).as("reference"),
      str(refType).as("type"),
      str(display).as("display")
    )

  // ---------------------------------------------------------------------------
  // Identifier
  // ---------------------------------------------------------------------------

  /**
   * Build a full FHIR `Identifier` (matches [[FhirTypes.identifier]]):
   * `STRUCT<use, type:CodeableConcept, system, value, period, assigner>`.
   *
   * `typeCode` (if given) becomes
   * `type.coding[0]={system: v2-0203, code: <typeCode>}` — the standard
   * `http://terminology.hl7.org/CodeSystem/v2-0203` table that NPPES EIN (`EN`),
   * Organization TIN (`TAX`) etc. map to.
   */
  def identifier(
    system:        Column,
    value:         Column,
    use:           String = null,
    typeCode:      Option[String] = None,
    typeText:      Column = null,
    periodStart:   Column = null,
    periodEnd:     Column = null,
    assignerDisplay: Column = null
  ): Column = {
    val typeStruct: Column = typeCode match {
      case Some(tc) =>
        codeableConcept(IdentifierSystems.V2_0203, lit(tc), display = null, text = typeText)
      case None if typeText != null =>
        struct(
          lit(null).cast(FhirTypes.codeableConcept("coding").dataType).as("coding"),
          str(typeText).as("text")
        )
      case None =>
        lit(null).cast(FhirTypes.codeableConcept)
    }
    struct(
      litStr(use).as("use"),
      typeStruct.as("type"),
      str(system).as("system"),
      str(value).as("value"),
      period(periodStart, periodEnd).as("period"),
      assignerReference(display = assignerDisplay).as("assigner")
    )
  }

  /** `String`-system overload — the common `identifier(system, value)` call. */
  def identifier(system: String, value: Column, use: String): Column =
    identifier(litStr(system), value, use = use)

  // ---------------------------------------------------------------------------
  // HumanName
  // ---------------------------------------------------------------------------

  /**
   * Build a FHIR `HumanName` (matches [[FhirTypes.humanName]]):
   * `STRUCT<use, text, family, given:ARRAY<STRING>, prefix:ARRAY<STRING>, suffix:ARRAY<STRING>, period>`.
   *
   * `given`, `prefix`, `suffix` accept already-built array `Column`s (use
   * [[arrayOfNonNull]] to drop NULL slots — NPPES leaves middle name / suffix
   * blank far more often than not, and FHIR arrays should omit absent slots
   * rather than carry NULLs).
   */
  def humanName(
    family:  Column,
    given:   Column = null,
    use:     String = null,
    prefix:  Column = null,
    suffix:  Column = null,
    text:    Column = null,
    periodStart: Column = null,
    periodEnd:   Column = null
  ): Column = {
    val strArr = org.apache.spark.sql.types.ArrayType(StringType)
    struct(
      litStr(use).as("use"),
      str(text).as("text"),
      str(family).as("family"),
      orNull(given,  strArr).as("given"),
      orNull(prefix, strArr).as("prefix"),
      orNull(suffix, strArr).as("suffix"),
      period(periodStart, periodEnd).as("period")
    )
  }

  // ---------------------------------------------------------------------------
  // ContactPoint (telecom)
  // ---------------------------------------------------------------------------

  /**
   * Build a FHIR `ContactPoint` (matches [[FhirTypes.contactPoint]]):
   * `STRUCT<system, value, use, rank, period>`.
   */
  def contactPoint(
    system: Column,
    value:  Column,
    use:    String = null,
    rank:   Column = null,
    periodStart: Column = null,
    periodEnd:   Column = null
  ): Column =
    struct(
      str(system).as("system"),
      str(value).as("value"),
      litStr(use).as("use"),
      intg(rank).as("rank"),
      period(periodStart, periodEnd).as("period")
    )

  /** `String`-system overload, e.g. `contactPoint("phone", col("Telephone Number"), "work", 1)`. */
  def contactPoint(system: String, value: Column, use: String, rank: Int): Column =
    contactPoint(litStr(system), value, use = use, rank = lit(rank))

  // ---------------------------------------------------------------------------
  // Address
  // ---------------------------------------------------------------------------

  /**
   * Build a FHIR `Address` (matches [[FhirTypes.address]]):
   * `STRUCT<use, type, text, line:ARRAY<STRING>, city, district, state, postalCode, country, period>`.
   *
   * Pass `line` as an array `Column` (use [[arrayOfNonNull]] for the typical
   * two-line NPPES address where line 2 is often blank).
   */
  def address(
    line:       Column,
    city:       Column = null,
    state:      Column = null,
    postalCode: Column = null,
    country:    Column = null,
    district:   Column = null,
    use:        String = null,
    addrType:   String = null,
    text:       Column = null,
    periodStart: Column = null,
    periodEnd:   Column = null
  ): Column = {
    val strArr = org.apache.spark.sql.types.ArrayType(StringType)
    struct(
      litStr(use).as("use"),
      litStr(addrType).as("type"),
      str(text).as("text"),
      orNull(line, strArr).as("line"),
      str(city).as("city"),
      str(district).as("district"),
      str(state).as("state"),
      str(postalCode).as("postalCode"),
      str(country).as("country"),
      period(periodStart, periodEnd).as("period")
    )
  }

  // ---------------------------------------------------------------------------
  // Extension (the flat, typed-value leaf — matches FhirTypes.extension)
  // ---------------------------------------------------------------------------

  /**
   * Build a leaf FHIR `Extension` with exactly one `value[x]` populated. Pass
   * the value through the matching named argument; the rest land as typed NULLs
   * so the struct schema matches [[FhirTypes.extension]] regardless of which
   * `value[x]` was used.
   */
  def extension(
    url:                  String,
    valueString:          Column = null,
    valueBoolean:         Column = null,
    valueInteger:         Column = null,
    valueDate:            Column = null,
    valueDateTime:        Column = null,
    valueDecimal:         Column = null,
    valueCodeableConcept: Column = null,
    valueIdentifier:      Column = null,
    valueQuantity:        Column = null,
    valueMoney:           Column = null
  ): Column =
    struct(
      lit(url).as("url"),
      str(valueString).as("valueString"),
      orNull(valueDecimal, FhirTypes.GeneralDecimal).as("valueDecimal"),
      orNull(valueBoolean, org.apache.spark.sql.types.BooleanType).as("valueBoolean"),
      intg(valueInteger).as("valueInteger"),
      date(valueDate).as("valueDate"),
      ts(valueDateTime).as("valueDateTime"),
      orNull(valueCodeableConcept, FhirTypes.codeableConcept).as("valueCodeableConcept"),
      orNull(valueIdentifier, FhirTypes.referenceIdentifier).as("valueIdentifier"),
      orNull(valueQuantity, FhirTypes.quantity).as("valueQuantity"),
      orNull(valueMoney, FhirTypes.money).as("valueMoney")
    )

  // ---------------------------------------------------------------------------
  // Meta (resource housekeeping struct — matches FhirTypes.resourceMeta)
  // ---------------------------------------------------------------------------

  /**
   * Build a resource `meta` for the INSERT path of a Silver MERGE. `versionId`
   * is `'1'` for first insert; `lastUpdated`/`source` come from the bronze
   * envelope; `profile` is the single US Core profile URL of the resource;
   * `security`/`tag` start NULL.
   */
  def resourceMeta(
    versionId:   Column,
    lastUpdated: Column,
    source:      Column,
    profile:     Column
  ): Column =
    struct(
      str(versionId).as("versionId"),
      ts(lastUpdated).as("lastUpdated"),
      str(source).as("source"),
      orNull(profile, org.apache.spark.sql.types.ArrayType(StringType)).as("profile"),
      lit(null).cast(org.apache.spark.sql.types.ArrayType(FhirTypes.coding)).as("security"),
      lit(null).cast(org.apache.spark.sql.types.ArrayType(FhirTypes.coding)).as("tag")
    )

  /** A first-version `meta` (`versionId='1'`) for a single-profile resource. */
  def initialMeta(lastUpdated: Column, source: Column, profileUrl: String): Column =
    resourceMeta(lit("1"), lastUpdated, source, array(lit(profileUrl)))

  // ---------------------------------------------------------------------------
  // Narrative (Resource.text — matches FhirTypes.narrative)
  // ---------------------------------------------------------------------------

  def narrative(status: Column, div: Column): Column =
    struct(str(status).as("status"), str(div).as("div"))

  // ---------------------------------------------------------------------------
  // Array helpers
  // ---------------------------------------------------------------------------

  /**
   * Build a `STRING` array from the given columns, dropping NULL elements. This
   * is the right helper for FHIR string arrays sourced from sparse NPPES slots
   * (given names, address lines, prefixes/suffixes) where absent values should
   * be omitted rather than carried as NULL elements.
   *
   * Implemented with `array` + `filter` so the result is still a single
   * column expression usable inside a larger struct.
   */
  def arrayOfNonNull(cols: Column*): Column =
    if (cols.isEmpty) array().cast(org.apache.spark.sql.types.ArrayType(StringType))
    else filter(array(cols.map(_.cast(StringType)): _*), x => x.isNotNull)

  /**
   * Collect the given struct-valued columns into an array, dropping any whose
   * discriminating key is NULL. Used to assemble e.g. `telecom[]` from a phone
   * column and a fax column where either may be absent: the empty ones are
   * dropped so we don't emit `ContactPoint` structs whose `value` is NULL.
   *
   * `keyField` names the sub-field that must be non-null for the element to be
   * kept (e.g. `"value"` for telecom, `"code"`-bearing structs for coding).
   */
  def collectNonNullStructs(keyField: String, structs: Column*): Column =
    if (structs.isEmpty) array()
    else filter(array(structs: _*), x => x.getField(keyField).isNotNull)

  // ---------------------------------------------------------------------------
  // Well-known Identifier.system URIs (kept here so mappers don't re-type them
  // and they stay consistent with docs/03-fhir-silver-INDEX.md).
  // ---------------------------------------------------------------------------

  object IdentifierSystems {
    val UsNpi: Column        = lit("http://hl7.org/fhir/sid/us-npi")
    val EinOid: Column       = lit("urn:oid:2.16.840.1.113883.4.4")
    val NuccTaxonomy: Column = lit("http://nucc.org/provider-taxonomy")
    val NuccTaxonomyGroup: Column = lit("http://nucc.org/provider-taxonomy-group")
    val V2_0203: Column      = lit("http://terminology.hl7.org/CodeSystem/v2-0203")

    // CMS / Open Payments minted systems (see INDEX §"Custom Identifier.system URIs")
    val PacId: Column            = lit("http://cms.gov/identifiers/pac-id")
    val EnrollmentId: Column     = lit("http://cms.gov/identifiers/enrollment-id")
    val GroupPacId: Column       = lit("http://cms.gov/identifiers/group-pac-id")
    val Ccn: Column              = lit("http://cms.gov/identifiers/ccn")
    val OpProfileId: Column      = lit("http://cms.gov/identifiers/op-profile-id")
    val OpManufacturerId: Column = lit("http://cms.gov/identifiers/op-manufacturer-id")
    val SunshineRecordId: Column = lit("http://cms.gov/sunshine-act/record-id")
  }

  /** US Core profile URLs, keyed for the `meta.profile[0]` assignment per resource. */
  object UsCoreProfiles {
    private val base = "http://hl7.org/fhir/us/core/StructureDefinition/"
    val Practitioner       = base + "us-core-practitioner"
    val Organization       = base + "us-core-organization"
    val Location           = base + "us-core-location"
    val PractitionerRole   = base + "us-core-practitionerrole"
    val Endpoint           = base + "us-core-endpoint"
    val HealthcareService  = base + "us-core-healthcareservice"
  }
}

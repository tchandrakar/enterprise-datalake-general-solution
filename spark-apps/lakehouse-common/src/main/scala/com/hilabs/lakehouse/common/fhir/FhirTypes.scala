package com.hilabs.lakehouse.common.fhir

import org.apache.spark.sql.types._

/**
 * Canonical Spark `StructType` builders for the FHIR R4 complex datatypes used
 * across the Silver layer. Every Silver resource schema (Practitioner,
 * Organization, Location, PractitionerRole, Endpoint, HealthcareService,
 * PaymentNotice) is composed from these building blocks so the nested struct
 * shapes stay byte-for-byte identical to the Iceberg DDL in
 * `docs/03-fhir-silver-{1,2,3}-*.md`.
 *
 * Type mapping (FHIR primitive -> Iceberg/Spark), per the authoritative docs:
 *   - `string`, `code`, `uri`, `id`, `markdown`     -> StringType
 *   - `boolean`                                     -> BooleanType
 *   - `integer`, `positiveInt`, `unsignedInt`       -> IntegerType
 *   - `date`                                        -> DateType
 *   - `dateTime`, `instant`                         -> TimestampType
 *   - `decimal` (general / Quantity / Extension)    -> DECIMAL(18,6)
 *   - `Money.value`                                 -> DECIMAL(18,2)
 *   - `base64Binary`                                -> BinaryType
 *
 * Each datatype is exposed as a `def` returning a `DataType` (a `StructType`,
 * which is itself a `DataType`). They are `def`s rather than `val`s so the
 * resource-schema authors can call them inline when assembling
 * `StructField(...)` lists; the construction cost is negligible and avoids any
 * accidental cross-thread mutation of shared schema instances.
 *
 * NOTE: these schemas are intentionally *nullable everywhere*. FHIR cardinality
 * (1..1 vs 0..1) is enforced by `FhirValidation`, not by the storage schema -
 * Silver must be able to land partially-populated rows and route the invalid
 * ones to the dead-letter table rather than failing the whole micro-batch.
 */
object FhirTypes {

  // ---------------------------------------------------------------------------
  // Shared decimal precisions (centralised so Money vs general decimal never
  // drift apart across resource schemas).
  // ---------------------------------------------------------------------------

  /** General-purpose FHIR `decimal` precision (Quantity.value, Extension.valueDecimal). */
  val GeneralDecimal: DecimalType = DataTypes.createDecimalType(18, 6)

  /** `Money.value` precision (currency amounts) - 2 fractional digits. */
  val MoneyDecimal: DecimalType = DataTypes.createDecimalType(18, 2)

  /** Geographic precision for `Location.position` longitude/latitude/altitude. */
  val GeoDecimal: DecimalType = GeneralDecimal

  // ---------------------------------------------------------------------------
  // Primitive helpers (small struct fragments reused inside the datatypes)
  // ---------------------------------------------------------------------------

  private def field(name: String, dt: DataType): StructField =
    StructField(name, dt, nullable = true)

  private def struct(fields: StructField*): StructType = StructType(fields)

  // ---------------------------------------------------------------------------
  // Coding / CodeableConcept
  // ---------------------------------------------------------------------------

  /**
   * FHIR `Coding`:
   * {{{
   * STRUCT<system:STRING, version:STRING, code:STRING, display:STRING, userSelected:BOOLEAN>
   * }}}
   */
  def coding: StructType = struct(
    field("system",       StringType),
    field("version",      StringType),
    field("code",         StringType),
    field("display",      StringType),
    field("userSelected", BooleanType)
  )

  /**
   * FHIR `CodeableConcept`:
   * {{{
   * STRUCT<coding:ARRAY<Coding>, text:STRING>
   * }}}
   */
  def codeableConcept: StructType = struct(
    field("coding", ArrayType(coding, containsNull = true)),
    field("text",   StringType)
  )

  // ---------------------------------------------------------------------------
  // Period (two arities)
  // ---------------------------------------------------------------------------

  /**
   * FHIR `Period` with DATE bounds - the common case (Identifier.period,
   * HumanName.period, Address.period, telecom.period, qualification.period).
   * {{{
   * STRUCT<start:DATE, end:DATE>
   * }}}
   */
  def period: StructType = struct(
    field("start", DateType),
    field("end",   DateType)
  )

  /**
   * FHIR `Period` with TIMESTAMP (dateTime) bounds - used where the docs model
   * the period as `STRUCT<start:TIMESTAMP,end:TIMESTAMP>`
   * (PractitionerRole.period, Endpoint.period, notAvailable.during).
   */
  def periodDateTime: StructType = struct(
    field("start", TimestampType),
    field("end",   TimestampType)
  )

  // ---------------------------------------------------------------------------
  // Reference (the rich, identifier-bearing variant used everywhere in Silver)
  // ---------------------------------------------------------------------------

  /**
   * A minimal `Identifier` used *inside* a Reference (`Reference.identifier`):
   * {{{
   * STRUCT<system:STRING, value:STRING>
   * }}}
   * (Full Identifier - with use/type/period/assigner - is `identifier` below.)
   */
  def referenceIdentifier: StructType = struct(
    field("system", StringType),
    field("value",  StringType)
  )

  /**
   * FHIR `Reference` as modelled in Silver:
   * {{{
   * STRUCT<reference:STRING, type:STRING, identifier:STRUCT<system:STRING,value:STRING>, display:STRING>
   * }}}
   */
  def reference: StructType = struct(
    field("reference",  StringType),
    field("type",       StringType),
    field("identifier", referenceIdentifier),
    field("display",    StringType)
  )

  /**
   * The lighter `Reference` shape used for `Reference.assigner` on an
   * Identifier (no nested identifier, per the DDL):
   * {{{
   * STRUCT<reference:STRING, type:STRING, display:STRING>
   * }}}
   */
  def assignerReference: StructType = struct(
    field("reference", StringType),
    field("type",      StringType),
    field("display",   StringType)
  )

  // ---------------------------------------------------------------------------
  // Identifier
  // ---------------------------------------------------------------------------

  /**
   * FHIR `Identifier`:
   * {{{
   * STRUCT<
   *   use:STRING,
   *   type:CodeableConcept,
   *   system:STRING,
   *   value:STRING,
   *   period:STRUCT<start:DATE,end:DATE>,
   *   assigner:STRUCT<reference:STRING,type:STRING,display:STRING>
   * >
   * }}}
   */
  def identifier: StructType = struct(
    field("use",      StringType),
    field("type",     codeableConcept),
    field("system",   StringType),
    field("value",    StringType),
    field("period",   period),
    field("assigner", assignerReference)
  )

  /** `ARRAY<Identifier>` - the most common shape on a resource root. */
  def identifierArray: ArrayType = ArrayType(identifier, containsNull = true)

  // ---------------------------------------------------------------------------
  // HumanName
  // ---------------------------------------------------------------------------

  /**
   * FHIR `HumanName`:
   * {{{
   * STRUCT<
   *   use:STRING, text:STRING, family:STRING,
   *   given:ARRAY<STRING>, prefix:ARRAY<STRING>, suffix:ARRAY<STRING>,
   *   period:STRUCT<start:DATE,end:DATE>
   * >
   * }}}
   */
  def humanName: StructType = struct(
    field("use",    StringType),
    field("text",   StringType),
    field("family", StringType),
    field("given",  ArrayType(StringType, containsNull = true)),
    field("prefix", ArrayType(StringType, containsNull = true)),
    field("suffix", ArrayType(StringType, containsNull = true)),
    field("period", period)
  )

  // ---------------------------------------------------------------------------
  // ContactPoint
  // ---------------------------------------------------------------------------

  /**
   * FHIR `ContactPoint` (telecom):
   * {{{
   * STRUCT<system:STRING, value:STRING, use:STRING, rank:INT, period:STRUCT<start:DATE,end:DATE>>
   * }}}
   */
  def contactPoint: StructType = struct(
    field("system", StringType),
    field("value",  StringType),
    field("use",    StringType),
    field("rank",   IntegerType),
    field("period", period)
  )

  /** `ARRAY<ContactPoint>` - the `telecom`/`contact` shape. */
  def contactPointArray: ArrayType = ArrayType(contactPoint, containsNull = true)

  // ---------------------------------------------------------------------------
  // Address
  // ---------------------------------------------------------------------------

  /**
   * FHIR `Address`:
   * {{{
   * STRUCT<
   *   use:STRING, type:STRING, text:STRING,
   *   line:ARRAY<STRING>, city:STRING, district:STRING, state:STRING,
   *   postalCode:STRING, country:STRING,
   *   period:STRUCT<start:DATE,end:DATE>
   * >
   * }}}
   */
  def address: StructType = struct(
    field("use",        StringType),
    field("type",       StringType),
    field("text",       StringType),
    field("line",       ArrayType(StringType, containsNull = true)),
    field("city",       StringType),
    field("district",   StringType),
    field("state",      StringType),
    field("postalCode", StringType),
    field("country",    StringType),
    field("period",     period)
  )

  // ---------------------------------------------------------------------------
  // Quantity / Money / Attachment
  // ---------------------------------------------------------------------------

  /**
   * FHIR `Quantity` (as carried by `Extension.valueQuantity`):
   * {{{
   * STRUCT<value:DECIMAL(18,6), comparator:STRING, unit:STRING, system:STRING, code:STRING>
   * }}}
   */
  def quantity: StructType = struct(
    field("value",      GeneralDecimal),
    field("comparator", StringType),
    field("unit",       StringType),
    field("system",     StringType),
    field("code",       StringType)
  )

  /**
   * FHIR `Money`:
   * {{{
   * STRUCT<value:DECIMAL(18,2), currency:STRING>
   * }}}
   */
  def money: StructType = struct(
    field("value",    MoneyDecimal),
    field("currency", StringType)
  )

  /**
   * FHIR `Attachment` (e.g. `Practitioner.photo[]`):
   * {{{
   * STRUCT<contentType:STRING, language:STRING, data:BINARY, url:STRING,
   *        size:BIGINT, hash:BINARY, title:STRING, creation:TIMESTAMP>
   * }}}
   */
  def attachment: StructType = struct(
    field("contentType", StringType),
    field("language",    StringType),
    field("data",        BinaryType),
    field("url",         StringType),
    field("size",        LongType),
    field("hash",        BinaryType),
    field("title",       StringType),
    field("creation",    TimestampType)
  )

  // ---------------------------------------------------------------------------
  // Extension
  // ---------------------------------------------------------------------------

  /**
   * The minimal Identifier shape that appears inside `Extension.valueIdentifier`
   * in most resource DDLs:
   * {{{
   * STRUCT<system:STRING, value:STRING>
   * }}}
   * (PaymentNotice uses the *full* Identifier inside valueIdentifier; that
   * resource composes `identifier` directly rather than this helper.)
   */
  def extensionValueIdentifier: StructType = referenceIdentifier

  /**
   * FHIR `Extension` - the flattened, typed-value variant used uniformly across
   * Silver resource tables. Only one `value[x]` is populated per element; the
   * rest are NULL. Matches the DDL:
   * {{{
   * STRUCT<
   *   url:STRING,
   *   valueString:STRING, valueDecimal:DECIMAL(18,6), valueBoolean:BOOLEAN, valueInteger:INT,
   *   valueDate:DATE, valueDateTime:TIMESTAMP,
   *   valueCodeableConcept:CodeableConcept,
   *   valueIdentifier:STRUCT<system:STRING,value:STRING>,
   *   valueQuantity:STRUCT<value:DECIMAL(18,6),comparator:STRING,unit:STRING,system:STRING,code:STRING>,
   *   valueMoney:STRUCT<value:DECIMAL(18,2),currency:STRING>
   * >
   * }}}
   *
   * This is the "leaf" extension (no nested `extension[]`). For resources whose
   * DDL nests one level of sub-extensions (PaymentNotice), use [[extensionNested]].
   */
  def extension: StructType = struct(
    field("url",                  StringType),
    field("valueString",          StringType),
    field("valueDecimal",         GeneralDecimal),
    field("valueBoolean",         BooleanType),
    field("valueInteger",         IntegerType),
    field("valueDate",            DateType),
    field("valueDateTime",        TimestampType),
    field("valueCodeableConcept", codeableConcept),
    field("valueIdentifier",      extensionValueIdentifier),
    field("valueQuantity",        quantity),
    field("valueMoney",           money)
  )

  /** `ARRAY<Extension>` - the resource-root `extension` shape. */
  def extensionArray: ArrayType = ArrayType(extension, containsNull = true)

  /**
   * `Extension` with one level of nested sub-extensions and a `valueReference`,
   * as required by `silver.fhir_payment_notice` (Sunshine Act profile):
   * {{{
   * STRUCT<
   *   url:STRING, valueString:..., valueDecimal:..., valueBoolean:..., valueInteger:...,
   *   valueDate:..., valueDateTime:...,
   *   valueCodeableConcept:CodeableConcept,
   *   valueIdentifier:Identifier,            -- FULL identifier here
   *   valueReference:Reference,
   *   valueQuantity:Quantity, valueMoney:Money,
   *   extension:ARRAY<leaf Extension>        -- one nesting level
   * >
   * }}}
   *
   * The nested `extension[]` array uses the leaf [[extension]] shape (no further
   * recursion), which is sufficient for every Silver DDL in this design.
   */
  def extensionNested: StructType = struct(
    field("url",                  StringType),
    field("valueString",          StringType),
    field("valueDecimal",         GeneralDecimal),
    field("valueBoolean",         BooleanType),
    field("valueInteger",         IntegerType),
    field("valueDate",            DateType),
    field("valueDateTime",        TimestampType),
    field("valueCodeableConcept", codeableConcept),
    field("valueIdentifier",      identifier),
    field("valueReference",       reference),
    field("valueQuantity",        quantity),
    field("valueMoney",           money),
    field("extension",            extensionArray)
  )

  /** `ARRAY<extensionNested>` - PaymentNotice's extension shape. */
  def extensionNestedArray: ArrayType = ArrayType(extensionNested, containsNull = true)

  // ---------------------------------------------------------------------------
  // Narrative + Meta (resource-housekeeping structs)
  // ---------------------------------------------------------------------------

  /**
   * FHIR `Narrative` (`Resource.text`):
   * {{{
   * STRUCT<status:STRING, div:STRING>
   * }}}
   */
  def narrative: StructType = struct(
    field("status", StringType),
    field("div",    StringType)
  )

  /**
   * FHIR `Meta` (`Resource.meta`) as modelled across all Silver tables:
   * {{{
   * STRUCT<
   *   versionId:STRING,
   *   lastUpdated:TIMESTAMP,
   *   source:STRING,
   *   profile:ARRAY<STRING>,
   *   security:ARRAY<Coding>,
   *   tag:ARRAY<Coding>
   * >
   * }}}
   */
  def resourceMeta: StructType = struct(
    field("versionId",   StringType),
    field("lastUpdated", TimestampType),
    field("source",      StringType),
    field("profile",     ArrayType(StringType, containsNull = true)),
    field("security",    ArrayType(coding, containsNull = true)),
    field("tag",         ArrayType(coding, containsNull = true))
  )

  // ---------------------------------------------------------------------------
  // Scheduling helpers (Location.hoursOfOperation, PractitionerRole.availableTime)
  // ---------------------------------------------------------------------------

  /**
   * `Location.hoursOfOperation` element:
   * {{{
   * STRUCT<daysOfWeek:ARRAY<STRING>, allDay:BOOLEAN, openingTime:STRING, closingTime:STRING>
   * }}}
   */
  def hoursOfOperation: StructType = struct(
    field("daysOfWeek",  ArrayType(StringType, containsNull = true)),
    field("allDay",      BooleanType),
    field("openingTime", StringType),
    field("closingTime", StringType)
  )

  /**
   * `PractitionerRole.availableTime` element:
   * {{{
   * STRUCT<daysOfWeek:ARRAY<STRING>, allDay:BOOLEAN, availableStartTime:STRING, availableEndTime:STRING>
   * }}}
   */
  def availableTime: StructType = struct(
    field("daysOfWeek",        ArrayType(StringType, containsNull = true)),
    field("allDay",            BooleanType),
    field("availableStartTime", StringType),
    field("availableEndTime",   StringType)
  )

  /**
   * `PractitionerRole.notAvailable` element:
   * {{{
   * STRUCT<description:STRING, during:STRUCT<start:TIMESTAMP,end:TIMESTAMP>>
   * }}}
   */
  def notAvailable: StructType = struct(
    field("description", StringType),
    field("during",      periodDateTime)
  )

  // ---------------------------------------------------------------------------
  // Composite helpers (frequently-used arrays surfaced for convenience)
  // ---------------------------------------------------------------------------

  /** `ARRAY<HumanName>`. */
  def humanNameArray: ArrayType = ArrayType(humanName, containsNull = true)

  /** `ARRAY<Address>`. */
  def addressArray: ArrayType = ArrayType(address, containsNull = true)

  /** `ARRAY<CodeableConcept>` - e.g. Organization.type, PractitionerRole.code/specialty. */
  def codeableConceptArray: ArrayType = ArrayType(codeableConcept, containsNull = true)

  /** `ARRAY<Reference>` - e.g. PractitionerRole.location, Organization.endpoint. */
  def referenceArray: ArrayType = ArrayType(reference, containsNull = true)

  /**
   * Registry of all named datatypes, keyed by FHIR datatype name. Useful for
   * tests (assert a resource field matches the canonical datatype) and for any
   * reflective schema-diffing the maintenance job may perform.
   */
  val byName: Map[String, DataType] = Map(
    "Identifier"      -> identifier,
    "HumanName"       -> humanName,
    "ContactPoint"    -> contactPoint,
    "Address"         -> address,
    "CodeableConcept" -> codeableConcept,
    "Coding"          -> coding,
    "Reference"       -> reference,
    "Period"          -> period,
    "PeriodDateTime"  -> periodDateTime,
    "Quantity"        -> quantity,
    "Money"           -> money,
    "Attachment"      -> attachment,
    "Extension"       -> extension,
    "ExtensionNested" -> extensionNested,
    "Narrative"       -> narrative,
    "Meta"            -> resourceMeta
  )
}

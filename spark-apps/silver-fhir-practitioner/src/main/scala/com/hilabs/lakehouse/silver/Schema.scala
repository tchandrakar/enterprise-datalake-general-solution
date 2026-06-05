package com.hilabs.lakehouse.silver

import org.apache.spark.sql.types._

import com.hilabs.lakehouse.common.fhir.FhirTypes

/**
 * Schema for `silver.fhir_practitioner` (US Core Practitioner).
 *
 * Two faces of the same shape, kept byte-for-byte aligned:
 *   1. [[CreateTableDdl]] — the Iceberg `CREATE TABLE` statement, transcribed
 *      verbatim from docs/03-fhir-silver-1-nppes-to-fhir.md §"silver.fhir_practitioner"
 *      (column order, nested STRUCT shapes, partition spec, MoR TBLPROPERTIES).
 *      Used by [[SilverFhirPractitioner.Main]] for `CREATE TABLE IF NOT EXISTS`.
 *   2. [[sparkSchema]] — the Spark `StructType` the transform projects the
 *      Bronze micro-batch into, composed from [[FhirTypes]] so the nested struct
 *      field names / order / types match the DDL exactly and the projected
 *      DataFrame MERGEs into the Iceberg table without an implicit cast.
 *
 * The resource payload columns are followed by the six lineage/envelope columns
 * the Silver layer carries:
 *   _silver_ingest_ts, _src_bronze_table, _src_event_ts, _src_dataset_ver,
 *   _hash_natural_key, _is_deleted
 * (`addSilverEnvelope` fills four of them; `_src_event_ts` and `_src_dataset_ver`
 * are carried through from the Bronze envelope — see [[Mapping]]).
 */
object Schema {

  /** Unqualified Silver table name. */
  val TableName: String = "fhir_practitioner"

  /** FHIR resource type (drives validation + DLQ tagging). */
  val ResourceType: String = "Practitioner"

  /** US Core profile stamped on `meta.profile[0]`. */
  val UsCoreProfile: String =
    "http://hl7.org/fhir/us/core/StructureDefinition/us-core-practitioner"

  // ---------------------------------------------------------------------------
  // Iceberg DDL (faithful transcription of the authoritative mapper doc)
  // ---------------------------------------------------------------------------

  /**
   * Column list of `silver.fhir_practitioner`, exactly as in the spec DDL. Kept
   * separate from the full statement so the FQN can be slotted in at call time
   * (the catalog/namespace are only known once `AppConfig` is loaded).
   */
  val ColumnsDdl: String =
    """  id              STRING NOT NULL,                          -- = NPI
      |  meta            STRUCT<
      |                    versionId:STRING,
      |                    lastUpdated:TIMESTAMP,
      |                    source:STRING,
      |                    profile:ARRAY<STRING>,
      |                    security:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,
      |                    tag:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>
      |                  >,
      |  implicitRules   STRING,
      |  language        STRING,
      |  text            STRUCT<status:STRING, div:STRING>,
      |  identifier      ARRAY<STRUCT<
      |                    use:STRING,
      |                    type:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>,
      |                    system:STRING,
      |                    value:STRING,
      |                    period:STRUCT<start:DATE,end:DATE>,
      |                    assigner:STRUCT<reference:STRING,type:STRING,display:STRING>
      |                  >>,
      |  active          BOOLEAN,
      |  name            ARRAY<STRUCT<
      |                    use:STRING,
      |                    text:STRING,
      |                    family:STRING,
      |                    given:ARRAY<STRING>,
      |                    prefix:ARRAY<STRING>,
      |                    suffix:ARRAY<STRING>,
      |                    period:STRUCT<start:DATE,end:DATE>
      |                  >>,
      |  telecom         ARRAY<STRUCT<system:STRING, value:STRING, use:STRING, rank:INT, period:STRUCT<start:DATE,end:DATE>>>,
      |  address         ARRAY<STRUCT<
      |                    use:STRING, type:STRING, text:STRING,
      |                    line:ARRAY<STRING>, city:STRING, district:STRING, state:STRING,
      |                    postalCode:STRING, country:STRING,
      |                    period:STRUCT<start:DATE,end:DATE>
      |                  >>,
      |  gender          STRING,
      |  birthDate       DATE,
      |  photo           ARRAY<STRUCT<contentType:STRING,language:STRING,data:BINARY,url:STRING,size:BIGINT,hash:BINARY,title:STRING,creation:TIMESTAMP>>,
      |  qualification   ARRAY<STRUCT<
      |                    identifier:ARRAY<STRUCT<use:STRING,type:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>,system:STRING,value:STRING,period:STRUCT<start:DATE,end:DATE>,assigner:STRUCT<reference:STRING,type:STRING,display:STRING>>>,
      |                    code:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>,
      |                    period:STRUCT<start:DATE,end:DATE>,
      |                    issuer:STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>
      |                  >>,
      |  communication   ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
      |  extension       ARRAY<STRUCT<
      |                    url:STRING,
      |                    valueString:STRING, valueDecimal:DECIMAL(18,6), valueBoolean:BOOLEAN, valueInteger:INT,
      |                    valueDate:DATE, valueDateTime:TIMESTAMP,
      |                    valueCodeableConcept:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>,
      |                    valueIdentifier:STRUCT<system:STRING,value:STRING>,
      |                    valueQuantity:STRUCT<value:DECIMAL(18,6),comparator:STRING,unit:STRING,system:STRING,code:STRING>,
      |                    valueMoney:STRUCT<value:DECIMAL(18,2),currency:STRING>
      |                  >>,
      |  _silver_ingest_ts   TIMESTAMP,
      |  _src_bronze_table   STRING,
      |  _src_event_ts       TIMESTAMP,
      |  _src_dataset_ver    STRING,
      |  _hash_natural_key   STRING,
      |  _is_deleted         BOOLEAN""".stripMargin

  /** Iceberg PARTITIONED BY expression (per the doc's partition-strategy table). */
  val PartitionSpec: String = "bucket(64, id)"

  /**
   * MoR table properties, per the spec DDL plus the doc's "Partition strategy
   * per table" note (`write.target-file-size-bytes = 128 MB`, `sort-order = id`).
   */
  val TblProperties: String =
    """  'write.format.default' = 'parquet',
      |  'write.delete.mode' = 'merge-on-read',
      |  'write.update.mode' = 'merge-on-read',
      |  'write.merge.mode'  = 'merge-on-read',
      |  'format-version'    = '2',
      |  'commit.retry.num-retries' = '5',
      |  'write.target-file-size-bytes' = '134217728',
      |  'sort-order' = 'id'""".stripMargin

  /**
   * Full `CREATE TABLE IF NOT EXISTS` statement for the given fully-qualified
   * table name (e.g. `lakehouse.silver.fhir_practitioner`).
   */
  def createTableDdl(targetFqn: String): String =
    s"""CREATE TABLE IF NOT EXISTS $targetFqn (
       |$ColumnsDdl
       |)
       |USING iceberg
       |PARTITIONED BY ($PartitionSpec)
       |TBLPROPERTIES (
       |$TblProperties
       |)""".stripMargin

  // ---------------------------------------------------------------------------
  // Spark StructType (composed from FhirTypes — matches the DDL above)
  // ---------------------------------------------------------------------------

  private def f(name: String, dt: DataType): StructField =
    StructField(name, dt, nullable = true)

  /**
   * The resource-payload + envelope `StructType` the transform projects into.
   * Field order mirrors [[ColumnsDdl]]; nested shapes come from [[FhirTypes]] so
   * they are identical to the Iceberg column types.
   *
   * `id` is modelled nullable here (FHIR cardinality is enforced by
   * `FhirValidation`, not the storage schema — the DDL's `NOT NULL` is applied
   * by Iceberg on write; nulls are routed to the dead-letter table first).
   */
  val sparkSchema: StructType = StructType(Seq(
    f("id",            StringType),
    f("meta",          FhirTypes.resourceMeta),
    f("implicitRules", StringType),
    f("language",      StringType),
    f("text",          FhirTypes.narrative),
    f("identifier",    FhirTypes.identifierArray),
    f("active",        BooleanType),
    f("name",          FhirTypes.humanNameArray),
    f("telecom",       FhirTypes.contactPointArray),
    f("address",       FhirTypes.addressArray),
    f("gender",        StringType),
    f("birthDate",     DateType),
    f("photo",         ArrayType(FhirTypes.attachment, containsNull = true)),
    f("qualification", ArrayType(qualificationStruct, containsNull = true)),
    f("communication", FhirTypes.codeableConceptArray),
    f("extension",     FhirTypes.extensionArray),
    // ---- silver envelope (6 cols) ----
    f("_silver_ingest_ts", TimestampType),
    f("_src_bronze_table", StringType),
    f("_src_event_ts",     TimestampType),
    f("_src_dataset_ver",  StringType),
    f("_hash_natural_key", StringType),
    f("_is_deleted",       BooleanType)
  ))

  /**
   * `Practitioner.qualification[]` element. Not a stock [[FhirTypes]] datatype
   * because `qualification.issuer` is a full [[FhirTypes.reference]] (with the
   * nested system/value identifier) rather than the lighter assigner reference,
   * and it carries its own `identifier[]` array. Composed from FhirTypes parts
   * so the leaf shapes still match the DDL exactly.
   */
  def qualificationStruct: StructType = StructType(Seq(
    f("identifier", FhirTypes.identifierArray),
    f("code",       FhirTypes.codeableConcept),
    f("period",     FhirTypes.period),
    f("issuer",     FhirTypes.reference)
  ))
}

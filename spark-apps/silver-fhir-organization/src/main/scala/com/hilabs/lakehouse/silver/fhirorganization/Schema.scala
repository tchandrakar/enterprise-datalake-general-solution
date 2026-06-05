package com.hilabs.lakehouse.silver.fhirorganization

import org.apache.spark.sql.types._

import com.hilabs.lakehouse.common.EnvelopeColumns
import com.hilabs.lakehouse.common.fhir.FhirTypes

/**
 * Storage contract for `silver.fhir_organization` (US Core Organization).
 *
 * Two faces of the same shape:
 *   - [[createTableDdl]] : the `CREATE TABLE IF NOT EXISTS` Iceberg DDL string,
 *     transcribed faithfully from
 *     `docs/03-fhir-silver-1-nppes-to-fhir.md` §"silver.fhir_organization"
 *     (NPPES Type-2 organizations). The same physical table is enriched by the
 *     DAC group-org mapper (docs 2) and side-effect-upserted by the
 *     payment-notice manufacturer mapper (docs 3); all three agree on this exact
 *     column set, so the DDL below is the union (NPPES is the superset — it adds
 *     `implicitRules`, `language`, `text`). Partition spec is `bucket(32, id)`
 *     per the doc's partition-strategy table.
 *   - [[sparkSchema]] : the Spark `StructType` produced by [[Mapping]], composed
 *     entirely from [[FhirTypes]] so the projected DataFrame is byte-for-byte
 *     MERGE-compatible with the Iceberg table (no implicit cast / `to_json`
 *     round-trip).
 *
 * The MoR `TBLPROPERTIES` (merge-on-read for delete/update/merge, format v2,
 * commit retries) are exactly those in the doc.
 */
object Schema {

  /** Unqualified Silver table name. */
  val TableName: String = "fhir_organization"

  /** Unqualified dead-letter sink table name (shared across all silver-fhir-* services). */
  val DeadLettersTableName: String = "fhir_dead_letters"

  /**
   * Iceberg DDL for `silver.fhir_organization`, faithful to
   * `docs/03-fhir-silver-1-nppes-to-fhir.md`.
   *
   * @param fqn fully-qualified target, e.g. `lakehouse.silver.fhir_organization`
   */
  def createTableDdl(fqn: String): String =
    s"""CREATE TABLE IF NOT EXISTS $fqn (
       |  id              STRING NOT NULL,
       |  meta            STRUCT<versionId:STRING,lastUpdated:TIMESTAMP,source:STRING,profile:ARRAY<STRING>,
       |                         security:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,
       |                         tag:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>>,
       |  implicitRules   STRING,
       |  language        STRING,
       |  text            STRUCT<status:STRING,div:STRING>,
       |  identifier      ARRAY<STRUCT<use:STRING,
       |                    type:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>,
       |                    system:STRING,value:STRING,
       |                    period:STRUCT<start:DATE,end:DATE>,
       |                    assigner:STRUCT<reference:STRING,type:STRING,display:STRING>>>,
       |  active          BOOLEAN,
       |  type            ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
       |  name            STRING,
       |  alias           ARRAY<STRING>,
       |  telecom         ARRAY<STRUCT<system:STRING,value:STRING,use:STRING,rank:INT,period:STRUCT<start:DATE,end:DATE>>>,
       |  address         ARRAY<STRUCT<use:STRING,type:STRING,text:STRING,line:ARRAY<STRING>,city:STRING,district:STRING,state:STRING,postalCode:STRING,country:STRING,period:STRUCT<start:DATE,end:DATE>>>,
       |  partOf          STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>,
       |  contact         ARRAY<STRUCT<
       |                    purpose:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>,
       |                    name:STRUCT<use:STRING,text:STRING,family:STRING,given:ARRAY<STRING>,prefix:ARRAY<STRING>,suffix:ARRAY<STRING>,period:STRUCT<start:DATE,end:DATE>>,
       |                    telecom:ARRAY<STRUCT<system:STRING,value:STRING,use:STRING,rank:INT,period:STRUCT<start:DATE,end:DATE>>>,
       |                    address:STRUCT<use:STRING,type:STRING,text:STRING,line:ARRAY<STRING>,city:STRING,district:STRING,state:STRING,postalCode:STRING,country:STRING,period:STRUCT<start:DATE,end:DATE>>
       |                  >>,
       |  endpoint        ARRAY<STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>>,
       |  extension       ARRAY<STRUCT<url:STRING,valueString:STRING,valueDecimal:DECIMAL(18,6),valueBoolean:BOOLEAN,valueInteger:INT,valueDate:DATE,valueDateTime:TIMESTAMP,
       |                    valueCodeableConcept:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>,
       |                    valueIdentifier:STRUCT<system:STRING,value:STRING>,
       |                    valueQuantity:STRUCT<value:DECIMAL(18,6),comparator:STRING,unit:STRING,system:STRING,code:STRING>,
       |                    valueMoney:STRUCT<value:DECIMAL(18,2),currency:STRING>>>,
       |  _silver_ingest_ts TIMESTAMP,
       |  _src_bronze_table STRING,
       |  _src_event_ts     TIMESTAMP,
       |  _src_dataset_ver  STRING,
       |  _hash_natural_key STRING,
       |  _is_deleted       BOOLEAN
       |)
       |USING iceberg
       |PARTITIONED BY (bucket(32, id))
       |TBLPROPERTIES (
       |  'write.format.default'='parquet',
       |  'write.delete.mode'='merge-on-read',
       |  'write.update.mode'='merge-on-read',
       |  'write.merge.mode'='merge-on-read',
       |  'format-version'='2',
       |  'commit.retry.num-retries'='5',
       |  'write.target-file-size-bytes'='134217728',
       |  'sort-order'='id'
       |)""".stripMargin

  /**
   * Iceberg DDL for the shared validation dead-letter table `silver.fhir_dead_letters`.
   * `SilverTransform.routeDlq` appends here; the INDEX doc marks this table as
   * "spec only — owned by silver-transformer code", so each silver-fhir-* service
   * ensures it exists (CREATE IF NOT EXISTS is idempotent across services). Schema
   * matches the columns `routeDlq` writes:
   * (service_name, resource_type, natural_key, validation_errors, raw_payload, event_ts).
   */
  def deadLettersDdl(fqn: String): String =
    s"""CREATE TABLE IF NOT EXISTS $fqn (
       |  service_name      STRING,
       |  resource_type     STRING,
       |  natural_key       STRING,
       |  validation_errors ARRAY<STRING>,
       |  raw_payload       STRING,
       |  event_ts          TIMESTAMP
       |)
       |USING iceberg
       |PARTITIONED BY (days(event_ts))
       |TBLPROPERTIES (
       |  'write.format.default'='parquet',
       |  'format-version'='2'
       |)""".stripMargin

  // ---------------------------------------------------------------------------
  // Spark StructType — composed from FhirTypes so it matches the DDL exactly.
  // The field ORDER here is the projection order the MERGE relies on; it mirrors
  // the DDL column order 1:1 (resource payload first, then the silver envelope).
  // ---------------------------------------------------------------------------

  private def f(name: String, dt: DataType): StructField = StructField(name, dt, nullable = true)

  /** `Organization.contact[]` element — a richer ContactDetail than the leaf telecom. */
  val orgContact: StructType = StructType(Seq(
    f("purpose", FhirTypes.codeableConcept),
    f("name",    FhirTypes.humanName),
    f("telecom", FhirTypes.contactPointArray),
    f("address", FhirTypes.address)
  ))

  /** The full `silver.fhir_organization` row schema (payload + silver envelope). */
  val sparkSchema: StructType = StructType(Seq(
    // --- resource payload ---
    StructField("id", StringType, nullable = false),
    f("meta",          FhirTypes.resourceMeta),
    f("implicitRules", StringType),
    f("language",      StringType),
    f("text",          FhirTypes.narrative),
    f("identifier",    FhirTypes.identifierArray),
    f("active",        BooleanType),
    f("type",          FhirTypes.codeableConceptArray),
    f("name",          StringType),
    f("alias",         ArrayType(StringType, containsNull = true)),
    f("telecom",       FhirTypes.contactPointArray),
    f("address",       FhirTypes.addressArray),
    f("partOf",        FhirTypes.reference),
    f("contact",       ArrayType(orgContact, containsNull = true)),
    f("endpoint",      FhirTypes.referenceArray),
    f("extension",     FhirTypes.extensionArray),
    // --- silver envelope (lineage; matches EnvelopeColumns.Silver + the doc's 6 cols) ---
    f(EnvelopeColumns.Silver.IngestTs,       TimestampType),
    f(EnvelopeColumns.Silver.SrcBronzeTable, StringType),
    f(EnvelopeColumns.Bronze.SrcEventTs,     TimestampType),
    f(EnvelopeColumns.Bronze.SrcDatasetVer,  StringType),
    f(EnvelopeColumns.Silver.HashNaturalKey, StringType),
    f(EnvelopeColumns.Silver.IsDeleted,      BooleanType)
  ))

  /** Field names of [[sparkSchema]] in order — handy for tests / projections. */
  val columnNames: Seq[String] = sparkSchema.fieldNames.toIndexedSeq
}

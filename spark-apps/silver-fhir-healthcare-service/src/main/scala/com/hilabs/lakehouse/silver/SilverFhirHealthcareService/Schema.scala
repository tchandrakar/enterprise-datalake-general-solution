package com.hilabs.lakehouse.silver.SilverFhirHealthcareService

import org.apache.spark.sql.types._

import com.hilabs.lakehouse.common.fhir.FhirTypes

/**
 * Schema for `lakehouse.silver.fhir_healthcare_service` (FHIR R4
 * HealthcareService, US Core).
 *
 * Two complementary renderings of the SAME shape live here:
 *
 *   1. [[CreateTableDdl]] — the Iceberg `CREATE TABLE IF NOT EXISTS` body,
 *      copied faithfully (column order + struct shapes) from
 *      docs/03-fhir-silver-2-dac-to-fhir.md §"New: silver.fhir_healthcare_service".
 *      `Main` issues this once at startup (idempotent).
 *
 *   2. [[sparkSchema]] — the Spark `StructType` the resource transform projects
 *      into, composed from [[FhirTypes]] so the nested struct field names/order/
 *      types are byte-for-byte identical to the DDL. A projected DataFrame with
 *      this schema MERGEs straight into the Iceberg table with no `to_json`
 *      round-trip or implicit cast. [[SchemaSpec]] asserts the two never drift.
 *
 * The four Silver-envelope columns (`_silver_ingest_ts`, `_src_bronze_table`,
 * `_hash_natural_key`, `_is_deleted`) plus the two source-provenance columns the
 * DAC mappers carry (`_src_event_ts`, `_src_dataset_ver`) are appended after the
 * resource payload, matching the DDL.
 */
object Schema {

  /** Unqualified Silver table name (matches docs/03-fhir-silver-INDEX.md). */
  val TableName: String = "fhir_healthcare_service"

  /** FHIR resource type — drives validation + DLQ tagging. */
  val ResourceType: String = "HealthcareService"

  /** US Core profile stamped on `meta.profile[0]`. */
  val UsCoreProfile: String =
    "http://hl7.org/fhir/us/core/StructureDefinition/us-core-healthcareservice"

  /** MERGE business key on the target — `id` is globally unique per the id strategy. */
  val BusinessKey: Seq[String] = Seq("id")

  // ---------------------------------------------------------------------------
  // (1) Iceberg DDL — faithful to docs/03-fhir-silver-2-dac-to-fhir.md
  // ---------------------------------------------------------------------------

  /**
   * Column list of the `CREATE TABLE` body (sans the partition + tblproperties).
   * Surfaced separately so tests can assert column presence without re-parsing
   * the whole statement.
   */
  val ColumnsSqlFragment: String =
    """  id STRING NOT NULL,
      |  meta STRUCT<versionId:STRING, lastUpdated:TIMESTAMP, source:STRING, profile:ARRAY<STRING>, security:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, tag:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>>,
      |  identifier ARRAY<STRUCT<use:STRING, type:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>, system:STRING, value:STRING, period:STRUCT<start:DATE,end:DATE>, assigner:STRUCT<reference:STRING,type:STRING,display:STRING>>>,
      |  active BOOLEAN,
      |  providedBy STRUCT<reference:STRING, type:STRING, identifier:STRUCT<system:STRING,value:STRING>, display:STRING>,
      |  category ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
      |  type ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
      |  specialty ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
      |  location ARRAY<STRUCT<reference:STRING, type:STRING, identifier:STRUCT<system:STRING,value:STRING>, display:STRING>>,
      |  name STRING,
      |  comment STRING,
      |  extraDetails STRING,
      |  telecom ARRAY<STRUCT<system:STRING, value:STRING, use:STRING, rank:INT, period:STRUCT<start:DATE,end:DATE>>>,
      |  coverageArea ARRAY<STRUCT<reference:STRING, type:STRING, identifier:STRUCT<system:STRING,value:STRING>, display:STRING>>,
      |  serviceProvisionCode ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
      |  eligibility ARRAY<STRUCT<code:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>, comment:STRING>>,
      |  program ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
      |  characteristic ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
      |  communication ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
      |  referralMethod ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
      |  appointmentRequired BOOLEAN,
      |  endpoint ARRAY<STRUCT<reference:STRING, type:STRING, identifier:STRUCT<system:STRING,value:STRING>, display:STRING>>,
      |  extension ARRAY<STRUCT<url:STRING, valueString:STRING, valueDecimal:DECIMAL(18,6), valueBoolean:BOOLEAN, valueInteger:INT, valueDate:DATE, valueDateTime:TIMESTAMP>>,
      |  _silver_ingest_ts TIMESTAMP,
      |  _src_bronze_table STRING,
      |  _src_event_ts TIMESTAMP,
      |  _src_dataset_ver STRING,
      |  _hash_natural_key STRING,
      |  _is_deleted BOOLEAN""".stripMargin

  /** Iceberg partition spec from the doc. */
  val PartitionSpec: String = "truncate(2, id)"

  /** MoR table properties from the doc. */
  val TableProperties: String =
    """  'write.format.default' = 'parquet',
      |  'write.delete.mode' = 'merge-on-read',
      |  'write.update.mode' = 'merge-on-read',
      |  'write.merge.mode' = 'merge-on-read',
      |  'format-version' = '2',
      |  'commit.retry.num-retries' = '5'""".stripMargin

  /**
   * Full `CREATE TABLE IF NOT EXISTS` for the given fully-qualified table name.
   * `Main` calls this with `lakehouse.silver.fhir_healthcare_service`.
   */
  def createTableDdl(targetFqn: String): String =
    s"""CREATE TABLE IF NOT EXISTS $targetFqn (
       |$ColumnsSqlFragment
       |)
       |USING iceberg
       |PARTITIONED BY ($PartitionSpec)
       |TBLPROPERTIES (
       |$TableProperties
       |)""".stripMargin

  // ---------------------------------------------------------------------------
  // (2) Spark StructType — composed from FhirTypes, byte-for-byte == the DDL
  // ---------------------------------------------------------------------------

  private def f(name: String, dt: DataType): StructField = StructField(name, dt, nullable = true)

  /**
   * The `STRUCT<code:CodeableConcept, comment:STRING>` element of `eligibility`
   * — the one bespoke nested struct on HealthcareService not already exposed as
   * a named [[FhirTypes]] builder.
   */
  private val eligibilityType: ArrayType =
    ArrayType(
      StructType(Seq(
        f("code",    FhirTypes.codeableConcept),
        f("comment", StringType)
      )),
      containsNull = true
    )

  /**
   * The complete resource payload + envelope schema. Field order matches
   * [[ColumnsSqlFragment]] exactly (Iceberg MERGE binds by name, but keeping the
   * order identical makes the DDL/struct correspondence auditable).
   */
  val sparkSchema: StructType = StructType(Seq(
    f("id",                   StringType),
    f("meta",                 FhirTypes.resourceMeta),
    f("identifier",           FhirTypes.identifierArray),
    f("active",               BooleanType),
    f("providedBy",           FhirTypes.reference),
    f("category",             FhirTypes.codeableConceptArray),
    f("type",                 FhirTypes.codeableConceptArray),
    f("specialty",            FhirTypes.codeableConceptArray),
    f("location",             FhirTypes.referenceArray),
    f("name",                 StringType),
    f("comment",              StringType),
    f("extraDetails",         StringType),
    f("telecom",              FhirTypes.contactPointArray),
    f("coverageArea",         FhirTypes.referenceArray),
    f("serviceProvisionCode", FhirTypes.codeableConceptArray),
    f("eligibility",          eligibilityType),
    f("program",              FhirTypes.codeableConceptArray),
    f("characteristic",       FhirTypes.codeableConceptArray),
    f("communication",        FhirTypes.codeableConceptArray),
    f("referralMethod",       FhirTypes.codeableConceptArray),
    f("appointmentRequired",  BooleanType),
    f("endpoint",             FhirTypes.referenceArray),
    f("extension",            FhirTypes.extensionArray),
    // ----- silver envelope + DAC source provenance -----
    f("_silver_ingest_ts",    TimestampType),
    f("_src_bronze_table",    StringType),
    f("_src_event_ts",        TimestampType),
    f("_src_dataset_ver",     StringType),
    f("_hash_natural_key",    StringType),
    f("_is_deleted",          BooleanType)
  ))

  /** Field names in payload order — handy for tests + MERGE column derivation. */
  val fieldNames: Seq[String] = sparkSchema.fieldNames.toIndexedSeq
}

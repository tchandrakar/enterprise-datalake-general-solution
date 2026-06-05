package com.hilabs.lakehouse.silver.practitionerrole

import org.apache.spark.sql.types._

import com.hilabs.lakehouse.common.fhir.FhirTypes

/**
 * Storage contract for `silver.fhir_practitioner_role` (US Core PractitionerRole).
 *
 * Two artefacts, kept byte-for-byte consistent with each other and with the
 * authoritative DDL in `docs/03-fhir-silver-1-nppes-to-fhir.md`
 * §"silver.fhir_practitioner_role":
 *
 *   - [[CreateTableDdl]] — the exact `CREATE TABLE IF NOT EXISTS ... USING iceberg`
 *     statement (MoR `TBLPROPERTIES`, `PARTITIONED BY (bucket(64,
 *     practitioner.identifier.value))`, target-file-size + sort-order). [[Main]]
 *     executes it once at startup so the table exists before the first MERGE.
 *   - [[sparkSchema]] — the Spark `StructType` the projected micro-batch DataFrame
 *     must conform to before it can MERGE into the Iceberg table without an
 *     implicit cast. Every nested FHIR datatype is composed from
 *     [[com.hilabs.lakehouse.common.fhir.FhirTypes]] so the struct shapes never
 *     drift from the DDL.
 *
 * Column order here is identical to the DDL column order; the unit test asserts
 * the field names line up with the DDL text so the two can't silently diverge.
 */
object Schema {

  /** Unqualified Silver table name. */
  val TableName: String = "fhir_practitioner_role"

  /** FHIR resource type — drives validation + DLQ tagging. */
  val ResourceType: String = "PractitionerRole"

  /**
   * MERGE business key on the target table. PractitionerRole is keyed on the
   * synthetic `id` (`<practNPI>-<orgNPI|self>-<locId>-<seq>`); the per-row
   * `_hash_natural_key` is the durable lineage hash.
   */
  val BusinessKey: Seq[String] = Seq("id")

  // ---------------------------------------------------------------------------
  // Iceberg DDL — faithful to docs/03-fhir-silver-1-nppes-to-fhir.md
  // ---------------------------------------------------------------------------

  /**
   * `CREATE TABLE IF NOT EXISTS` for `<catalog>.silver.fhir_practitioner_role`.
   *
   * Reproduces the authoritative DDL exactly, with two additive, doc-sanctioned
   * pieces:
   *   - the four extra silver-envelope lineage columns the DDL lists
   *     (`_silver_ingest_ts, _src_bronze_table, _src_event_ts, _src_dataset_ver,
   *     _hash_natural_key, _is_deleted`),
   *   - `write.target-file-size-bytes = 134217728` and `sort-order = id` per the
   *     doc's "Partition strategy per table" / "For all tables" notes.
   *
   * @param fqn fully-qualified `catalog.namespace.table`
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
       |  period          STRUCT<start:TIMESTAMP,end:TIMESTAMP>,
       |  practitioner    STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>,
       |  organization    STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>,
       |  code            ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
       |  specialty       ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
       |  location        ARRAY<STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>>,
       |  healthcareService ARRAY<STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>>,
       |  telecom         ARRAY<STRUCT<system:STRING,value:STRING,use:STRING,rank:INT,period:STRUCT<start:DATE,end:DATE>>>,
       |  availableTime   ARRAY<STRUCT<daysOfWeek:ARRAY<STRING>,allDay:BOOLEAN,availableStartTime:STRING,availableEndTime:STRING>>,
       |  notAvailable    ARRAY<STRUCT<description:STRING,during:STRUCT<start:TIMESTAMP,end:TIMESTAMP>>>,
       |  availabilityExceptions STRING,
       |  endpoint        ARRAY<STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>>,
       |  extension       ARRAY<STRUCT<url:STRING,valueString:STRING,valueDecimal:DECIMAL(18,6),valueBoolean:BOOLEAN,valueInteger:INT,valueDate:DATE,valueDateTime:TIMESTAMP,
       |                    valueCodeableConcept:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>,
       |                    valueIdentifier:STRUCT<system:STRING,value:STRING>,
       |                    valueQuantity:STRUCT<value:DECIMAL(18,6),comparator:STRING,unit:STRING,system:STRING,code:STRING>,
       |                    valueMoney:STRUCT<value:DECIMAL(18,2),currency:STRING>>>,
       |  _silver_ingest_ts TIMESTAMP, _src_bronze_table STRING, _src_event_ts TIMESTAMP,
       |  _src_dataset_ver STRING, _hash_natural_key STRING, _is_deleted BOOLEAN
       |)
       |USING iceberg
       |PARTITIONED BY (bucket(64, practitioner.identifier.value))
       |TBLPROPERTIES (
       |  'write.format.default'='parquet',
       |  'write.delete.mode'='merge-on-read','write.update.mode'='merge-on-read','write.merge.mode'='merge-on-read',
       |  'format-version'='2','commit.retry.num-retries'='5',
       |  'write.target-file-size-bytes'='134217728',
       |  'sort-order'='id'
       |)""".stripMargin

  // ---------------------------------------------------------------------------
  // Spark StructType — composed from FhirTypes so it matches the DDL exactly
  // ---------------------------------------------------------------------------

  private def f(name: String, dt: DataType): StructField = StructField(name, dt, nullable = true)

  /**
   * The Spark schema the projected FHIR DataFrame must match before MERGE.
   *
   * Field names / order / types are identical to [[createTableDdl]]. The
   * resource-payload section is composed from [[FhirTypes]]; the trailing four
   * lineage columns are the silver envelope produced by
   * `EnvelopeColumns.addSilverEnvelope` plus the two `_src_*` columns carried
   * through from the Bronze envelope.
   */
  val sparkSchema: StructType = StructType(Seq(
    // ----- resource housekeeping -----
    StructField("id", StringType, nullable = false),
    f("meta",          FhirTypes.resourceMeta),
    f("implicitRules", StringType),
    f("language",      StringType),
    f("text",          FhirTypes.narrative),
    // ----- US Core PractitionerRole payload -----
    f("identifier",        FhirTypes.identifierArray),
    f("active",            BooleanType),
    f("period",            FhirTypes.periodDateTime),
    f("practitioner",      FhirTypes.reference),
    f("organization",      FhirTypes.reference),
    f("code",              FhirTypes.codeableConceptArray),
    f("specialty",         FhirTypes.codeableConceptArray),
    f("location",          FhirTypes.referenceArray),
    f("healthcareService", FhirTypes.referenceArray),
    f("telecom",           FhirTypes.contactPointArray),
    f("availableTime",     ArrayType(FhirTypes.availableTime, containsNull = true)),
    f("notAvailable",      ArrayType(FhirTypes.notAvailable, containsNull = true)),
    f("availabilityExceptions", StringType),
    f("endpoint",          FhirTypes.referenceArray),
    f("extension",         FhirTypes.extensionArray),
    // ----- silver envelope (lineage) -----
    f("_silver_ingest_ts", TimestampType),
    f("_src_bronze_table", StringType),
    f("_src_event_ts",     TimestampType),
    f("_src_dataset_ver",  StringType),
    f("_hash_natural_key", StringType),
    f("_is_deleted",       BooleanType)
  ))

  /**
   * The ordered list of column names the MERGE source view exposes — i.e. the
   * full projected schema. Useful for tests and for asserting the projection in
   * [[Mapping]] selects exactly the target columns.
   */
  val columnNames: Seq[String] = sparkSchema.fieldNames.toIndexedSeq
}

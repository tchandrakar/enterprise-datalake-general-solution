package com.hilabs.lakehouse.silver.SilverFhirLocation

import org.apache.spark.sql.types._

import com.hilabs.lakehouse.common.fhir.FhirTypes

/**
 * Schema for `silver.fhir_location` (US Core Location).
 *
 * Two faces of the SAME shape, kept byte-for-byte in agreement:
 *
 *   1. [[CreateTableDdl]] — the Iceberg `CREATE TABLE IF NOT EXISTS` issued at
 *      startup (Main). Lifted verbatim from
 *      `docs/03-fhir-silver-1-nppes-to-fhir.md` §"silver.fhir_location":
 *        - `USING iceberg`
 *        - `PARTITIONED BY (truncate(2, address.state), bucket(32, id))`
 *        - MoR table properties (`format-version=2`,
 *          delete/update/merge mode = `merge-on-read`, retry count) plus the
 *          partition-strategy addendum from the same doc
 *          (`write.target-file-size-bytes=128MiB`, `sort-order=id`).
 *
 *   2. [[sparkSchema]] — the Spark `StructType` the projection in [[Mapping]]
 *      targets, composed from the canonical [[FhirTypes]] datatype builders so
 *      the nested struct shapes match the DDL exactly and the projected
 *      DataFrame MERGEs straight into the Iceberg table without a `to_json`
 *      round-trip. FHIR cardinality is enforced by `FhirValidation`, not the
 *      storage schema, so every field is nullable.
 *
 * Note: per the DDL, `address` on Location is a SINGLE `Address` struct (0..1),
 * not an array (unlike Practitioner/Organization which carry `address[]`).
 */
object Schema {

  /** Unqualified Silver table name. */
  val TableName: String = "fhir_location"

  /** US Core Location profile URL (stamped on `meta.profile[0]`). */
  val ProfileUrl: String =
    "http://hl7.org/fhir/us/core/StructureDefinition/us-core-location"

  // ---------------------------------------------------------------------------
  // (1) Iceberg DDL — faithful to docs/03-fhir-silver-1-nppes-to-fhir.md
  // ---------------------------------------------------------------------------

  /** Column list (no envelope, no PARTITIONED BY) — the FHIR Location payload. */
  val ColumnsDdl: String =
    """  id              STRING NOT NULL,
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
      |  status          STRING,
      |  operationalStatus STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>,
      |  name            STRING,
      |  alias           ARRAY<STRING>,
      |  description     STRING,
      |  mode            STRING,
      |  type            ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
      |  telecom         ARRAY<STRUCT<system:STRING,value:STRING,use:STRING,rank:INT,period:STRUCT<start:DATE,end:DATE>>>,
      |  address         STRUCT<use:STRING,type:STRING,text:STRING,line:ARRAY<STRING>,city:STRING,district:STRING,state:STRING,postalCode:STRING,country:STRING,period:STRUCT<start:DATE,end:DATE>>,
      |  physicalType    STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>,
      |  position        STRUCT<longitude:DECIMAL(18,6),latitude:DECIMAL(18,6),altitude:DECIMAL(18,6)>,
      |  managingOrganization STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>,
      |  partOf          STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>,
      |  hoursOfOperation ARRAY<STRUCT<daysOfWeek:ARRAY<STRING>,allDay:BOOLEAN,openingTime:STRING,closingTime:STRING>>,
      |  availabilityExceptions STRING,
      |  endpoint        ARRAY<STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>>,
      |  extension       ARRAY<STRUCT<url:STRING,valueString:STRING,valueDecimal:DECIMAL(18,6),valueBoolean:BOOLEAN,valueInteger:INT,valueDate:DATE,valueDateTime:TIMESTAMP,
      |                    valueCodeableConcept:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>,
      |                    valueIdentifier:STRUCT<system:STRING,value:STRING>,
      |                    valueQuantity:STRUCT<value:DECIMAL(18,6),comparator:STRING,unit:STRING,system:STRING,code:STRING>,
      |                    valueMoney:STRUCT<value:DECIMAL(18,2),currency:STRING>>>,
      |  _silver_ingest_ts TIMESTAMP, _src_bronze_table STRING, _src_event_ts TIMESTAMP,
      |  _src_dataset_ver STRING, _hash_natural_key STRING, _is_deleted BOOLEAN""".stripMargin

  /**
   * Partition transform from the doc. `address.state` is at most 2 chars so
   * `truncate(2, …)` is effectively a pass-through that still gives a state-level
   * partition (first-class for the PDA / HiPR network-adequacy geo queries);
   * `bucket(32, id)` bounds MERGE shuffle within a state.
   */
  val PartitionSpec: String = "truncate(2, address.state), bucket(32, id)"

  /**
   * MoR table properties — the resource DDL block plus the cross-cutting
   * partition-strategy addendum (target file size + sort order) from the same
   * doc's "Partition strategy per table" section.
   *
   * `write.distribution-mode='hash'` is the cross-table knob the doc's "Partition
   * strategy per table" section pins for ALL Silver tables (see the sibling
   * silver-fhir-endpoint / silver-fhir-organization DDLs). Without it Iceberg
   * defaults a partitioned MoR MERGE to distribution-mode=none: the write is NOT
   * pre-shuffled by partition, so Spark falls back to the `FanoutDataWriter`,
   * which holds one open parquet file writer (with a ~128 MiB write buffer) per
   * partition tuple SIMULTANEOUSLY. With `truncate(2, address.state)` (~50 states)
   * x `bucket(32, id)` that is up to ~1600 concurrent writers on the local[*]
   * driver -> `OutOfMemoryError: Java heap space` at `FanoutWriter.writer` ->
   * the executor/driver is torn down (cascading BlockManager NPE /
   * InterruptedException) and the micro-batch FAILS. A hash distribution shuffles
   * the MERGE output by partition key so each partition is written by a single
   * bounded rolling (clustered) writer, keeping the write memory-safe.
   */
  val TableProperties: String =
    """  'write.format.default'='parquet',
      |  'write.delete.mode'='merge-on-read',
      |  'write.update.mode'='merge-on-read',
      |  'write.merge.mode'='merge-on-read',
      |  'format-version'='2',
      |  'commit.retry.num-retries'='5',
      |  'write.target-file-size-bytes'='134217728',
      |  'write.distribution-mode'='hash',
      |  'sort-order'='id'""".stripMargin

  /**
   * Full `CREATE TABLE IF NOT EXISTS` for the given fully-qualified table name
   * (e.g. `lakehouse.silver.fhir_location`). Idempotent — safe on every restart.
   */
  def createTableDdl(targetFqn: String): String =
    s"""CREATE TABLE IF NOT EXISTS $targetFqn (
       |$ColumnsDdl
       |)
       |USING iceberg
       |PARTITIONED BY ($PartitionSpec)
       |TBLPROPERTIES (
       |$TableProperties
       |)""".stripMargin

  // ---------------------------------------------------------------------------
  // (2) Spark StructType — composed from FhirTypes, matches the DDL above
  // ---------------------------------------------------------------------------

  private def f(name: String, dt: DataType): StructField =
    StructField(name, dt, nullable = true)

  /** `Location.operationalStatus` is a single `Coding` (0..1). */
  private val operationalStatus: StructType = FhirTypes.coding

  /** `Location.position` — STRUCT<longitude, latitude, altitude> (DECIMAL(18,6)). */
  private val position: StructType = StructType(Seq(
    f("longitude", FhirTypes.GeoDecimal),
    f("latitude",  FhirTypes.GeoDecimal),
    f("altitude",  FhirTypes.GeoDecimal)
  ))

  /**
   * The full `silver.fhir_location` row schema (FHIR payload + the silver
   * envelope columns declared in the DDL). Field order mirrors the DDL so the
   * projection in [[Mapping]] is positionally and nominally aligned.
   */
  val sparkSchema: StructType = StructType(Seq(
    f("id",                     StringType),
    f("meta",                   FhirTypes.resourceMeta),
    f("implicitRules",          StringType),
    f("language",               StringType),
    f("text",                   FhirTypes.narrative),
    f("identifier",             FhirTypes.identifierArray),
    f("status",                 StringType),
    f("operationalStatus",      operationalStatus),
    f("name",                   StringType),
    f("alias",                  ArrayType(StringType, containsNull = true)),
    f("description",            StringType),
    f("mode",                   StringType),
    f("type",                   FhirTypes.codeableConceptArray),
    f("telecom",                FhirTypes.contactPointArray),
    f("address",                FhirTypes.address),
    f("physicalType",           FhirTypes.codeableConcept),
    f("position",               position),
    f("managingOrganization",   FhirTypes.reference),
    f("partOf",                 FhirTypes.reference),
    f("hoursOfOperation",       ArrayType(FhirTypes.hoursOfOperation, containsNull = true)),
    f("availabilityExceptions", StringType),
    f("endpoint",               FhirTypes.referenceArray),
    f("extension",              FhirTypes.extensionArray),
    // ----- silver envelope (lineage) -----
    f("_silver_ingest_ts",      TimestampType),
    f("_src_bronze_table",      StringType),
    f("_src_event_ts",          TimestampType),
    f("_src_dataset_ver",       StringType),
    f("_hash_natural_key",      StringType),
    f("_is_deleted",            BooleanType)
  ))

  /** The ordered column names of [[sparkSchema]] — the projection's SELECT list. */
  val ColumnOrder: Seq[String] = sparkSchema.fieldNames.toIndexedSeq
}

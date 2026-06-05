package com.hilabs.lakehouse.silver.SilverFhirEndpoint

import org.apache.spark.sql.types._

import com.hilabs.lakehouse.common.fhir.FhirTypes

/**
 * Schema definitions for `lakehouse.silver.fhir_endpoint` (US Core Endpoint).
 *
 * Two faithful renderings of the SAME shape:
 *   - [[CreateTableDdl]]  the literal Iceberg `CREATE TABLE` body, copied
 *     column-for-column from
 *     `docs/03-fhir-silver-1-nppes-to-fhir.md` §"silver.fhir_endpoint" (DDL +
 *     partition spec + MoR TBLPROPERTIES), augmented only with the
 *     `write.target-file-size-bytes` / `sort-order` knobs the doc's
 *     "Partition strategy per table" section pins for every Silver table.
 *   - [[sparkSchema]]     the equivalent Spark [[StructType]], composed from the
 *     canonical [[FhirTypes]] datatype builders so the projected micro-batch
 *     DataFrame (built in [[Mapping]]) is byte-for-byte mergeable into the
 *     Iceberg table with no implicit cast / `to_json` round-trip.
 *
 * Source-of-truth note: the Iceberg table itself is created from
 * [[CreateTableDdl]] (the doc DDL). [[sparkSchema]] is the JVM mirror used for
 * unit tests and as the explicit `select(...)` projection order; the two are
 * asserted equivalent in `SilverFhirEndpointSpec`.
 *
 * FHIR Endpoint root elements (R4) modelled here, in DDL order:
 *   id, meta, implicitRules, language, text,
 *   identifier, status, connectionType, name, managingOrganization,
 *   contact, period, payloadType, payloadMimeType, address, header, extension
 * followed by the six silver-envelope columns:
 *   _silver_ingest_ts, _src_bronze_table, _src_event_ts,
 *   _src_dataset_ver, _hash_natural_key, _is_deleted
 */
object Schema {

  /** Unqualified Silver table name. */
  val TableName: String = "fhir_endpoint"

  /** FHIR resource type (drives validation + DLQ tagging). */
  val ResourceType: String = "Endpoint"

  /** US Core profile stamped on `meta.profile[0]`. */
  val UsCoreProfile: String =
    "http://hl7.org/fhir/us/core/StructureDefinition/us-core-endpoint"

  /** Iceberg partition transform for this table (per the doc's partition table). */
  val PartitionSpec: String = "bucket(32, id)"

  // ---------------------------------------------------------------------------
  // Iceberg CREATE TABLE body — faithful to the authoritative mapper doc.
  // ---------------------------------------------------------------------------

  /**
   * The exact column list (sans `CREATE TABLE <fqn> (` / `)`), copied from the
   * doc. Kept as a fragment so [[createTableSql]] can splice in the
   * runtime-qualified table name.
   */
  val ColumnsSqlFragment: String =
    """  id              STRING NOT NULL,                          -- nppes-ep-<NPI>-<seq>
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
      |  status          STRING,                                   -- active | suspended | error | off | entered-in-error | test
      |  connectionType  STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>,
      |  name            STRING,
      |  managingOrganization STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>,
      |  contact         ARRAY<STRUCT<system:STRING,value:STRING,use:STRING,rank:INT,period:STRUCT<start:DATE,end:DATE>>>,
      |  period          STRUCT<start:TIMESTAMP,end:TIMESTAMP>,
      |  payloadType     ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
      |  payloadMimeType ARRAY<STRING>,
      |  address         STRING,                                   -- the URL/URI itself
      |  header          ARRAY<STRING>,
      |  extension       ARRAY<STRUCT<url:STRING,valueString:STRING,valueDecimal:DECIMAL(18,6),valueBoolean:BOOLEAN,valueInteger:INT,valueDate:DATE,valueDateTime:TIMESTAMP,
      |                    valueCodeableConcept:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>,
      |                    valueIdentifier:STRUCT<system:STRING,value:STRING>,
      |                    valueQuantity:STRUCT<value:DECIMAL(18,6),comparator:STRING,unit:STRING,system:STRING,code:STRING>,
      |                    valueMoney:STRUCT<value:DECIMAL(18,2),currency:STRING>>>,
      |  _silver_ingest_ts TIMESTAMP, _src_bronze_table STRING, _src_event_ts TIMESTAMP,
      |  _src_dataset_ver STRING, _hash_natural_key STRING, _is_deleted BOOLEAN""".stripMargin

  /**
   * Iceberg TBLPROPERTIES for the MoR Silver table. The first three lines are the
   * doc's literal block; the trailing two add the cross-table knobs the doc's
   * "Partition strategy per table" section pins for ALL Silver tables:
   * `write.target-file-size-bytes = 128 MB` and a hash write-distribution so the
   * MERGE shuffle stays bounded by the `bucket(32, id)` partitioning. (The doc's
   * `sort-order = id` is a table sort order, not a TBLPROPERTY; the bucket(id)
   * partition already co-locates rows by id for the MERGE, so it is not set here.)
   */
  val TblProperties: String =
    """  'write.format.default'='parquet',
      |  'write.delete.mode'='merge-on-read','write.update.mode'='merge-on-read','write.merge.mode'='merge-on-read',
      |  'format-version'='2','commit.retry.num-retries'='5',
      |  'write.target-file-size-bytes'='134217728',
      |  'write.distribution-mode'='hash'""".stripMargin

  /**
   * Render the full, runtime-qualified `CREATE TABLE IF NOT EXISTS` statement.
   * `fqn` is e.g. `lakehouse.silver.fhir_endpoint`.
   */
  def createTableSql(fqn: String): String =
    s"""CREATE TABLE IF NOT EXISTS $fqn (
       |$ColumnsSqlFragment
       |)
       |USING iceberg
       |PARTITIONED BY ($PartitionSpec)
       |TBLPROPERTIES (
       |$TblProperties
       |)""".stripMargin

  // ---------------------------------------------------------------------------
  // Spark StructType mirror (composed from FhirTypes)
  // ---------------------------------------------------------------------------

  private def f(name: String, dt: DataType): StructField =
    StructField(name, dt, nullable = true)

  /**
   * The Spark schema of a fully-projected `fhir_endpoint` row, in DDL column
   * order. `id` is modelled nullable here (Spark) even though the DDL says
   * `NOT NULL` — FHIR cardinality is enforced by `FhirValidation`, not the
   * storage schema (see the note in [[FhirTypes]]); the Iceberg table created
   * from [[createTableSql]] carries the real `NOT NULL`.
   */
  val sparkSchema: StructType = StructType(Seq(
    f("id",                   StringType),
    f("meta",                 FhirTypes.resourceMeta),
    f("implicitRules",        StringType),
    f("language",             StringType),
    f("text",                 FhirTypes.narrative),
    f("identifier",           FhirTypes.identifierArray),
    f("status",               StringType),
    f("connectionType",       FhirTypes.coding),
    f("name",                 StringType),
    f("managingOrganization", FhirTypes.reference),
    f("contact",              FhirTypes.contactPointArray),
    f("period",               FhirTypes.periodDateTime),
    f("payloadType",          FhirTypes.codeableConceptArray),
    f("payloadMimeType",      ArrayType(StringType, containsNull = true)),
    f("address",              StringType),
    f("header",               ArrayType(StringType, containsNull = true)),
    f("extension",            FhirTypes.extensionArray),
    // ----- silver envelope (six columns per the DDL) -----
    f("_silver_ingest_ts",    TimestampType),
    f("_src_bronze_table",    StringType),
    f("_src_event_ts",        TimestampType),
    f("_src_dataset_ver",     StringType),
    f("_hash_natural_key",    StringType),
    f("_is_deleted",          BooleanType)
  ))

  /** The resource-payload columns (everything that is not a silver-envelope column). */
  val PayloadColumns: Seq[String] = Seq(
    "id", "meta", "implicitRules", "language", "text",
    "identifier", "status", "connectionType", "name", "managingOrganization",
    "contact", "period", "payloadType", "payloadMimeType", "address", "header", "extension"
  )

  /** All column names in DDL order (payload + envelope). */
  val AllColumns: Seq[String] = sparkSchema.fieldNames.toIndexedSeq
}

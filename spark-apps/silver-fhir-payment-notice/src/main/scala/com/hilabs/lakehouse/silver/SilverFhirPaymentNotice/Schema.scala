package com.hilabs.lakehouse.silver.SilverFhirPaymentNotice

import org.apache.spark.sql.types._

import com.hilabs.lakehouse.common.fhir.FhirTypes

/**
 * Storage contract for `lakehouse.silver.fhir_payment_notice` (FHIR R4
 * PaymentNotice under the custom `SunshineActPayment` profile) plus the
 * side-effect manufacturer/GPO upsert into `lakehouse.silver.fhir_organization`.
 *
 * Two representations are kept deliberately in lock-step:
 *   - [[CreateTableDdl]] / [[OrganizationCreateTableDdl]]: the exact
 *     `CREATE TABLE IF NOT EXISTS` strings, copied faithfully from
 *     `docs/03-fhir-silver-3-openpayments-to-fhir.md` (§"Target table:
 *     silver.fhir_payment_notice" and §"Manufacturer Organization rows"). These
 *     run at startup so the tables exist before the first MERGE.
 *   - [[paymentNoticeStruct]]: the equivalent Spark `StructType`, composed from
 *     [[FhirTypes]] so the projected micro-batch DataFrame's nested struct
 *     shapes are byte-for-byte identical to the Iceberg columns and MERGE INTO
 *     without an implicit cast. Used by [[Mapping]] (final `select`) and asserted
 *     against in the unit spec.
 *
 * Table / namespace names follow the live catalog wiring
 * (`com.hilabs.lakehouse.common.DatasetId.OpenPaymentsGeneral.bronzeTable`), so
 * the source Bronze table is `bronze.open_payments_general`. NOTE: the mapper
 * doc's SQL literals call it `bronze.op_general_payments`; the codebase's
 * canonical name is `open_payments_general` and that is what we read.
 */
object Schema {

  // ---------------------------------------------------------------------------
  // Names
  // ---------------------------------------------------------------------------

  /** Unqualified Silver target table. */
  val TableName: String = "fhir_payment_notice"

  /** Unqualified Silver side-effect table (manufacturer/GPO Organizations). */
  val OrganizationTableName: String = "fhir_organization"

  /** Unqualified Bronze source table (canonical codebase name). */
  val BronzeSourceTable: String = "open_payments_general"

  /** FHIR resource type (drives DLQ tagging + validation registry key). */
  val ResourceType: String = "PaymentNotice"

  /** Custom profile URL stamped on `meta.profile[0]`. */
  val ProfileUrl: String =
    "http://cms.gov/sunshine-act/StructureDefinition/sunshine-act-payment"

  /** US Core profile stamped on the side-effect Organization rows. */
  val OrganizationProfileUrl: String =
    "http://hl7.org/fhir/us/core/StructureDefinition/us-core-organization"

  /** Source lineage tag written to both targets' `_src_bronze_table`. */
  val SourceLineage: String = "bronze.open_payments_general"

  // ---------------------------------------------------------------------------
  // Iceberg DDL - faithful to docs/03-fhir-silver-3-openpayments-to-fhir.md
  // ---------------------------------------------------------------------------

  /** Placeholder token replaced with the fully-qualified table name. */
  private val TableToken = "@@TABLE@@"

  /**
   * `CREATE TABLE IF NOT EXISTS` for `<catalog>.silver.fhir_payment_notice`.
   * [[TableToken]] is replaced with the fully-qualified table name by
   * [[createTableSql]]. Column list, MoR TBLPROPERTIES and the
   * `PARTITIONED BY (bucket(64, id), truncate(4, _src_dataset_ver))` spec are
   * verbatim from the doc. (We use a token + `replace` rather than
   * `String.format` because the DDL comments contain a literal `%`, e.g.
   * "99% of cases".)
   */
  val CreateTableDdlTemplate: String =
    """CREATE TABLE IF NOT EXISTS @@TABLE@@ (
      |  id                STRING NOT NULL COMMENT 'OP Record_ID',
      |  meta              STRUCT<
      |                      versionId: STRING,
      |                      lastUpdated: TIMESTAMP,
      |                      source: STRING,
      |                      profile: ARRAY<STRING>,
      |                      security: ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,
      |                      tag: ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>
      |                    >,
      |  identifier        ARRAY<STRUCT<
      |                      use: STRING,
      |                      type: STRUCT<
      |                        coding: ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,
      |                        text: STRING
      |                      >,
      |                      system: STRING,
      |                      value: STRING,
      |                      period: STRUCT<start:DATE,end:DATE>,
      |                      assigner: STRUCT<reference:STRING,type:STRING,display:STRING>
      |                    >>,
      |  status            STRING COMMENT 'active | cancelled',
      |  request           STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>,
      |  response          STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>,
      |  created           TIMESTAMP COMMENT 'Payment_Publication_Date',
      |  provider          STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>
      |                      COMMENT 'Reference(Organization) -- manufacturer / GPO',
      |  payment           STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>
      |                      COMMENT 'Null -- no PaymentReconciliation in Sunshine domain',
      |  paymentDate       DATE COMMENT 'Date_of_Payment',
      |  payee             STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>
      |                      COMMENT 'Same as recipient in 99% of cases; populated for legibility',
      |  recipient         STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>
      |                      COMMENT 'Reference(Practitioner | Organization)',
      |  amount            STRUCT<value:DECIMAL(18,2), currency:STRING>
      |                      COMMENT 'Total_Amount_of_Payment_USDollars',
      |  paymentStatus     STRUCT<
      |                      coding: ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,
      |                      text: STRING
      |                    >,
      |  extension         ARRAY<STRUCT<
      |                      url: STRING,
      |                      valueString: STRING,
      |                      valueBoolean: BOOLEAN,
      |                      valueInteger: INT,
      |                      valuePositiveInt: INT,
      |                      valueDate: DATE,
      |                      valueDateTime: TIMESTAMP,
      |                      valueDecimal: DECIMAL(18,6),
      |                      valueCodeableConcept: STRUCT<
      |                        coding: ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,
      |                        text: STRING
      |                      >,
      |                      valueIdentifier: STRUCT<
      |                        use:STRING,
      |                        type:STRUCT<
      |                          coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,
      |                          text:STRING
      |                        >,
      |                        system:STRING,
      |                        value:STRING,
      |                        period:STRUCT<start:DATE,end:DATE>,
      |                        assigner:STRUCT<reference:STRING,type:STRING,display:STRING>
      |                      >,
      |                      valueReference: STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>,
      |                      extension: ARRAY<STRUCT<
      |                        url: STRING,
      |                        valueString: STRING,
      |                        valueDecimal: DECIMAL(18,6),
      |                        valueBoolean: BOOLEAN,
      |                        valueInteger: INT,
      |                        valueDate: DATE,
      |                        valueDateTime: TIMESTAMP,
      |                        valueCodeableConcept: STRUCT<
      |                          coding: ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,
      |                          text: STRING
      |                        >,
      |                        valueIdentifier: STRUCT<system:STRING,value:STRING>,
      |                        valueQuantity: STRUCT<value:DECIMAL(18,6),comparator:STRING,unit:STRING,system:STRING,code:STRING>,
      |                        valueMoney: STRUCT<value:DECIMAL(18,2),currency:STRING>
      |                      >>
      |                    >>,
      |  _silver_ingest_ts  TIMESTAMP,
      |  _src_bronze_table  STRING,
      |  _src_event_ts      TIMESTAMP,
      |  _src_dataset_ver   STRING,
      |  _hash_natural_key  STRING,
      |  _is_deleted        BOOLEAN
      |)
      |USING iceberg
      |PARTITIONED BY (
      |  bucket(64, id),
      |  truncate(4, _src_dataset_ver)
      |)
      |TBLPROPERTIES (
      |  'write.format.default' = 'parquet',
      |  'write.delete.mode' = 'merge-on-read',
      |  'write.update.mode' = 'merge-on-read',
      |  'write.merge.mode' = 'merge-on-read',
      |  'format-version' = '2',
      |  'commit.retry.num-retries' = '5',
      |  'write.parquet.compression-codec' = 'zstd',
      |  'write.target-file-size-bytes' = '536870912'
      |)""".stripMargin

  /**
   * `CREATE TABLE IF NOT EXISTS` for `<catalog>.silver.fhir_organization`,
   * verbatim from the doc's §"Manufacturer Organization rows". This module only
   * *creates if absent* and side-effect-upserts the manufacturer subset; the
   * NPPES/DAC silver-organization transform owns the canonical lifecycle. The
   * DDL is identical in both modules (idempotent IF NOT EXISTS).
   */
  val OrganizationCreateTableDdlTemplate: String =
    """CREATE TABLE IF NOT EXISTS @@TABLE@@ (
      |  id                STRING NOT NULL,
      |  meta              STRUCT<versionId:STRING,lastUpdated:TIMESTAMP,source:STRING,profile:ARRAY<STRING>,
      |                            security:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,
      |                            tag:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>>,
      |  identifier        ARRAY<STRUCT<use:STRING,type:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,text:STRING>,system:STRING,value:STRING,period:STRUCT<start:DATE,end:DATE>,assigner:STRUCT<reference:STRING,type:STRING,display:STRING>>>,
      |  active            BOOLEAN,
      |  type              ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,text:STRING>>,
      |  name              STRING,
      |  alias             ARRAY<STRING>,
      |  telecom           ARRAY<STRUCT<system:STRING,value:STRING,use:STRING,rank:INT,period:STRUCT<start:DATE,end:DATE>>>,
      |  address           ARRAY<STRUCT<use:STRING,type:STRING,text:STRING,line:ARRAY<STRING>,city:STRING,district:STRING,state:STRING,postalCode:STRING,country:STRING,period:STRUCT<start:DATE,end:DATE>>>,
      |  partOf            STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>,
      |  contact           ARRAY<STRUCT<purpose:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,text:STRING>,name:STRUCT<use:STRING,text:STRING,family:STRING,given:ARRAY<STRING>,prefix:ARRAY<STRING>,suffix:ARRAY<STRING>,period:STRUCT<start:DATE,end:DATE>>,telecom:ARRAY<STRUCT<system:STRING,value:STRING,use:STRING,rank:INT,period:STRUCT<start:DATE,end:DATE>>>,address:STRUCT<use:STRING,type:STRING,text:STRING,line:ARRAY<STRING>,city:STRING,district:STRING,state:STRING,postalCode:STRING,country:STRING,period:STRUCT<start:DATE,end:DATE>>>>,
      |  endpoint          ARRAY<STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>>,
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
      |  'write.format.default' = 'parquet',
      |  'write.delete.mode' = 'merge-on-read',
      |  'write.update.mode' = 'merge-on-read',
      |  'write.merge.mode' = 'merge-on-read',
      |  'format-version' = '2'
      |)""".stripMargin

  /** Fill the PaymentNotice DDL template with the qualified table name. */
  def createTableSql(qualifiedTable: String): String =
    CreateTableDdlTemplate.replace(TableToken, qualifiedTable)

  /** Fill the Organization DDL template with the qualified table name. */
  def organizationCreateTableSql(qualifiedTable: String): String =
    OrganizationCreateTableDdlTemplate.replace(TableToken, qualifiedTable)

  // ---------------------------------------------------------------------------
  // Spark StructType - composed from FhirTypes so the shapes are byte-for-byte
  // identical to the DDL above. Field ORDER matches the DDL column order so the
  // MERGE `INSERT *` / `UPDATE SET *` lines up positionally.
  // ---------------------------------------------------------------------------

  private def f(name: String, dt: DataType): StructField =
    StructField(name, dt, nullable = true)

  /** The full PaymentNotice payload + silver envelope, in DDL column order. */
  val paymentNoticeStruct: StructType = StructType(Seq(
    // id is NOT NULL in the DDL; nullable here so a missing-id row can land in
    // the DLQ instead of failing the whole micro-batch (FhirTypes convention).
    f("id",                StringType),
    f("meta",              FhirTypes.resourceMeta),
    f("identifier",        FhirTypes.identifierArray),
    f("status",            StringType),
    f("request",           FhirTypes.reference),
    f("response",          FhirTypes.reference),
    f("created",           TimestampType),
    f("provider",          FhirTypes.reference),
    f("payment",           FhirTypes.reference),
    f("paymentDate",       DateType),
    f("payee",             FhirTypes.reference),
    f("recipient",         FhirTypes.reference),
    f("amount",            FhirTypes.money),
    f("paymentStatus",     FhirTypes.codeableConcept),
    f("extension",         PaymentNoticeExtensionArray),
    // ---- silver envelope (lineage; not part of the FHIR resource) ----
    f("_silver_ingest_ts", TimestampType),
    f("_src_bronze_table", StringType),
    f("_src_event_ts",     TimestampType),
    f("_src_dataset_ver",  StringType),
    f("_hash_natural_key", StringType),
    f("_is_deleted",       BooleanType)
  ))

  /**
   * The PaymentNotice extension element struct. The DDL carries one extra
   * `value[x]` slot (`valuePositiveInt`) beyond [[FhirTypes.extensionNested]]
   * (program-year is a FHIR `positiveInt`), so we add it here in DDL position
   * (immediately after `valueInteger`). The nested `extension[]` array uses the
   * leaf [[FhirTypes.extension]] shape (one level of recursion), matching the
   * doc's complex extensions (travel-context, associated-product).
   */
  lazy val PaymentNoticeExtension: StructType = StructType(Seq(
    f("url",                  StringType),
    f("valueString",          StringType),
    f("valueBoolean",         BooleanType),
    f("valueInteger",         IntegerType),
    f("valuePositiveInt",     IntegerType),
    f("valueDate",            DateType),
    f("valueDateTime",        TimestampType),
    f("valueDecimal",         FhirTypes.GeneralDecimal),
    f("valueCodeableConcept", FhirTypes.codeableConcept),
    f("valueIdentifier",      FhirTypes.identifier),
    f("valueReference",       FhirTypes.reference),
    f("extension",            ArrayType(FhirTypes.extension, containsNull = true))
  ))

  /** `ARRAY<PaymentNoticeExtension>` - the resource-root `extension` column. */
  lazy val PaymentNoticeExtensionArray: ArrayType =
    ArrayType(PaymentNoticeExtension, containsNull = true)

  /** Convenience: the silver-envelope column names in this table. */
  val EnvelopeColumns: Seq[String] = Seq(
    "_silver_ingest_ts", "_src_bronze_table", "_src_event_ts",
    "_src_dataset_ver", "_hash_natural_key", "_is_deleted"
  )
}

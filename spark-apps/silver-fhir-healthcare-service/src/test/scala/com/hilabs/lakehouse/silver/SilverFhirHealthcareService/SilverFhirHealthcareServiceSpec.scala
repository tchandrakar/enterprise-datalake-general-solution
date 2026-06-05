package com.hilabs.lakehouse.silver.SilverFhirHealthcareService

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.hilabs.lakehouse.common.EnvelopeColumns
import com.hilabs.lakehouse.common.fhir.FhirTypes

/**
 * Guardrails for the DAC -> FHIR HealthcareService Silver transform.
 *
 * Two tiers:
 *   - Pure JVM assertions on the public contract (table name, profile, business
 *     key, DDL column presence, partition spec, MoR properties, and the
 *     DDL<->StructType correspondence). No SparkSession needed.
 *   - A small local-SparkSession test that drives one synthetic DAC bronze row
 *     through `Mapping.explodeServices` + `Mapping.toResourceDF` and asserts the
 *     FHIR projection (id strategy, providedBy, characteristic, meta.profile),
 *     plus the validation split. No live cluster — a master("local[2]") session.
 */
class SilverFhirHealthcareServiceSpec
    extends AnyFunSuite
    with Matchers
    with BeforeAndAfterAll {

  // ---------------------------------------------------------------------------
  // Tier 1 — schema / DDL contract (no Spark)
  // ---------------------------------------------------------------------------

  test("target table is silver.fhir_healthcare_service") {
    Schema.TableName shouldBe "fhir_healthcare_service"
  }

  test("resource type + US Core profile + business key are the documented values") {
    Schema.ResourceType shouldBe "HealthcareService"
    Schema.UsCoreProfile shouldBe
      "http://hl7.org/fhir/us/core/StructureDefinition/us-core-healthcareservice"
    Schema.BusinessKey shouldBe Seq("id")
  }

  test("DDL carries every documented HealthcareService column") {
    val cols = Schema.ColumnsSqlFragment
    Seq(
      "id", "meta", "identifier", "active", "providedBy", "category", "type",
      "specialty", "location", "name", "comment", "extraDetails", "telecom",
      "coverageArea", "serviceProvisionCode", "eligibility", "program",
      "characteristic", "communication", "referralMethod", "appointmentRequired",
      "endpoint", "extension",
      "_silver_ingest_ts", "_src_bronze_table", "_src_event_ts",
      "_src_dataset_ver", "_hash_natural_key", "_is_deleted"
    ).foreach { c =>
      withClue(s"DDL missing column $c: ")(cols should include (c))
    }
    // id is NOT NULL per the doc.
    cols should include ("id STRING NOT NULL")
  }

  test("partition spec + MoR table properties match the doc") {
    Schema.PartitionSpec shouldBe "truncate(2, id)"
    val props = Schema.TableProperties
    props should include ("'write.merge.mode' = 'merge-on-read'")
    props should include ("'write.delete.mode' = 'merge-on-read'")
    props should include ("'write.update.mode' = 'merge-on-read'")
    props should include ("'format-version' = '2'")
  }

  test("createTableDdl is a well-formed CREATE TABLE IF NOT EXISTS USING iceberg") {
    val ddl = Schema.createTableDdl("lakehouse.silver.fhir_healthcare_service")
    ddl should include ("CREATE TABLE IF NOT EXISTS lakehouse.silver.fhir_healthcare_service")
    ddl should include ("USING iceberg")
    ddl should include ("PARTITIONED BY (truncate(2, id))")
    ddl should include ("TBLPROPERTIES")
  }

  test("sparkSchema field order matches the DDL column order") {
    val ddlOrder = Seq(
      "id", "meta", "identifier", "active", "providedBy", "category", "type",
      "specialty", "location", "name", "comment", "extraDetails", "telecom",
      "coverageArea", "serviceProvisionCode", "eligibility", "program",
      "characteristic", "communication", "referralMethod", "appointmentRequired",
      "endpoint", "extension",
      "_silver_ingest_ts", "_src_bronze_table", "_src_event_ts",
      "_src_dataset_ver", "_hash_natural_key", "_is_deleted"
    )
    Schema.fieldNames shouldBe ddlOrder
  }

  test("sparkSchema composes the canonical FhirTypes datatypes") {
    val s = Schema.sparkSchema
    s("meta").dataType        shouldBe FhirTypes.resourceMeta
    s("identifier").dataType  shouldBe FhirTypes.identifierArray
    s("providedBy").dataType  shouldBe FhirTypes.reference
    s("type").dataType        shouldBe FhirTypes.codeableConceptArray
    s("specialty").dataType   shouldBe FhirTypes.codeableConceptArray
    s("location").dataType    shouldBe FhirTypes.referenceArray
    s("telecom").dataType     shouldBe FhirTypes.contactPointArray
    s("extension").dataType   shouldBe FhirTypes.extensionArray
    s("active").dataType      shouldBe BooleanType
    // The bespoke eligibility element: ARRAY<STRUCT<code:CodeableConcept, comment:STRING>>
    s("eligibility").dataType shouldBe a [ArrayType]
    val elig = s("eligibility").dataType.asInstanceOf[ArrayType].elementType.asInstanceOf[StructType]
    elig.fieldNames.toSeq shouldBe Seq("code", "comment")
    elig("code").dataType shouldBe FhirTypes.codeableConcept
  }

  test("envelope + provenance columns are present with the right types") {
    val s = Schema.sparkSchema
    s(EnvelopeColumns.Silver.IngestTs).dataType       shouldBe TimestampType
    s(EnvelopeColumns.Silver.SrcBronzeTable).dataType shouldBe StringType
    s(EnvelopeColumns.Silver.HashNaturalKey).dataType shouldBe StringType
    s(EnvelopeColumns.Silver.IsDeleted).dataType      shouldBe BooleanType
    s("_src_event_ts").dataType                       shouldBe TimestampType
    s("_src_dataset_ver").dataType                    shouldBe StringType
  }

  test("validation rule set is HealthcareService-specific and non-empty") {
    // HealthcareService is NOT in the base FhirValidation registry, so the
    // transform must bring its own rules.
    Transform.healthcareServiceRules should not be empty
    Transform.healthcareServiceRules.map(_.message).mkString(" ") should include ("providedBy")
  }

  // ---------------------------------------------------------------------------
  // Tier 2 — mapping projection (local SparkSession)
  // ---------------------------------------------------------------------------

  private lazy val spark: SparkSession =
    SparkSession.builder()
      .appName("silver-fhir-healthcare-service-test")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.ui.enabled", "false")
      .getOrCreate()

  override def afterAll(): Unit = {
    try if (spark != null) spark.stop()
    finally super.afterAll()
  }

  /**
   * Build a one-row DAC bronze micro-batch with the exact CSV-header columns
   * (string-typed, as the bronze writer lands them) + the two bronze-envelope
   * provenance columns the mapper reads.
   */
  private def dacRowDF(): org.apache.spark.sql.DataFrame = {
    import spark.implicits._
    // The real DAC file has no CCN columns; this fixture exercises the
    // telehealth-only path (Telehlth='Y'), which is the production behaviour
    // against the current 31-col bronze schema.
    val schema = StructType(Seq(
      StructField("NPI",               StringType),
      StructField("org_pac_id",        StringType),
      StructField("Facility Name",     StringType),
      StructField("pri_spec",          StringType),
      StructField("sec_spec_1",        StringType),
      StructField("sec_spec_2",        StringType),
      StructField("sec_spec_3",        StringType),
      StructField("sec_spec_4",        StringType),
      StructField("Telehlth",          StringType),
      StructField("adr_ln_1",          StringType),
      StructField("adr_ln_2",          StringType),
      StructField("City/Town",         StringType),
      StructField("State",             StringType),
      StructField("ZIP Code",          StringType),
      StructField("Telephone Number",  StringType),
      StructField("adrs_id",           StringType),
      StructField(EnvelopeColumns.Bronze.SrcEventTs,    TimestampType),
      StructField(EnvelopeColumns.Bronze.SrcDatasetVer, StringType)
    ))
    val row = org.apache.spark.sql.Row(
      "1234567890", "G99999", "MERCY MEDICAL GROUP",
      "Internal Medicine", "Cardiology", null, null, null,
      "Y",
      "123 MAIN ST", "STE 200", "SACRAMENTO", "CA", "95814-1234", "9165551212",
      "ADR-1",
      java.sql.Timestamp.valueOf("2026-01-15 00:00:00"), "2026-01"
    )
    spark.createDataFrame(java.util.Collections.singletonList(row), schema)
  }

  test("explode + project yields a telehealth HealthcareService with the documented id + providedBy") {
    val projected = Mapping.toResourceDF(Mapping.explodeServices(dacRowDF()))
    projected.count() shouldBe 1L

    val r = projected.select(
      "id", "active", "name",
      "providedBy.reference", "providedBy.type",
      "meta.profile"
    ).head()

    // id strategy: dac-hcs-<npi>-<groupPacId|'nogroup'>-<ccn|'telehealth'>-<seq3>
    r.getString(0) shouldBe "dac-hcs-1234567890-G99999-telehealth-000"
    r.getBoolean(1) shouldBe true
    r.getString(2) should include ("Telehealth services")
    // No CCN -> telehealth-only -> providedBy points at the group Organization.
    r.getString(3) shouldBe "Organization/dac-org-G99999"
    r.getString(4) shouldBe "Organization"
    // meta.profile carries the us-core-healthcareservice profile.
    r.getSeq[String](5) should contain (Schema.UsCoreProfile)
  }

  test("specialty[] keeps primary + secondary order and drops blanks; telehealth characteristic present") {
    val projected = Mapping.toResourceDF(Mapping.explodeServices(dacRowDF()))
    val r = projected.select("specialty", "characteristic", "extension").head()

    // specialty: pri_spec then sec_spec_1, the two nulls dropped.
    val specialtyTexts = r.getSeq[org.apache.spark.sql.Row](0).map(_.getAs[String]("text"))
    specialtyTexts shouldBe Seq("Internal Medicine", "Cardiology")

    // characteristic: a single Virtual/Telehealth coding (telehealth flag = 'Y').
    val charCodings = r.getSeq[org.apache.spark.sql.Row](1)
    charCodings.size shouldBe 1
    charCodings.head.getAs[String]("text") shouldBe "Telehealth"

    // extension: telehealth-offered = true.
    val exts = r.getSeq[org.apache.spark.sql.Row](2)
    exts.size shouldBe 1
    exts.head.getAs[String]("url") shouldBe "http://cms.gov/extensions/telehealth-offered"
    exts.head.getAs[Boolean]("valueBoolean") shouldBe true
  }

  test("buildResourceDF output matches the canonical Silver schema (mergeable)") {
    val out = Transform.buildResourceDF(spark, dacRowDF())
    // Column set + order must equal Schema.fieldNames so the MERGE lines up.
    out.columns.toSeq shouldBe Schema.fieldNames
    // Envelope was added: natural-key hash is a non-null 64-char sha-256 hex.
    val hash = out.select(EnvelopeColumns.Silver.HashNaturalKey).head().getString(0)
    hash should have length 64
    // _is_deleted defaults to false; _src_bronze_table is the DAC bronze table.
    val env = out.select(EnvelopeColumns.Silver.IsDeleted, EnvelopeColumns.Silver.SrcBronzeTable).head()
    env.getBoolean(0) shouldBe false
    env.getString(1) shouldBe "bronze.dac_national_downloadable"
  }

  test("validateResources passes a well-formed row and DLQs a malformed one") {
    val good = Transform.buildResourceDF(spark, dacRowDF())
    val (valid, dlq) = Transform.validateResources(good)
    valid.count() shouldBe 1L
    dlq.count() shouldBe 0L

    // Null out providedBy.reference AND specialty -> must fail validation.
    import org.apache.spark.sql.functions._
    val broken = good
      .withColumn("providedBy", lit(null).cast(FhirTypes.reference))
      .withColumn("specialty", lit(null).cast(FhirTypes.codeableConceptArray))
    val (v2, d2) = Transform.validateResources(broken)
    v2.count() shouldBe 0L
    d2.count() shouldBe 1L
    d2.columns should contain ("_validation_errors")
  }
}

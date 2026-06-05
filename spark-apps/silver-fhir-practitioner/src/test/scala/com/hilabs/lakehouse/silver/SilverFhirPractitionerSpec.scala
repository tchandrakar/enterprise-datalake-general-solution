package com.hilabs.lakehouse.silver

import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.types._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.hilabs.lakehouse.common.EnvelopeColumns
import com.hilabs.lakehouse.common.fhir.{FhirTypes, FhirValidation}

/**
 * Unit tests for silver-fhir-practitioner.
 *
 *   1. Schema guardrails — DDL + Spark `StructType` lock-in (no Spark needed).
 *   2. A mapping test that runs [[Mapping.buildPractitioner]] on a single
 *      synthetic NPPES Type-1 row in a LOCAL SparkSession (master `local[1]`,
 *      no Iceberg catalog / no cluster). The othername + DAC enrichment reads
 *      are skipped automatically because those bronze tables don't exist in a
 *      plain local session, so the test exercises the pure NPPES projection.
 */
class SilverFhirPractitionerSpec
  extends AnyFunSuite
    with Matchers
    with BeforeAndAfterAll {

  // ---------------------------------------------------------------------------
  // Local Spark (no Iceberg, no cluster)
  // ---------------------------------------------------------------------------
  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    spark = SparkSession.builder()
      .appName("silver-fhir-practitioner-test")
      .master("local[1]")
      .config("spark.sql.shuffle.partitions", "1")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
  }

  override def afterAll(): Unit = {
    if (spark != null) spark.stop()
  }

  // ===========================================================================
  // 1. Schema guardrails
  // ===========================================================================

  test("table identity matches the spec") {
    Schema.TableName shouldBe "fhir_practitioner"
    Schema.ResourceType shouldBe "Practitioner"
    Schema.UsCoreProfile shouldBe
      "http://hl7.org/fhir/us/core/StructureDefinition/us-core-practitioner"
  }

  test("CREATE TABLE DDL is faithful to the doc: USING iceberg, MoR, bucket(64,id)") {
    val ddl = Schema.createTableDdl("lakehouse.silver.fhir_practitioner")
    ddl should include ("CREATE TABLE IF NOT EXISTS lakehouse.silver.fhir_practitioner")
    ddl should include ("USING iceberg")
    ddl should include ("PARTITIONED BY (bucket(64, id))")
    ddl should include ("'write.delete.mode' = 'merge-on-read'")
    ddl should include ("'write.update.mode' = 'merge-on-read'")
    ddl should include ("'write.merge.mode'  = 'merge-on-read'")
    ddl should include ("'format-version'    = '2'")
    // Key columns from the spec DDL must be present.
    Seq("id", "meta", "identifier", "active", "name", "telecom", "address",
        "gender", "birthDate", "qualification", "communication", "extension",
        "_silver_ingest_ts", "_src_bronze_table", "_src_event_ts",
        "_src_dataset_ver", "_hash_natural_key", "_is_deleted").foreach { c =>
      ddl should include (c)
    }
  }

  test("sparkSchema column order matches the DDL column order") {
    Schema.sparkSchema.fieldNames.toSeq shouldBe Seq(
      "id", "meta", "implicitRules", "language", "text", "identifier", "active",
      "name", "telecom", "address", "gender", "birthDate", "photo",
      "qualification", "communication", "extension",
      "_silver_ingest_ts", "_src_bronze_table", "_src_event_ts",
      "_src_dataset_ver", "_hash_natural_key", "_is_deleted"
    )
  }

  test("sparkSchema nested shapes are composed from the canonical FhirTypes") {
    def dt(name: String): DataType = Schema.sparkSchema(name).dataType
    dt("meta") shouldBe FhirTypes.resourceMeta
    dt("identifier") shouldBe FhirTypes.identifierArray
    dt("name") shouldBe FhirTypes.humanNameArray
    dt("telecom") shouldBe FhirTypes.contactPointArray
    dt("address") shouldBe FhirTypes.addressArray
    dt("extension") shouldBe FhirTypes.extensionArray
    dt("gender") shouldBe StringType
    dt("birthDate") shouldBe DateType
    dt("_is_deleted") shouldBe BooleanType
    // qualification: array of the composed qualification struct.
    dt("qualification") shouldBe ArrayType(Schema.qualificationStruct, containsNull = true)
  }

  test("Practitioner validation rules are registered in lakehouse-common") {
    val rules = FhirValidation.rulesFor("Practitioner")
    rules.map(_.message) should contain ("Practitioner.identifier must include an NPI")
    rules.map(_.message) should contain ("Practitioner.name is required (>=1)")
  }

  // ===========================================================================
  // 2. Mapping test (local Spark)
  // ===========================================================================

  test("buildPractitioner projects a Type-1 NPPES row into the FHIR shape") {
    val df = singleNppesRow(overrides = Map(
      "npi"                              -> "1234567893",
      "entity_type_code"                 -> "1",
      "provider_last_name_legal_name"    -> "SMITH",
      "provider_first_name"              -> "JANE",
      "provider_middle_name"             -> "Q",
      "provider_name_prefix_text"        -> "DR",
      "provider_credential_text"         -> "MD",
      "provider_sex_code"                -> "F",
      "employer_identification_number_ein" -> "123456789",
      "provider_first_line_business_mailing_address" -> "1 MAIN ST",
      "provider_business_mailing_address_city_name"  -> "RICHMOND",
      "provider_business_mailing_address_state_name" -> "VA",
      "provider_business_mailing_address_postal_code" -> "23219",
      "provider_business_mailing_address_telephone_number" -> "8045551212",
      "healthcare_provider_taxonomy_code_1" -> "207Q00000X",
      "provider_license_number_1"          -> "VA-12345",
      "provider_license_number_state_code_1" -> "VA",
      "healthcare_provider_primary_taxonomy_switch_1" -> "Y",
      "provider_enumeration_date"          -> "05/23/2006",
      "last_update_date"                   -> "07/08/2020"
    ))

    val out = Mapping.buildPractitioner(spark, df, catalog = "lakehouse")

    // Schema must match the target exactly (so it MERGEs cleanly).
    out.schema.fieldNames.toSeq shouldBe Schema.sparkSchema.fieldNames.toSeq

    val rows = out.collect()
    rows.length shouldBe 1
    val r = rows.head

    // id = NPI
    r.getAs[String]("id") shouldBe "1234567893"

    // gender F -> female
    r.getAs[String]("gender") shouldBe "female"

    // active = true (no deactivation), not soft-deleted
    r.getAs[Boolean]("active") shouldBe true
    r.getAs[Boolean]("_is_deleted") shouldBe false

    // envelope: source table + hash natural key present, src_event_ts carried.
    r.getAs[String]("_src_bronze_table") shouldBe "nppes_npi_monthly"
    Option(r.getAs[String]("_hash_natural_key")) should not be empty

    // meta.profile[0] = us-core-practitioner
    val meta = r.getAs[Row]("meta")
    meta.getAs[Seq[String]]("profile").head shouldBe Schema.UsCoreProfile
    meta.getAs[String]("versionId") shouldBe "1"

    // identifier[] contains the NPI (system us-npi) and the EIN.
    val identifiers = r.getAs[Seq[Row]]("identifier")
    val systems = identifiers.map(i => Option(i.getAs[String]("system")))
    systems should contain (Some("http://hl7.org/fhir/sid/us-npi"))
    systems should contain (Some("urn:oid:2.16.840.1.113883.4.4"))
    val npiIdent = identifiers.find(_.getAs[String]("system") == "http://hl7.org/fhir/sid/us-npi").get
    npiIdent.getAs[String]("value") shouldBe "1234567893"
    npiIdent.getAs[String]("use") shouldBe "official"

    // name[0] official: family SMITH, given [JANE, Q], suffix includes credential.
    val names = r.getAs[Seq[Row]]("name")
    val official = names.find(_.getAs[String]("use") == "official").get
    official.getAs[String]("family") shouldBe "SMITH"
    official.getAs[Seq[String]]("given") shouldBe Seq("JANE", "Q")
    official.getAs[Seq[String]]("prefix") shouldBe Seq("DR")
    official.getAs[Seq[String]]("suffix") should contain ("MD")

    // telecom[0] = work phone, rank 1.
    val telecom = r.getAs[Seq[Row]]("telecom")
    val phone = telecom.find(_.getAs[String]("system") == "phone").get
    phone.getAs[String]("value") shouldBe "8045551212"
    phone.getAs[String]("use") shouldBe "work"

    // address[0] = mailing address, city/state/postal.
    val address = r.getAs[Seq[Row]]("address")
    address.head.getAs[String]("city") shouldBe "RICHMOND"
    address.head.getAs[String]("state") shouldBe "VA"
    address.head.getAs[String]("postalCode") shouldBe "23219"

    // qualification[] has the taxonomy code with NUCC system.
    val quals = r.getAs[Seq[Row]]("qualification")
    quals should not be empty
    val codings = quals.flatMap { q =>
      val code = q.getAs[Row]("code")
      Option(code).map(_.getAs[Seq[Row]]("coding")).getOrElse(Seq.empty)
    }
    val taxCodes = codings.map(c => (Option(c.getAs[String]("system")), Option(c.getAs[String]("code"))))
    taxCodes should contain ((Some("http://nucc.org/provider-taxonomy"), Some("207Q00000X")))

    // This row passes the registered Practitioner validation (id + NPI + name).
    val (valid, dlq) = FhirValidation.partitionByResourceType(out, "Practitioner")
    valid.count() shouldBe 1L
    dlq.count() shouldBe 0L
  }

  test("a deactivated NPI is marked inactive + soft-deleted") {
    val df = singleNppesRow(overrides = Map(
      "npi"                           -> "1999999984",
      "entity_type_code"              -> "1",
      "provider_last_name_legal_name" -> "DOE",
      "provider_first_name"           -> "JOHN",
      "provider_sex_code"             -> "M",
      "healthcare_provider_taxonomy_code_1" -> "208D00000X",
      "npi_deactivation_date"         -> "01/15/2021"
    ))
    val r = Mapping.buildPractitioner(spark, df, "lakehouse").collect().head
    r.getAs[Boolean]("active") shouldBe false
    r.getAs[Boolean]("_is_deleted") shouldBe true
    r.getAs[String]("gender") shouldBe "male"
  }

  // ---------------------------------------------------------------------------
  // Fixture: a single all-null NPPES bronze row with the full sanitised column
  // set the mapper reads, plus the carried-through Bronze envelope columns.
  // ---------------------------------------------------------------------------

  private def singleNppesRow(overrides: Map[String, String]): org.apache.spark.sql.DataFrame = {
    val cols = nppesColumns
    val schema = StructType(
      cols.map(c => StructField(c, StringType, nullable = true)) ++ Seq(
        StructField(EnvelopeColumns.Bronze.SrcEventTs, TimestampType, nullable = true),
        StructField(EnvelopeColumns.Bronze.SrcDatasetVer, StringType, nullable = true)
      )
    )
    val values: Seq[Any] =
      cols.map(c => overrides.getOrElse(c, null)) ++ Seq(
        java.sql.Timestamp.valueOf("2020-07-08 00:00:00"),
        "2020-07"
      )
    val row = Row.fromSeq(values)
    spark.createDataFrame(java.util.Collections.singletonList(row), schema)
  }

  /**
   * The sanitised NPPES bronze column names the mapper references: the base
   * columns + the repeating taxonomy / taxonomy-group / other-identifier slots.
   * Matches the bronze ingestor's snake_case sanitisation of the CMS header.
   */
  private def nppesColumns: Seq[String] = {
    val base = Seq(
      "npi", "entity_type_code", "replacement_npi",
      "employer_identification_number_ein",
      "provider_organization_name_legal_business_name",
      "provider_last_name_legal_name", "provider_first_name", "provider_middle_name",
      "provider_name_prefix_text", "provider_name_suffix_text", "provider_credential_text",
      "provider_other_organization_name", "provider_other_organization_name_type_code",
      "provider_other_last_name", "provider_other_first_name", "provider_other_middle_name",
      "provider_other_name_prefix_text", "provider_other_name_suffix_text",
      "provider_other_credential_text", "provider_other_last_name_type_code",
      "provider_first_line_business_mailing_address",
      "provider_second_line_business_mailing_address",
      "provider_business_mailing_address_city_name",
      "provider_business_mailing_address_state_name",
      "provider_business_mailing_address_postal_code",
      "provider_business_mailing_address_country_code_if_outside_u_s",
      "provider_business_mailing_address_telephone_number",
      "provider_business_mailing_address_fax_number",
      "provider_enumeration_date", "last_update_date",
      "npi_deactivation_reason_code", "npi_deactivation_date", "npi_reactivation_date",
      "provider_sex_code",
      "is_sole_proprietor", "is_organization_subpart",
      "parent_organization_lbn", "parent_organization_tin",
      "certification_date"
    )
    val taxonomy = (1 to 15).flatMap { n =>
      Seq(
        s"healthcare_provider_taxonomy_code_$n",
        s"provider_license_number_$n",
        s"provider_license_number_state_code_$n",
        s"healthcare_provider_primary_taxonomy_switch_$n"
      )
    }
    val taxGroup = (1 to 15).map(n => s"healthcare_provider_taxonomy_group_$n")
    val otherIds = (1 to 50).flatMap { n =>
      Seq(
        s"other_provider_identifier_$n",
        s"other_provider_identifier_type_code_$n",
        s"other_provider_identifier_state_$n",
        s"other_provider_identifier_issuer_$n"
      )
    }
    base ++ taxonomy ++ taxGroup ++ otherIds
  }
}

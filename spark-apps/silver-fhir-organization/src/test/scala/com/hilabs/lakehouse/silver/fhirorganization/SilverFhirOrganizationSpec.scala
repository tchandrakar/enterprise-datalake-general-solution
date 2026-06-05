package com.hilabs.lakehouse.silver.fhirorganization

import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.hilabs.lakehouse.common.EnvelopeColumns
import com.hilabs.lakehouse.common.fhir.FhirValidation

/**
 * Unit tests for silver-fhir-organization — schema fidelity + the NPPES Type-2
 * Bronze -> FHIR Organization mapping. Runs against a local SparkSession; no
 * Iceberg catalog / cluster required.
 */
class SilverFhirOrganizationSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    spark = SparkSession.builder()
      .appName("silver-fhir-organization-spec")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
  }

  override def afterAll(): Unit =
    if (spark != null) spark.stop()

  // ---------------------------------------------------------------------------
  // Minimal Bronze NPPES fixture: only the columns the Type-2 mapping reads,
  // plus the two bronze-envelope columns it threads through. All string-typed,
  // exactly as the bronze layer lands them.
  // ---------------------------------------------------------------------------
  private val bronzeNppesCols: Seq[String] = Seq(
    "npi", "entity_type_code", "replacement_npi", "employer_identification_number_ein",
    "provider_organization_name_legal_business_name",
    "provider_other_organization_name", "provider_other_organization_name_type_code",
    "provider_first_line_business_mailing_address", "provider_second_line_business_mailing_address",
    "provider_business_mailing_address_city_name", "provider_business_mailing_address_state_name",
    "provider_business_mailing_address_postal_code",
    "provider_business_mailing_address_country_code_if_outside_u_s",
    "provider_business_mailing_address_telephone_number",
    "provider_business_mailing_address_fax_number",
    "provider_enumeration_date", "last_update_date",
    "npi_deactivation_reason_code", "npi_deactivation_date", "npi_reactivation_date",
    "authorized_official_last_name", "authorized_official_first_name", "authorized_official_middle_name",
    "authorized_official_title_or_position", "authorized_official_telephone_number",
    "authorized_official_name_prefix_text", "authorized_official_name_suffix_text",
    "authorized_official_credential_text",
    "is_organization_subpart", "parent_organization_lbn", "parent_organization_tin"
  ) ++
    (1 to 15).flatMap(n => Seq(
      s"healthcare_provider_taxonomy_code_$n",
      s"healthcare_provider_primary_taxonomy_switch_$n",
      s"healthcare_provider_taxonomy_group_$n")) ++
    (1 to 50).flatMap(n => Seq(
      s"other_provider_identifier_$n",
      s"other_provider_identifier_type_code_$n",
      s"other_provider_identifier_state_$n",
      s"other_provider_identifier_issuer_$n"))

  /** Build a one-row NPPES Type-2 bronze DataFrame from a value map (missing cols => null). */
  private def nppesRow(values: Map[String, String]): org.apache.spark.sql.DataFrame = {
    val businessFields = bronzeNppesCols.map(c => StructField(c, StringType, nullable = true))
    val envFields = Seq(
      StructField(EnvelopeColumns.Bronze.SrcEventTs,    TimestampType, nullable = true),
      StructField(EnvelopeColumns.Bronze.SrcDatasetVer, StringType,    nullable = true)
    )
    val schema = StructType(businessFields ++ envFields)
    val rowVals: Seq[Any] =
      bronzeNppesCols.map(c => values.getOrElse(c, null)) ++
        Seq(java.sql.Timestamp.valueOf("2024-05-01 00:00:00"), "2024-05")
    val row = Row.fromSeq(rowVals)
    spark.createDataFrame(spark.sparkContext.parallelize(Seq(row)), schema)
  }

  private val SrcBronze = "lakehouse.bronze.nppes_npi_monthly"

  // ===========================================================================
  // Schema fidelity
  // ===========================================================================

  "Schema.sparkSchema" should "match the CREATE TABLE DDL parsed by Spark" in {
    // Parse the DDL body's column list via Spark's DDL parser and compare the
    // resulting StructType field-by-field with the hand-composed sparkSchema.
    val ddlCols =
      """id STRING, meta STRUCT<versionId:STRING,lastUpdated:TIMESTAMP,source:STRING,profile:ARRAY<STRING>,security:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,tag:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>>,
        |implicitRules STRING, language STRING, text STRUCT<status:STRING,div:STRING>,
        |identifier ARRAY<STRUCT<use:STRING,type:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,text:STRING>,system:STRING,value:STRING,period:STRUCT<start:DATE,end:DATE>,assigner:STRUCT<reference:STRING,type:STRING,display:STRING>>>,
        |active BOOLEAN,
        |type ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,text:STRING>>,
        |name STRING, alias ARRAY<STRING>,
        |telecom ARRAY<STRUCT<system:STRING,value:STRING,use:STRING,rank:INT,period:STRUCT<start:DATE,end:DATE>>>,
        |address ARRAY<STRUCT<use:STRING,type:STRING,text:STRING,line:ARRAY<STRING>,city:STRING,district:STRING,state:STRING,postalCode:STRING,country:STRING,period:STRUCT<start:DATE,end:DATE>>>,
        |partOf STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>,
        |contact ARRAY<STRUCT<purpose:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,text:STRING>,name:STRUCT<use:STRING,text:STRING,family:STRING,given:ARRAY<STRING>,prefix:ARRAY<STRING>,suffix:ARRAY<STRING>,period:STRUCT<start:DATE,end:DATE>>,telecom:ARRAY<STRUCT<system:STRING,value:STRING,use:STRING,rank:INT,period:STRUCT<start:DATE,end:DATE>>>,address:STRUCT<use:STRING,type:STRING,text:STRING,line:ARRAY<STRING>,city:STRING,district:STRING,state:STRING,postalCode:STRING,country:STRING,period:STRUCT<start:DATE,end:DATE>>>>,
        |endpoint ARRAY<STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>>,
        |extension ARRAY<STRUCT<url:STRING,valueString:STRING,valueDecimal:DECIMAL(18,6),valueBoolean:BOOLEAN,valueInteger:INT,valueDate:DATE,valueDateTime:TIMESTAMP,valueCodeableConcept:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,text:STRING>,valueIdentifier:STRUCT<system:STRING,value:STRING>,valueQuantity:STRUCT<value:DECIMAL(18,6),comparator:STRING,unit:STRING,system:STRING,code:STRING>,valueMoney:STRUCT<value:DECIMAL(18,2),currency:STRING>>>,
        |_silver_ingest_ts TIMESTAMP, _src_bronze_table STRING, _src_event_ts TIMESTAMP, _src_dataset_ver STRING, _hash_natural_key STRING, _is_deleted BOOLEAN""".stripMargin

    val fromDdl = StructType.fromDDL(ddlCols)
    val expected = Schema.sparkSchema

    fromDdl.fieldNames.toSeq shouldBe expected.fieldNames.toSeq
    // Compare each field's datatype (ignoring nullability — Schema is nullable
    // everywhere by design, DDL marks only `id` NOT NULL).
    fromDdl.fields.zip(expected.fields).foreach { case (a, b) =>
      withClue(s"field ${a.name}: ") { a.dataType shouldBe b.dataType }
    }
  }

  it should "carry the six silver-envelope columns last, in the documented order" in {
    Schema.columnNames.takeRight(6) shouldBe Seq(
      "_silver_ingest_ts", "_src_bronze_table", "_src_event_ts",
      "_src_dataset_ver", "_hash_natural_key", "_is_deleted")
  }

  it should "emit a CREATE TABLE DDL that is merge-on-read, format-version 2, bucketed by id" in {
    val ddl = Schema.createTableDdl("lakehouse.silver.fhir_organization")
    ddl should include ("CREATE TABLE IF NOT EXISTS lakehouse.silver.fhir_organization")
    ddl should include ("PARTITIONED BY (bucket(32, id))")
    ddl should include ("'write.merge.mode'='merge-on-read'")
    ddl should include ("'format-version'='2'")
  }

  // ===========================================================================
  // Mapping: NPPES Type-2 -> Organization
  // ===========================================================================

  "nppesType2ToOrganization" should "project a Type-2 NPI into a US-Core-valid Organization" in {
    val df = nppesRow(Map(
      "npi"                                              -> "1234567893",
      "entity_type_code"                                 -> "2",
      "employer_identification_number_ein"               -> "12-3456789",
      "provider_organization_name_legal_business_name"   -> "ACME HEALTH SYSTEM LLC",
      "provider_first_line_business_mailing_address"     -> "100 MAIN ST",
      "provider_business_mailing_address_city_name"      -> "RICHMOND",
      "provider_business_mailing_address_state_name"     -> "VA",
      "provider_business_mailing_address_postal_code"    -> "23219",
      "provider_business_mailing_address_telephone_number" -> "8045551212",
      "healthcare_provider_taxonomy_code_1"              -> "282N00000X",
      "healthcare_provider_primary_taxonomy_switch_1"    -> "Y",
      "authorized_official_last_name"                    -> "DOE",
      "authorized_official_first_name"                   -> "JANE",
      "authorized_official_title_or_position"            -> "CEO",
      "other_provider_identifier_1"                      -> "MED12345",
      "other_provider_identifier_type_code_1"            -> "06",
      "is_organization_subpart"                          -> "N"
    ))

    val projected = Mapping.nppesType2ToOrganization(df, SrcBronze)

    // Schema must match the target exactly (so the MERGE binds without casts).
    projected.schema.fieldNames.toSeq shouldBe Schema.columnNames

    val r = projected.collect().head

    // Spark returns array columns as scala.collection.mutable.ArraySeq under
    // Scala 2.13; read them as collection.Seq and normalise to immutable.
    def arr[A](row: Row, field: String): Seq[A] =
      Option(row.getAs[scala.collection.Seq[A]](field)).map(_.toSeq).getOrElse(Seq.empty)

    // id + name + active
    r.getAs[String]("id") shouldBe "1234567893"
    r.getAs[String]("name") shouldBe "ACME HEALTH SYSTEM LLC"
    r.getAs[Boolean]("active") shouldBe true

    // meta.profile[0] = us-core-organization, versionId = 1, source = bronze fqn
    val meta = r.getAs[Row]("meta")
    meta.getAs[String]("versionId") shouldBe "1"
    meta.getAs[String]("source") shouldBe SrcBronze
    arr[String](meta, "profile") should contain (Mapping.ProfileUrl)

    // identifier[] contains the NPI (system=us-npi) AND the EIN (system=oid EIN)
    val idents = arr[Row](r, "identifier")
    val systems = idents.map(_.getAs[String]("system"))
    systems should contain ("http://hl7.org/fhir/sid/us-npi")
    systems should contain ("urn:oid:2.16.840.1.113883.4.4")
    // the Medicare "other id" (type 06) maps to the medicare-id system
    systems should contain ("http://cms.gov/identifiers/medicare-id")
    val npiIdent = idents.find(_.getAs[String]("system") == "http://hl7.org/fhir/sid/us-npi").get
    npiIdent.getAs[String]("value") shouldBe "1234567893"

    // type[0] is the NUCC taxonomy code
    val types = arr[Row](r, "type")
    val firstCoding = arr[Row](types.head, "coding").head
    firstCoding.getAs[String]("system") shouldBe "http://nucc.org/provider-taxonomy"
    firstCoding.getAs[String]("code") shouldBe "282N00000X"

    // address[0]
    val addr = arr[Row](r, "address").head
    arr[String](addr, "line") shouldBe Seq("100 MAIN ST")
    addr.getAs[String]("city") shouldBe "RICHMOND"
    addr.getAs[String]("state") shouldBe "VA"
    addr.getAs[String]("postalCode") shouldBe "23219"

    // telecom[0] = phone
    val tel = arr[Row](r, "telecom")
    tel.head.getAs[String]("system") shouldBe "phone"
    tel.head.getAs[String]("value") shouldBe "8045551212"

    // contact[0] = authorized official
    val contact = arr[Row](r, "contact").head
    contact.getAs[Row]("name").getAs[String]("family") shouldBe "DOE"

    // envelope: natural key hash present, not deleted, src table stamped
    r.getAs[String](EnvelopeColumns.Silver.SrcBronzeTable) shouldBe SrcBronze
    r.getAs[Boolean](EnvelopeColumns.Silver.IsDeleted) shouldBe false
    Option(r.getAs[String](EnvelopeColumns.Silver.HashNaturalKey)).map(_.length) shouldBe Some(64) // sha2-256 hex
  }

  it should "pass the US Core Organization validation rules" in {
    val df = nppesRow(Map(
      "npi"                                            -> "1999999984",
      "entity_type_code"                               -> "2",
      "provider_organization_name_legal_business_name" -> "BETA CLINIC INC",
      "provider_first_line_business_mailing_address"   -> "1 OAK AVE",
      "provider_business_mailing_address_state_name"   -> "NC"
    ))
    val projected = Mapping.nppesType2ToOrganization(df, SrcBronze)
    val (valid, dlq) = FhirValidation.partition(projected, FhirValidation.organizationRules)
    valid.count() shouldBe 1
    dlq.count() shouldBe 0
  }

  it should "mark a deactivated org inactive and tombstoned" in {
    val df = nppesRow(Map(
      "npi"                                            -> "1888888883",
      "entity_type_code"                               -> "2",
      "provider_organization_name_legal_business_name" -> "GONE HEALTH LLC",
      "provider_business_mailing_address_state_name"   -> "TX",
      "npi_deactivation_date"                          -> "01/15/2023"
    ))
    val r = Mapping.nppesType2ToOrganization(df, SrcBronze).collect().head
    r.getAs[Boolean]("active") shouldBe false
    r.getAs[Boolean](EnvelopeColumns.Silver.IsDeleted) shouldBe true
  }

  it should "drop Type-1 (individual) NPPES rows" in {
    val df = nppesRow(Map(
      "npi"              -> "1777777778",
      "entity_type_code" -> "1",
      "provider_organization_name_legal_business_name" -> null
    ))
    Mapping.nppesType2ToOrganization(df, SrcBronze).count() shouldBe 0
  }
}

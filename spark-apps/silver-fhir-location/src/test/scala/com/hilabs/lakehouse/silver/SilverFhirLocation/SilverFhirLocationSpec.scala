package com.hilabs.lakehouse.silver.SilverFhirLocation

import org.apache.spark.sql.types.{ArrayType, StructType}
import org.apache.spark.sql.{Row, SparkSession}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * Schema + mapping guardrails for silver-fhir-location.
 *
 * Uses a local[2] SparkSession (no Iceberg catalog / no cluster) so the mapping
 * expressions actually execute against tiny in-memory NPPES-shaped rows. The
 * intent is to lock in:
 *   - the DDL faithfully reproduces the doc (partition spec, MoR props),
 *   - the Spark StructType matches the DDL's notable shapes (single `address`
 *     struct, envelope columns),
 *   - the Bronze->FHIR Location column map produces the right id, identifier,
 *     status, address, managingOrganization (Type 2 vs Type 1) and natural-key
 *     hash, and that the projected frame's schema is exactly Schema.sparkSchema,
 *   - the streaming transform's public contract (keys, resource type, target,
 *     sources, MERGE shape).
 */
class SilverFhirLocationSpec extends AnyFunSuite with Matchers with BeforeAndAfterAll {

  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    spark = SparkSession.builder()
      .appName("silver-fhir-location-test")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
  }

  override def afterAll(): Unit =
    if (spark != null) spark.stop()

  // ===========================================================================
  // (1) DDL faithfulness
  // ===========================================================================

  test("createTableDdl is faithful to docs/03-fhir-silver-1-nppes-to-fhir.md") {
    val ddl = Schema.createTableDdl("lakehouse.silver.fhir_location")

    ddl should include ("CREATE TABLE IF NOT EXISTS lakehouse.silver.fhir_location")
    ddl should include ("USING iceberg")
    // Partition spec verbatim from the doc.
    ddl should include ("PARTITIONED BY (truncate(2, address.state), bucket(32, id))")
    // Merge-on-read table properties.
    ddl should include ("'write.delete.mode'='merge-on-read'")
    ddl should include ("'write.update.mode'='merge-on-read'")
    ddl should include ("'write.merge.mode'='merge-on-read'")
    ddl should include ("'format-version'='2'")
    ddl should include ("'commit.retry.num-retries'='5'")
    // id is NOT NULL and the envelope columns are present.
    ddl should include ("id              STRING NOT NULL")
    Seq("_silver_ingest_ts", "_src_bronze_table", "_src_event_ts",
        "_src_dataset_ver", "_hash_natural_key", "_is_deleted")
      .foreach(c => ddl should include (c))
    // A single address struct (Location.address is 0..1, not an array).
    ddl should include ("address         STRUCT<use:STRING")
  }

  // ===========================================================================
  // (2) Spark StructType shape
  // ===========================================================================

  test("sparkSchema top-level fields and notable shapes match the DDL") {
    val s = Schema.sparkSchema

    // address is a single STRUCT (0..1) — NOT an array.
    s("address").dataType shouldBe a [StructType]
    // alias / telecom / identifier / type / endpoint / extension are arrays.
    s("alias").dataType      shouldBe a [ArrayType]
    s("telecom").dataType    shouldBe a [ArrayType]
    s("identifier").dataType shouldBe a [ArrayType]
    s("type").dataType       shouldBe a [ArrayType]
    s("endpoint").dataType   shouldBe a [ArrayType]
    s("extension").dataType  shouldBe a [ArrayType]

    // Envelope columns exist with the right names, in order at the tail.
    val names = s.fieldNames
    names.takeRight(6).toSeq shouldBe Seq(
      "_silver_ingest_ts", "_src_bronze_table", "_src_event_ts",
      "_src_dataset_ver", "_hash_natural_key", "_is_deleted"
    )
    // id is first.
    names.head shouldBe "id"
  }

  // ===========================================================================
  // (3) Mapping unit test — primary practice (seq=0)
  // ===========================================================================

  /** Build a minimal NPPES-anchor DataFrame with just the columns the map reads. */
  private def nppesAnchorDF(): org.apache.spark.sql.DataFrame = {
    import spark.implicits._
    // (npi, entity_type_code, line1, line2, city, state, postal, country,
    //  phone, fax, enum_date, last_update, deact_date, react_date,
    //  _src_event_ts (string), _src_dataset_ver)
    val rows = Seq(
      // Type 2 organization, active.
      ("1003000126", "2", "100 MAIN ST", "STE 5", "RICHMOND", "VA", "23219", "",
        "8045551212", "8045551213", "01/01/2010", "06/01/2024", "", "",
        "2024-06-01T00:00:00Z", "nppes-2024-06"),
      // Type 1 individual, deactivated (no reactivation).
      ("1003000217", "1", "200 OAK AVE", "", "DURHAM", "NC", "27701", "",
        "9195551212", "", "02/02/2012", "06/01/2024", "03/03/2023", "",
        "2024-06-01T00:00:00Z", "nppes-2024-06")
    )
    rows.toDF(
      "npi", "entity_type_code",
      "provider_first_line_business_practice_location_address",
      "provider_second_line_business_practice_location_address",
      "provider_business_practice_location_address_city_name",
      "provider_business_practice_location_address_state_name",
      "provider_business_practice_location_address_postal_code",
      "provider_business_practice_location_address_country_code_if_outside_u_s",
      "provider_business_practice_location_address_telephone_number",
      "provider_business_practice_location_address_fax_number",
      "provider_enumeration_date",
      "last_update_date",
      "npi_deactivation_date",
      "npi_reactivation_date",
      "_src_event_ts",
      "_src_dataset_ver"
    )
  }

  test("primary mapping: id, identifier NPI, address, status, managingOrganization, envelope") {
    val out = Mapping.buildPrimaryOnly(nppesAnchorDF(), "lakehouse.bronze.nppes_npi_monthly")

    // Projected schema is EXACTLY the target table schema (Iceberg-mergeable).
    out.schema.fieldNames.toSeq shouldBe Schema.sparkSchema.fieldNames.toSeq

    val byId = out.collect().map(r => r.getAs[String]("id") -> r).toMap

    // ----- Type 2 org row -----
    val org = byId("nppes-pl-1003000126-0")
    org.getAs[String]("status") shouldBe "active"
    org.getAs[String]("mode")   shouldBe "instance"

    // identifier[0] is the NPI with the us-npi system.
    val idents = org.getAs[Seq[Row]]("identifier")
    idents should have size 1
    idents.head.getAs[String]("system") shouldBe "http://hl7.org/fhir/sid/us-npi"
    idents.head.getAs[String]("value")  shouldBe "1003000126"

    // address is a single struct with the expected fields.
    val addr = org.getAs[Row]("address")
    addr.getAs[String]("state")      shouldBe "VA"
    addr.getAs[String]("city")       shouldBe "RICHMOND"
    addr.getAs[String]("postalCode") shouldBe "23219"
    addr.getAs[String]("country")    shouldBe "US"          // blank -> US default
    addr.getAs[Seq[String]]("line")  shouldBe Seq("100 MAIN ST", "STE 5")

    // physicalType = Building.
    val pt = org.getAs[Row]("physicalType")
    pt.getAs[Seq[Row]]("coding").head.getAs[String]("code") shouldBe "bu"

    // managingOrganization present for the Type 2 NPI.
    val mo = org.getAs[Row]("managingOrganization")
    mo should not be null
    mo.getAs[String]("reference") shouldBe "Organization/1003000126"

    // telecom: phone (rank 1) + fax.
    val tel = org.getAs[Seq[Row]]("telecom")
    tel.map(_.getAs[String]("system")).toSet shouldBe Set("phone", "fax")

    // envelope hash = sha256("<NPI>:<seq>").
    val expectedHash =
      java.security.MessageDigest.getInstance("SHA-256")
        .digest("1003000126:0".getBytes("UTF-8"))
        .map("%02x".format(_)).mkString
    org.getAs[String]("_hash_natural_key") shouldBe expectedHash
    org.getAs[Boolean]("_is_deleted") shouldBe false
    org.getAs[String]("_src_bronze_table") shouldBe "lakehouse.bronze.nppes_npi_monthly"

    // ----- Type 1 individual row (deactivated) -----
    val ind = byId("nppes-pl-1003000217-0")
    ind.getAs[String]("status")    shouldBe "inactive"      // deactivation date set
    ind.getAs[Boolean]("_is_deleted") shouldBe true
    // No managingOrganization for a Type 1 individual.
    ind.getAs[Row]("managingOrganization") shouldBe null
    ind.getAs[Row]("address").getAs[String]("state") shouldBe "NC"
  }

  // ===========================================================================
  // (4) Mapping unit test — secondary practice locations (seq>=1)
  // ===========================================================================

  private def praclocDF(): org.apache.spark.sql.DataFrame = {
    import spark.implicits._
    // Two secondary locations for the same NPI -> seq 1 and 2 (order by hash).
    val rows = Seq(
      ("1003000126", "10 ELM ST", "", "RICHMOND", "VA", "23220", "", "8045550001", "", ""),
      ("1003000126", "20 PINE ST", "FL 2", "NORFOLK", "VA", "23510", "", "8045550002", "x12", "8045550003")
    )
    rows.toDF(
      "npi",
      "provider_secondary_practice_location_address_address_line_1",
      "provider_secondary_practice_location_address_address_line_2",
      "provider_secondary_practice_location_address_city_name",
      "provider_secondary_practice_location_address_state_name",
      "provider_secondary_practice_location_address_postal_code",
      "provider_secondary_practice_location_address_country_code_if_outside_u_s",
      "provider_secondary_practice_location_address_telephone_number",
      "provider_secondary_practice_location_address_telephone_extension",
      "provider_practice_location_address_fax_number"
    )
  }

  test("secondary mapping: deterministic seq>=1 ids + managingOrganization from anchor status") {
    val anchorStatus = Mapping.npiStatusFrame(Mapping.normalizePrimary(nppesAnchorDF()))
    val out = Mapping.buildSecondary(
      spark, praclocDF(), anchorStatus, "lakehouse.bronze.nppes_npi_monthly")

    out.schema.fieldNames.toSeq shouldBe Schema.sparkSchema.fieldNames.toSeq

    val ids = out.collect().map(_.getAs[String]("id")).toSet
    // Exactly seq 1 and 2 for the NPI, never seq 0 (that is the primary).
    ids shouldBe Set("nppes-pl-1003000126-1", "nppes-pl-1003000126-2")

    // The NPI is Type 2 in the anchor, so secondary locations carry the org ref.
    out.collect().foreach { r =>
      r.getAs[Row]("managingOrganization").getAs[String]("reference") shouldBe "Organization/1003000126"
      r.getAs[String]("status") shouldBe "active"
      r.getAs[Row]("address").getAs[String]("state") shouldBe "VA"
    }
  }

  test("seq assignment is deterministic across re-runs of the same snapshot") {
    val run1 = Mapping.normalizeSecondary(praclocDF())
      .select("n_npi", "n_seq", "n_line1").collect()
      .map(r => (r.getString(0), r.getInt(1), r.getString(2))).toSet
    val run2 = Mapping.normalizeSecondary(praclocDF())
      .select("n_npi", "n_seq", "n_line1").collect()
      .map(r => (r.getString(0), r.getInt(1), r.getString(2))).toSet
    run1 shouldBe run2
  }

  // ===========================================================================
  // (5) Streaming transform contract
  // ===========================================================================

  test("transform advertises the right resource, target, keys, sources") {
    val t = new LocationTransform()
    t.resourceType        shouldBe "Location"
    t.targetTable         shouldBe "fhir_location"
    t.usCoreProfile       shouldBe Some(Schema.ProfileUrl)
    t.businessKeys        shouldBe Seq("id")
    t.bronzeSources.head  shouldBe "nppes_npi_monthly"            // anchor first
    t.bronzeSources       should contain ("nppes_practice_location")
    t.queryName           shouldBe "silver-fhir-location"
  }

  test("mergeSql is well-formed: MERGE on id, tombstone DELETE, versionId bump, status tombstone") {
    val t = new LocationTransform()
    // Non-key columns as the base trait would compute them (all but the key).
    val nonKey = Schema.ColumnOrder.filterNot(_ == "id")
    val sql = t.mergeSql("__src", "lakehouse.silver.fhir_location", nonKey)

    sql should include ("MERGE INTO lakehouse.silver.fhir_location AS tgt")
    sql should include ("ON tgt.id = src.id")
    sql should include ("WHEN MATCHED AND src._is_deleted = true THEN DELETE")
    sql should include ("WHEN NOT MATCHED THEN INSERT *")
    // versionId is incremented on MATCH.
    sql should include ("cast(cast(coalesce(tgt.meta.versionId,'0') as int) + 1 as string)")
    // status forced to inactive on tombstone.
    sql should include ("'inactive'")
    // out-of-order guard present.
    sql should include ("src._src_event_ts >= tgt._src_event_ts")
    // a representative payload column is copied generically.
    sql should include ("tgt.address = src.address")
  }
}

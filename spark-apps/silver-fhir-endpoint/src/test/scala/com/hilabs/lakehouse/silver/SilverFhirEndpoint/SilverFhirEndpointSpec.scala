package com.hilabs.lakehouse.silver.SilverFhirEndpoint

import org.apache.spark.sql.types._
import org.apache.spark.sql.{Row, SparkSession}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.hilabs.lakehouse.common.EnvelopeColumns
import com.hilabs.lakehouse.common.fhir.{FhirTypes, FhirValidation}

/**
 * Schema + mapping unit tests for silver-fhir-endpoint.
 *
 * A local single-JVM SparkSession is enough — no Iceberg catalog / cluster is
 * needed because [[Mapping.project]] is a pure DataFrame transform. The DDL and
 * contract assertions need no Spark at all.
 *
 * Coverage:
 *   - DDL faithfulness: profile, partition spec, MoR props, every documented
 *     Endpoint column + the six silver-envelope columns.
 *   - Spark schema mirror matches the canonical FhirTypes datatypes and is the
 *     exact MERGE projection shape.
 *   - Bronze -> FHIR mapping on a synthetic nppes_endpoint micro-batch:
 *     id format, NPI identifier, connectionType code mapping, status, address,
 *     managingOrganization reference, payloadType / payloadMimeType derivation,
 *     natural-key hash, and the envelope columns.
 *   - FhirValidation routes a structurally-broken row to the DLQ.
 */
class SilverFhirEndpointSpec extends AnyFunSuite with Matchers with BeforeAndAfterAll {

  // ---------------------------------------------------------------------------
  // Local Spark
  // ---------------------------------------------------------------------------
  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    spark = SparkSession
      .builder()
      .appName("silver-fhir-endpoint-test")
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
  // Synthetic Bronze nppes_endpoint micro-batch (sanitised snake_case + envelope)
  // ---------------------------------------------------------------------------

  /** The 19 sanitised Bronze columns, all StringType, plus the two passthrough
    * envelope columns the silver projection forwards. */
  private val bronzeSchema: StructType = StructType(Seq(
    StructField(Mapping.B.Npi, StringType),
    StructField(Mapping.B.EndpointType, StringType),
    StructField(Mapping.B.EndpointTypeDescription, StringType),
    StructField(Mapping.B.Endpoint, StringType),
    StructField(Mapping.B.Affiliation, StringType),
    StructField(Mapping.B.EndpointDescription, StringType),
    StructField(Mapping.B.AffiliationLegalBusinessName, StringType),
    StructField(Mapping.B.UseCode, StringType),
    StructField(Mapping.B.UseDescription, StringType),
    StructField(Mapping.B.OtherUseDescription, StringType),
    StructField(Mapping.B.ContentType, StringType),
    StructField(Mapping.B.ContentDescription, StringType),
    StructField(Mapping.B.OtherContentDescription, StringType),
    StructField(Mapping.B.AffiliationAddressLineOne, StringType),
    StructField(Mapping.B.AffiliationAddressLineTwo, StringType),
    StructField(Mapping.B.AffiliationAddressCity, StringType),
    StructField(Mapping.B.AffiliationAddressState, StringType),
    StructField(Mapping.B.AffiliationAddressCountry, StringType),
    StructField(Mapping.B.AffiliationAddressPostalCode, StringType),
    StructField(EnvelopeColumns.Bronze.SrcEventTs, TimestampType),
    StructField(EnvelopeColumns.Bronze.SrcDatasetVer, StringType)
  ))

  private def ts(s: String): java.sql.Timestamp = java.sql.Timestamp.valueOf(s)

  private def sampleRows: Seq[Row] = Seq(
    // A FHIR REST endpoint with a CCDA payload + affiliation address.
    Row(
      "1234567890", "FHIR", "FHIR R4 REST API",
      "https://fhir.example.org/r4", "Y", "Acme FHIR Gateway",
      "Acme Health System", "WORK", "Work endpoint", null,
      "CCDA", "Consolidated CDA", null,
      "100 Main St", "Suite 4", "Richmond", "VA", "US", "23219",
      ts("2024-11-01 00:00:00"), "2024-11"
    ),
    // A DIRECT messaging endpoint, no affiliation address, FHIR content.
    Row(
      "1234567890", "DIRECT", "Direct Secure Messaging",
      "mailto:provider@direct.example.org", "N", null,
      null, null, null, null,
      "FHIR", "FHIR Bundle", null,
      null, null, null, null, null, null,
      ts("2024-11-01 00:00:00"), "2024-11"
    ),
    // A second NPI with a SOAP endpoint (drives connectionType=hl7-fhir-msg).
    Row(
      "9876543210", "SOAP", "SOAP Web Service",
      "https://soap.example.org/svc", "Y", "Beta Clinic",
      "Beta Clinic LLC", "PUB", null, null,
      null, null, null,
      null, null, null, null, null, null,
      ts("2024-11-01 00:00:00"), "2024-11"
    )
  )

  private def bronzeDF =
    spark.createDataFrame(spark.sparkContext.parallelize(sampleRows), bronzeSchema)

  private val SrcBronzeFqn = "lakehouse.bronze.nppes_endpoint"

  private def projected = Mapping.project(bronzeDF, SrcBronzeFqn)

  // ===========================================================================
  // DDL / contract (no Spark)
  // ===========================================================================

  test("table identity: name, resource type, US Core profile") {
    Schema.TableName shouldBe "fhir_endpoint"
    Schema.ResourceType shouldBe "Endpoint"
    Schema.UsCoreProfile shouldBe "http://hl7.org/fhir/us/core/StructureDefinition/us-core-endpoint"
    EndpointTransform.targetTable shouldBe "fhir_endpoint"
    EndpointTransform.resourceType shouldBe "Endpoint"
    EndpointTransform.usCoreProfile shouldBe Some(Schema.UsCoreProfile)
  }

  test("anchor bronze source is bronze.nppes_endpoint and business key is id") {
    EndpointTransform.bronzeSources shouldBe Seq("nppes_endpoint")
    EndpointTransform.businessKeys shouldBe Seq("id")
    EndpointTransform.queryName shouldBe "silver-fhir-endpoint"
  }

  test("CREATE TABLE DDL is faithful to the doc: iceberg, MoR, bucket(32,id), all columns") {
    val ddl = Schema.createTableSql("lakehouse.silver.fhir_endpoint")
    ddl should include ("CREATE TABLE IF NOT EXISTS lakehouse.silver.fhir_endpoint")
    ddl should include ("USING iceberg")
    ddl should include ("PARTITIONED BY (bucket(32, id))")
    // MoR table properties
    ddl should include ("'write.delete.mode'='merge-on-read'")
    ddl should include ("'write.update.mode'='merge-on-read'")
    ddl should include ("'write.merge.mode'='merge-on-read'")
    ddl should include ("'format-version'='2'")
    ddl should include ("'commit.retry.num-retries'='5'")
    ddl should include ("'write.target-file-size-bytes'='134217728'")
    // id is NOT NULL in the storage table.
    ddl should include ("id              STRING NOT NULL")
    // Every documented Endpoint root element is present in the DDL.
    Seq(
      "meta", "implicitRules", "language", "text", "identifier", "status",
      "connectionType", "name", "managingOrganization", "contact", "period",
      "payloadType", "payloadMimeType", "address", "header", "extension"
    ).foreach { c => withClue(s"missing column $c: ") { ddl should include (c) } }
    // The six silver-envelope columns.
    Seq("_silver_ingest_ts", "_src_bronze_table", "_src_event_ts",
        "_src_dataset_ver", "_hash_natural_key", "_is_deleted")
      .foreach { c => withClue(s"missing envelope column $c: ") { ddl should include (c) } }
  }

  test("Spark schema mirror matches canonical FhirTypes datatypes") {
    val s = Schema.sparkSchema
    s("id").dataType shouldBe StringType
    s("meta").dataType shouldBe FhirTypes.resourceMeta
    s("text").dataType shouldBe FhirTypes.narrative
    s("identifier").dataType shouldBe FhirTypes.identifierArray
    s("connectionType").dataType shouldBe FhirTypes.coding
    s("managingOrganization").dataType shouldBe FhirTypes.reference
    s("contact").dataType shouldBe FhirTypes.contactPointArray
    s("period").dataType shouldBe FhirTypes.periodDateTime
    s("payloadType").dataType shouldBe FhirTypes.codeableConceptArray
    s("payloadMimeType").dataType shouldBe ArrayType(StringType, containsNull = true)
    s("address").dataType shouldBe StringType
    s("header").dataType shouldBe ArrayType(StringType, containsNull = true)
    s("extension").dataType shouldBe FhirTypes.extensionArray
    // Envelope datatypes
    s("_silver_ingest_ts").dataType shouldBe TimestampType
    s("_src_event_ts").dataType shouldBe TimestampType
    s("_is_deleted").dataType shouldBe BooleanType
  }

  // ===========================================================================
  // Mapping (local Spark)
  // ===========================================================================

  test("projected DataFrame schema equals the canonical Schema.sparkSchema (MERGE-compatible)") {
    // Field names + types + order must match so the MERGE lands without a
    // round-trip. Nullability is intentionally normalised away: FhirColumns
    // builders mark literal-sourced leaves (e.g. a `lit("system")`) non-nullable,
    // while the canonical FhirTypes schema is nullable-everywhere; Iceberg's MERGE
    // coerces nullability, so equality on the *base* datatypes is what matters.
    val got = normNull(projected.schema).asInstanceOf[StructType]
    val want = normNull(Schema.sparkSchema).asInstanceOf[StructType]
    got.fieldNames.toSeq shouldBe want.fieldNames.toSeq
    got.fields.zip(want.fields).foreach { case (a, b) =>
      withClue(s"datatype mismatch on column ${a.name}:\n  got=${a.dataType}\n  want=${b.dataType}\n") {
        a.dataType shouldBe b.dataType
      }
    }
  }

  /** Recursively rewrite every nullable flag to `true` so two schemas can be
    * compared on structure + base datatypes alone. */
  private def normNull(dt: DataType): DataType = dt match {
    case s: StructType =>
      StructType(s.fields.map(f => StructField(f.name, normNull(f.dataType), nullable = true)))
    case a: ArrayType =>
      ArrayType(normNull(a.elementType), containsNull = true)
    case m: MapType =>
      MapType(normNull(m.keyType), normNull(m.valueType), valueContainsNull = true)
    case other => other
  }

  test("row count is preserved 1:1 from Bronze") {
    projected.count() shouldBe sampleRows.size.toLong
  }

  test("id is nppes-ep-<NPI>-<seq> and unique within an NPI") {
    val ids = projected.select("id").collect().map(_.getString(0)).toSeq
    all(ids) should startWith("nppes-ep-")
    // NPI 1234567890 has two endpoints -> seqs 0 and 1, both prefixed by the NPI.
    val npi1 = ids.filter(_.startsWith("nppes-ep-1234567890-")).sorted
    npi1 should have size 2
    npi1 should contain ("nppes-ep-1234567890-0")
    npi1 should contain ("nppes-ep-1234567890-1")
    // ids are globally unique
    ids.distinct should have size ids.size
  }

  test("identifier[0] is the NPI with the us-npi system and use=official") {
    val r = firstRowForUrl("https://fhir.example.org/r4")
    val identifier = r.getSeq[Row](r.fieldIndex("identifier"))
    identifier should have size 1
    val id0 = identifier.head
    id0.getAs[String]("system") shouldBe "http://hl7.org/fhir/sid/us-npi"
    id0.getAs[String]("value") shouldBe "1234567890"
    id0.getAs[String]("use") shouldBe "official"
  }

  test("connectionType maps NPPES endpoint types to the FHIR connection-type code") {
    typeCodeFor("https://fhir.example.org/r4") shouldBe "hl7-fhir-rest"   // FHIR
    typeCodeFor("mailto:provider@direct.example.org") shouldBe "direct-project" // DIRECT
    typeCodeFor("https://soap.example.org/svc") shouldBe "hl7-fhir-msg"   // SOAP
    // connectionType.system is the FHIR endpoint-connection-type CodeSystem.
    val r = firstRowForUrl("https://soap.example.org/svc")
    val ct = r.getAs[Row]("connectionType")
    ct.getAs[String]("system") shouldBe Mapping.EndpointConnectionTypeSystem
    ct.getAs[String]("display") shouldBe "SOAP Web Service"
  }

  test("status defaults to active and address carries the endpoint URL") {
    val r = firstRowForUrl("https://fhir.example.org/r4")
    r.getAs[String]("status") shouldBe "active"
    r.getAs[String]("address") shouldBe "https://fhir.example.org/r4"
    r.getAs[Boolean](EnvelopeColumns.Silver.IsDeleted) shouldBe false
  }

  test("managingOrganization references Organization/<NPI> with us-npi identifier + display") {
    val r = firstRowForUrl("https://fhir.example.org/r4")
    val mo = r.getAs[Row]("managingOrganization")
    mo.getAs[String]("reference") shouldBe "Organization/1234567890"
    mo.getAs[String]("type") shouldBe "Organization"
    mo.getAs[String]("display") shouldBe "Acme Health System"
    val idn = mo.getAs[Row]("identifier")
    idn.getAs[String]("system") shouldBe "http://hl7.org/fhir/sid/us-npi"
    idn.getAs[String]("value") shouldBe "1234567890"
  }

  test("payloadType carries raw content type + IHE system; payloadMimeType derived") {
    // CCDA -> xml mime types
    val ccda = firstRowForUrl("https://fhir.example.org/r4")
    val pt = ccda.getSeq[Row](ccda.fieldIndex("payloadType"))
    pt should have size 1
    val coding0 = pt.head.getSeq[Row](pt.head.fieldIndex("coding")).head
    coding0.getAs[String]("system") shouldBe Mapping.IheContentTypeSystem
    coding0.getAs[String]("code") shouldBe "CCDA"
    pt.head.getAs[String]("text") shouldBe "Consolidated CDA"
    ccda.getSeq[String](ccda.fieldIndex("payloadMimeType")).toSet shouldBe
      Set("application/xml", "text/xml")

    // FHIR -> fhir mime types
    val fhir = firstRowForUrl("mailto:provider@direct.example.org")
    fhir.getSeq[String](fhir.fieldIndex("payloadMimeType")).toSet shouldBe
      Set("application/fhir+json", "application/fhir+xml")
  }

  test("name falls back from Endpoint Description to affiliation LBN") {
    // DIRECT row has no description -> name should be NULL here (no LBN either).
    firstRowForUrl("mailto:provider@direct.example.org").getAs[String]("name") shouldBe null
    // FHIR row has an explicit description.
    firstRowForUrl("https://fhir.example.org/r4").getAs[String]("name") shouldBe "Acme FHIR Gateway"
  }

  test("affiliation flag + address are stashed as round-trippable extensions") {
    val r = firstRowForUrl("https://fhir.example.org/r4")
    val exts = r.getSeq[Row](r.fieldIndex("extension"))
    val byUrl = exts.map(e => e.getAs[String]("url") -> e).toMap
    byUrl.get(Mapping.ExtUrl.Affiliated).map(_.getAs[Boolean]("valueBoolean")) shouldBe Some(true)
    byUrl.get(Mapping.ExtUrl.RawEndpointType).map(_.getAs[String]("valueString")) shouldBe Some("FHIR")
    // the affiliation address extension is present and carries the delimited value.
    val addr = byUrl.get(Mapping.ExtUrl.AffiliationAddress).map(_.getAs[String]("valueString"))
    addr.isDefined shouldBe true
    addr.get should include ("Richmond")
    addr.get should include ("VA")
    addr.get should include ("23219")
  }

  test("affiliation-address extension is dropped when the address is entirely blank") {
    // DIRECT row has no affiliation address -> no affiliation-address extension.
    val r = firstRowForUrl("mailto:provider@direct.example.org")
    val urls = r.getSeq[Row](r.fieldIndex("extension")).map(_.getAs[String]("url")).toSet
    urls should not contain Mapping.ExtUrl.AffiliationAddress
    // but it still has a raw-endpoint-type extension.
    urls should contain (Mapping.ExtUrl.RawEndpointType)
  }

  test("silver envelope columns are populated: lineage, dataset ver, natural-key hash") {
    val r = firstRowForUrl("https://fhir.example.org/r4")
    r.getAs[String](EnvelopeColumns.Silver.SrcBronzeTable) shouldBe SrcBronzeFqn
    r.getAs[String](EnvelopeColumns.Bronze.SrcDatasetVer) shouldBe "2024-11"
    r.getAs[java.sql.Timestamp](EnvelopeColumns.Bronze.SrcEventTs) shouldBe ts("2024-11-01 00:00:00")
    Option(r.getAs[java.sql.Timestamp](EnvelopeColumns.Silver.IngestTs)).isDefined shouldBe true
    // natural-key hash is a 64-char hex sha-256 and is deterministic for the key.
    val h = r.getAs[String](EnvelopeColumns.Silver.HashNaturalKey)
    h should have length 64
    h should fullyMatch regex "[0-9a-f]{64}"
  }

  test("meta is stamped with versionId=1, the source table, lastUpdated, and the US Core profile") {
    val r = firstRowForUrl("https://fhir.example.org/r4")
    val meta = r.getAs[Row]("meta")
    meta.getAs[String]("versionId") shouldBe "1"
    meta.getAs[String]("source") shouldBe SrcBronzeFqn
    meta.getAs[java.sql.Timestamp]("lastUpdated") shouldBe ts("2024-11-01 00:00:00")
    meta.getSeq[String](meta.fieldIndex("profile")) should contain (Schema.UsCoreProfile)
  }

  // ===========================================================================
  // Validation / DLQ
  // ===========================================================================

  test("a well-formed projected row passes Endpoint validation (no DLQ)") {
    val (valid, dlq) = FhirValidation.partitionByResourceType(projected, "Endpoint")
    valid.count() shouldBe sampleRows.size.toLong
    dlq.count() shouldBe 0L
  }

  test("a row missing the endpoint URL is routed to the DLQ with the right message") {
    // Null out the address (the URL) on one projected row -> Endpoint.address rule fails.
    import org.apache.spark.sql.functions._
    val broken = projected.withColumn(
      "address",
      when(col("id") === lit("nppes-ep-9876543210-0"), lit(null).cast(StringType))
        .otherwise(col("address"))
    )
    val (valid, dlq) = FhirValidation.partitionByResourceType(broken, "Endpoint")
    valid.count() shouldBe (sampleRows.size - 1).toLong
    dlq.count() shouldBe 1L
    val errs = dlq.select(FhirValidation.ErrorsColumn).collect()
      .flatMap(_.getSeq[String](0)).toSeq
    errs.exists(_.contains("Endpoint.address")) shouldBe true
  }

  // ===========================================================================
  // Helpers
  // ===========================================================================

  private def firstRowForUrl(url: String): Row =
    projected.where(org.apache.spark.sql.functions.col("address") === url).collect().head

  private def typeCodeFor(url: String): String = {
    val r = firstRowForUrl(url)
    r.getAs[Row]("connectionType").getAs[String]("code")
  }
}

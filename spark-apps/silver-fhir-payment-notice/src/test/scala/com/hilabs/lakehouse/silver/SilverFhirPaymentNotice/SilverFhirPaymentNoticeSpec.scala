package com.hilabs.lakehouse.silver.SilverFhirPaymentNotice

import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.types._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * Schema + mapping guardrails for silver-fhir-payment-notice.
 *
 * Two layers:
 *   - Pure (no Spark): lock the DDL strings, partition spec, MoR props, MERGE
 *     SQL shapes and validation-rule set so a refactor cannot silently change
 *     what hits the Iceberg catalog.
 *   - Local Spark (master = local[2], no cluster / no MinIO / no Iceberg): run
 *     [[Mapping.project]] + [[Mapping.manufacturerOrganizations]] over a tiny
 *     hand-built Bronze DataFrame and assert the output schema equals
 *     [[Schema.paymentNoticeStruct]] and the key column expressions are correct
 *     (status active/cancelled, amount, provider/recipient references, program
 *     year extension, content hash idempotency, manufacturer id prefixing).
 */
class SilverFhirPaymentNoticeSpec
    extends AnyFunSuite
    with Matchers
    with BeforeAndAfterAll {

  // ---------------------------------------------------------------------------
  // Local SparkSession (JVM-only; no external services touched)
  // ---------------------------------------------------------------------------
  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    spark = SparkSession.builder()
      .appName("silver-fhir-payment-notice-test")
      .master("local[2]")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
  }

  override def afterAll(): Unit = {
    if (spark != null) spark.stop()
  }

  // The minimal Bronze schema needed by the mapping (subset of the 91 columns;
  // all string except Program_Year which is INT, mirroring the bronze table).
  private val bronzeSchema: StructType = StructType(
    Seq(
        StructField("Change_Type", StringType),
        StructField("Covered_Recipient_Type", StringType),
        StructField("Teaching_Hospital_CCN", StringType),
        StructField("Teaching_Hospital_ID", StringType),
        StructField("Teaching_Hospital_Name", StringType),
        StructField("Covered_Recipient_Profile_ID", StringType),
        StructField("Covered_Recipient_NPI", StringType),
        StructField("Covered_Recipient_First_Name", StringType),
        StructField("Covered_Recipient_Last_Name", StringType),
        StructField("Submitting_Applicable_Manufacturer_or_Applicable_GPO_Name", StringType),
        StructField("Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_ID", StringType),
        StructField("Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_Name", StringType),
        StructField("Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_State", StringType),
        StructField("Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_Country", StringType),
        StructField("Total_Amount_of_Payment_USDollars", StringType),
        StructField("Date_of_Payment", StringType),
        StructField("Number_of_Payments_Included_in_Total_Amount", StringType),
        StructField("Form_of_Payment_or_Transfer_of_Value", StringType),
        StructField("Nature_of_Payment_or_Transfer_of_Value", StringType),
        StructField("City_of_Travel", StringType),
        StructField("State_of_Travel", StringType),
        StructField("Country_of_Travel", StringType),
        StructField("Physician_Ownership_Indicator", StringType),
        StructField("Third_Party_Payment_Recipient_Indicator", StringType),
        StructField("Name_of_Third_Party_Entity_Receiving_Payment_or_Transfer_of_Value", StringType),
        StructField("Charity_Indicator", StringType),
        StructField("Third_Party_Equals_Covered_Recipient_Indicator", StringType),
        StructField("Contextual_Information", StringType),
        StructField("Delay_in_Publication_Indicator", StringType),
        StructField("Record_ID", StringType),
        StructField("Dispute_Status_for_Publication", StringType),
        StructField("Related_Product_Indicator", StringType),
        StructField("Covered_or_Noncovered_Indicator_1", StringType),
        StructField("Indicate_Drug_or_Biological_or_Device_or_Medical_Supply_1", StringType),
        StructField("Product_Category_or_Therapeutic_Area_1", StringType),
        StructField("Name_of_Drug_or_Biological_or_Device_or_Medical_Supply_1", StringType),
        StructField("Associated_Drug_or_Biological_NDC_1", StringType),
        StructField("Associated_Device_or_Medical_Supply_PDI_1", StringType),
        StructField("Covered_or_Noncovered_Indicator_2", StringType),
        StructField("Indicate_Drug_or_Biological_or_Device_or_Medical_Supply_2", StringType),
        StructField("Product_Category_or_Therapeutic_Area_2", StringType),
        StructField("Name_of_Drug_or_Biological_or_Device_or_Medical_Supply_2", StringType),
        StructField("Associated_Drug_or_Biological_NDC_2", StringType),
        StructField("Associated_Device_or_Medical_Supply_PDI_2", StringType),
        StructField("Covered_or_Noncovered_Indicator_3", StringType),
        StructField("Indicate_Drug_or_Biological_or_Device_or_Medical_Supply_3", StringType),
        StructField("Product_Category_or_Therapeutic_Area_3", StringType),
        StructField("Name_of_Drug_or_Biological_or_Device_or_Medical_Supply_3", StringType),
        StructField("Associated_Drug_or_Biological_NDC_3", StringType),
        StructField("Associated_Device_or_Medical_Supply_PDI_3", StringType),
        StructField("Covered_or_Noncovered_Indicator_4", StringType),
        StructField("Indicate_Drug_or_Biological_or_Device_or_Medical_Supply_4", StringType),
        StructField("Product_Category_or_Therapeutic_Area_4", StringType),
        StructField("Name_of_Drug_or_Biological_or_Device_or_Medical_Supply_4", StringType),
        StructField("Associated_Drug_or_Biological_NDC_4", StringType),
        StructField("Associated_Device_or_Medical_Supply_PDI_4", StringType),
        StructField("Covered_or_Noncovered_Indicator_5", StringType),
        StructField("Indicate_Drug_or_Biological_or_Device_or_Medical_Supply_5", StringType),
        StructField("Product_Category_or_Therapeutic_Area_5", StringType),
        StructField("Name_of_Drug_or_Biological_or_Device_or_Medical_Supply_5", StringType),
        StructField("Associated_Drug_or_Biological_NDC_5", StringType),
        StructField("Associated_Device_or_Medical_Supply_PDI_5", StringType),
        StructField("Program_Year", IntegerType),
        StructField("Payment_Publication_Date", StringType)
      )
  )

  /** A blank Bronze row (all nulls) we override field-by-field per test. */
  private def blankRow: Array[Any] = Array.fill[Any](bronzeSchema.fields.length)(null)

  private def idx(name: String): Int = bronzeSchema.fieldIndex(name)

  private def rowWith(overrides: (String, Any)*): Row = {
    val arr = blankRow
    overrides.foreach { case (k, v) => arr(idx(k)) = v }
    new org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema(arr, bronzeSchema)
  }

  private def bronzeDF(rows: Row*) = {
    import scala.jdk.CollectionConverters._
    spark.createDataFrame(rows.asJava, bronzeSchema)
  }

  // ===========================================================================
  // Pure schema / DDL tests
  // ===========================================================================

  test("table + source names follow the live catalog wiring") {
    Schema.TableName shouldBe "fhir_payment_notice"
    Schema.OrganizationTableName shouldBe "fhir_organization"
    // Real bronze table name (not the doc's op_general_payments alias).
    Schema.BronzeSourceTable shouldBe "open_payments_general"
    Schema.SourceLineage shouldBe "bronze.open_payments_general"
    Schema.ResourceType shouldBe "PaymentNotice"
  }

  test("custom SunshineActPayment profile URL is exact") {
    Schema.ProfileUrl shouldBe
      "http://cms.gov/sunshine-act/StructureDefinition/sunshine-act-payment"
  }

  test("CREATE TABLE DDL is MoR, format-v2, with the documented partition spec") {
    val sql = Schema.createTableSql("lakehouse.silver.fhir_payment_notice")
    sql should include ("CREATE TABLE IF NOT EXISTS lakehouse.silver.fhir_payment_notice")
    sql should include ("USING iceberg")
    sql should include ("bucket(64, id)")
    sql should include ("truncate(4, _src_dataset_ver)")
    sql should include ("'write.merge.mode' = 'merge-on-read'")
    sql should include ("'write.delete.mode' = 'merge-on-read'")
    sql should include ("'write.update.mode' = 'merge-on-read'")
    sql should include ("'format-version' = '2'")
    sql should include ("'write.parquet.compression-codec' = 'zstd'")
    // Profile-extension slot unique to PaymentNotice.
    sql should include ("valuePositiveInt: INT")
  }

  test("Organization side-effect DDL is MoR and bucket(32, id)") {
    val sql = Schema.organizationCreateTableSql("lakehouse.silver.fhir_organization")
    sql should include ("CREATE TABLE IF NOT EXISTS lakehouse.silver.fhir_organization")
    sql should include ("PARTITIONED BY (bucket(32, id))")
    sql should include ("'write.merge.mode' = 'merge-on-read'")
  }

  test("paymentNoticeStruct column order matches the DDL column order") {
    Schema.paymentNoticeStruct.fieldNames.toSeq shouldBe Seq(
      "id", "meta", "identifier", "status", "request", "response", "created",
      "provider", "payment", "paymentDate", "payee", "recipient", "amount",
      "paymentStatus", "extension",
      "_silver_ingest_ts", "_src_bronze_table", "_src_event_ts",
      "_src_dataset_ver", "_hash_natural_key", "_is_deleted"
    )
  }

  test("amount is Money(DECIMAL(18,2), currency) per the DDL") {
    val amount = Schema.paymentNoticeStruct("amount").dataType.asInstanceOf[StructType]
    amount("value").dataType shouldBe DataTypes.createDecimalType(18, 2)
    amount("currency").dataType shouldBe StringType
  }

  // ===========================================================================
  // MERGE SQL shape tests (doc-faithful)
  // ===========================================================================

  test("PaymentNotice MERGE has all four documented branches in order") {
    val sql = Main.paymentNoticeMergeSql("lakehouse.silver.fhir_payment_notice", "src_view")
    sql should include ("MERGE INTO lakehouse.silver.fhir_payment_notice tgt")
    sql should include ("ON tgt.id = src.id")
    // 1. idempotency no-op
    sql should include ("WHEN MATCHED AND tgt._hash_natural_key = src._hash_natural_key THEN")
    // 2. tombstone -> cancelled
    sql should include ("WHEN MATCHED AND src._is_deleted = true THEN")
    sql should include ("tgt.status            = 'cancelled'")
    // 3. content change
    sql should include ("WHEN MATCHED THEN\n  UPDATE SET *")
    // 4. insert
    sql should include ("WHEN NOT MATCHED THEN\n  INSERT *")
  }

  test("Manufacturer MERGE keys on id AND the OP bronze lineage predicate") {
    val sql = Main.manufacturerMergeSql("lakehouse.silver.fhir_organization", "mfg_view")
    sql should include ("ON tgt.id = src.id AND tgt._src_bronze_table = 'bronze.open_payments_general'")
    sql should include ("WHEN MATCHED AND tgt._hash_natural_key = src._hash_natural_key THEN")
    sql should include ("WHEN NOT MATCHED THEN\n  INSERT *")
  }

  test("validation rules require id, record-id identifier, status, amount.currency=USD") {
    val msgs = Main.paymentNoticeRules.map(_.message)
    msgs should contain ("PaymentNotice.id is required")
    msgs.exists(_.contains("record-id")) shouldBe true
    msgs should contain ("PaymentNotice.status must be active|cancelled")
    msgs should contain ("PaymentNotice.amount.currency must be USD")
  }

  // ===========================================================================
  // Local-Spark mapping tests
  // ===========================================================================

  test("project output schema equals Schema.paymentNoticeStruct (modulo nullability)") {
    val df = bronzeDF(rowWith(
      "Record_ID" -> "100",
      "Change_Type" -> "New",
      "Covered_Recipient_Type" -> "Covered Recipient Physician",
      "Covered_Recipient_NPI" -> "1992737629",
      "Covered_Recipient_First_Name" -> "Jane",
      "Covered_Recipient_Last_Name" -> "Doe",
      "Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_ID" -> "100000000123",
      "Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_Name" -> "Acme Pharma",
      "Total_Amount_of_Payment_USDollars" -> "1234.56",
      "Date_of_Payment" -> "2024-03-15",
      "Program_Year" -> Integer.valueOf(2024),
      "Payment_Publication_Date" -> "2025-06-30"
    ))
    val projected = Mapping.project(df)
    // Spark infers non-nullable inner fields from literal/array builders, while
    // Schema.paymentNoticeStruct (FhirTypes) is nullable everywhere. Iceberg
    // MERGE tolerates a stricter (non-nullable) source into a nullable target,
    // so the meaningful contract is name + type + nesting, ignoring nullability.
    nullable(projected.schema) shouldBe nullable(Schema.paymentNoticeStruct)
  }

  /** Recursively force every (possibly nested) field's nullability to true. */
  private def nullable(dt: DataType): DataType = dt match {
    case s: StructType => StructType(s.fields.map(f =>
      StructField(f.name, nullable(f.dataType), nullable = true)))
    case a: ArrayType  => ArrayType(nullable(a.elementType), containsNull = true)
    case m: MapType    => MapType(nullable(m.keyType), nullable(m.valueType), valueContainsNull = true)
    case other         => other
  }

  test("status, amount, created, dataset_ver map correctly for an active record") {
    val df = bronzeDF(rowWith(
      "Record_ID" -> "100",
      "Change_Type" -> "New",
      "Covered_Recipient_Type" -> "Covered Recipient Physician",
      "Covered_Recipient_NPI" -> "1992737629",
      "Total_Amount_of_Payment_USDollars" -> "1234.56",
      "Date_of_Payment" -> "2024-03-15",
      "Program_Year" -> Integer.valueOf(2024),
      "Payment_Publication_Date" -> "2025-06-30"
    ))
    val r = Mapping.project(df).select(
      "id", "status", "amount.value", "amount.currency",
      "_src_dataset_ver", "_is_deleted",
      "paymentStatus.coding"
    ).head()

    r.getString(0) shouldBe "100"
    r.getString(1) shouldBe "active"
    r.getDecimal(2) shouldBe new java.math.BigDecimal("1234.56")
    r.getString(3) shouldBe "USD"
    r.getString(4) shouldBe "2024"          // truncate(4, ...) program-year partition value
    r.getBoolean(5) shouldBe false
    // paymentStatus.coding[0].code == 'paid' for an active record
    val coding = r.getSeq[Row](6)
    coding.head.getAs[String]("code") shouldBe "paid"
  }

  test("Change_Type=Delete sets status=cancelled, _is_deleted=true, paymentStatus=cleared") {
    val df = bronzeDF(rowWith(
      "Record_ID" -> "200",
      "Change_Type" -> "Delete",
      "Covered_Recipient_Type" -> "Covered Recipient Physician",
      "Covered_Recipient_NPI" -> "1992737629",
      "Total_Amount_of_Payment_USDollars" -> "10.00",
      "Date_of_Payment" -> "2024-01-01",
      "Program_Year" -> Integer.valueOf(2024),
      "Payment_Publication_Date" -> "2025-06-30"
    ))
    val r = Mapping.project(df)
      .select("status", "_is_deleted", "paymentStatus.coding").head()
    r.getString(0) shouldBe "cancelled"
    r.getBoolean(1) shouldBe true
    r.getSeq[Row](2).head.getAs[String]("code") shouldBe "cleared"
  }

  test("provider resolves to Organization/op-mfg-<ID> with the manufacturer identifier") {
    val df = bronzeDF(rowWith(
      "Record_ID" -> "300",
      "Change_Type" -> "New",
      "Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_ID" -> "100000000123",
      "Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_Name" -> "Acme Pharma",
      "Program_Year" -> Integer.valueOf(2024),
      "Payment_Publication_Date" -> "2025-06-30"
    ))
    val provider = Mapping.project(df).select("provider.*").head()
    provider.getAs[String]("reference") shouldBe "Organization/op-mfg-100000000123"
    provider.getAs[String]("type") shouldBe "Organization"
    provider.getAs[String]("display") shouldBe "Acme Pharma"
    val pid = provider.getAs[Row]("identifier")
    pid.getAs[String]("system") shouldBe "http://cms.gov/identifiers/op-manufacturer-id"
    pid.getAs[String]("value") shouldBe "100000000123"
  }

  test("recipient resolves to Practitioner/{NPI} for a physician with an NPI") {
    val df = bronzeDF(rowWith(
      "Record_ID" -> "400",
      "Change_Type" -> "New",
      "Covered_Recipient_Type" -> "Covered Recipient Physician",
      "Covered_Recipient_NPI" -> "1992737629",
      "Covered_Recipient_First_Name" -> "Jane",
      "Covered_Recipient_Last_Name" -> "Doe",
      "Program_Year" -> Integer.valueOf(2024),
      "Payment_Publication_Date" -> "2025-06-30"
    ))
    val rec = Mapping.project(df).select("recipient.*").head()
    rec.getAs[String]("reference") shouldBe "Practitioner/1992737629"
    rec.getAs[String]("type") shouldBe "Practitioner"
    rec.getAs[String]("display") shouldBe "Jane Doe"
    rec.getAs[Row]("identifier").getAs[String]("system") shouldBe "http://hl7.org/fhir/sid/us-npi"
  }

  test("recipient resolves to Organization/teach-<CCN> for a teaching hospital") {
    val df = bronzeDF(rowWith(
      "Record_ID" -> "500",
      "Change_Type" -> "New",
      "Covered_Recipient_Type" -> "Covered Recipient Teaching Hospital",
      "Teaching_Hospital_CCN" -> "330123",
      "Teaching_Hospital_Name" -> "Mercy Teaching Hospital",
      "Program_Year" -> Integer.valueOf(2024),
      "Payment_Publication_Date" -> "2025-06-30"
    ))
    val rec = Mapping.project(df).select("recipient.*").head()
    rec.getAs[String]("reference") shouldBe "Organization/teach-330123"
    rec.getAs[String]("type") shouldBe "Organization"
    rec.getAs[Row]("identifier").getAs[String]("system") shouldBe "http://cms.gov/identifiers/ccn"
  }

  test("program-year extension is present as valuePositiveInt") {
    val df = bronzeDF(rowWith(
      "Record_ID" -> "600",
      "Change_Type" -> "New",
      "Nature_of_Payment_or_Transfer_of_Value" -> "Consulting Fee",
      "Program_Year" -> Integer.valueOf(2024),
      "Payment_Publication_Date" -> "2025-06-30"
    ))
    val exts = Mapping.project(df).select("extension").head().getSeq[Row](0)
    val urls = exts.map(_.getAs[String]("url"))
    urls should contain ("http://cms.gov/sunshine-act/StructureDefinition/program-year")
    urls should contain ("http://cms.gov/sunshine-act/StructureDefinition/nature-of-payment")
    val py = exts.find(_.getAs[String]("url").endsWith("/program-year")).get
    py.getAs[Int]("valuePositiveInt") shouldBe 2024
  }

  test("a row with NULL Record_ID is dropped (doc WHERE Record_ID IS NOT NULL)") {
    val df = bronzeDF(
      rowWith("Change_Type" -> "New", "Program_Year" -> Integer.valueOf(2024)),
      rowWith("Record_ID" -> "700", "Change_Type" -> "New", "Program_Year" -> Integer.valueOf(2024))
    )
    Mapping.project(df).count() shouldBe 1L
  }

  test("identical content yields identical _hash_natural_key (idempotency)") {
    def hashOf(recordId: String): String = {
      val df = bronzeDF(rowWith(
        "Record_ID" -> recordId,
        "Change_Type" -> "New",
        "Total_Amount_of_Payment_USDollars" -> "50.00",
        "Date_of_Payment" -> "2024-02-02",
        "Program_Year" -> Integer.valueOf(2024),
        "Payment_Publication_Date" -> "2025-06-30"
      ))
      Mapping.project(df).select("_hash_natural_key").head().getString(0)
    }
    hashOf("800") shouldBe hashOf("800")
    hashOf("800") should not be hashOf("801")
  }

  test("manufacturerOrganizations prefixes id, sets active + identifier + envelope") {
    val df = bronzeDF(
      rowWith(
        "Record_ID" -> "900",
        "Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_ID" -> "100000000999",
        "Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_Name" -> "Globex Devices",
        "Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_State" -> "CA",
        "Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_Country" -> "United States",
        "Payment_Publication_Date" -> "2025-06-30"
      ),
      // second payment, same manufacturer -> DISTINCT collapses to one org row
      rowWith(
        "Record_ID" -> "901",
        "Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_ID" -> "100000000999",
        "Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_Name" -> "Globex Devices",
        "Payment_Publication_Date" -> "2025-06-30"
      )
    )
    val orgs = Mapping.manufacturerOrganizations(df)
    orgs.columns.toSeq shouldBe Mapping.OrganizationColumns
    orgs.count() shouldBe 1L
    val r = orgs.select(
      "id", "active", "name", "_src_bronze_table", "_src_dataset_ver",
      "identifier", "address"
    ).head()
    r.getAs[String]("id") shouldBe "op-mfg-100000000999"
    r.getAs[Boolean]("active") shouldBe true
    r.getAs[String]("name") shouldBe "Globex Devices"
    r.getAs[String]("_src_bronze_table") shouldBe "bronze.open_payments_general"
    r.getAs[String]("_src_dataset_ver") shouldBe "op-manufacturer"
    r.getSeq[Row](r.fieldIndex("identifier")).head
      .getAs[String]("system") shouldBe "http://cms.gov/identifiers/op-manufacturer-id"
    r.getSeq[Row](r.fieldIndex("address")).head
      .getAs[String]("state") shouldBe "CA"
  }
}

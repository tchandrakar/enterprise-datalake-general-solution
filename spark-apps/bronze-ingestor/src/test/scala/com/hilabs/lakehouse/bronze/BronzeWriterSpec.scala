package com.hilabs.lakehouse.bronze

import com.hilabs.lakehouse.bronze.schemas.{NppesNpiSchema, NppesOthernameSchema, OpenPaymentsGeneralSchema, SchemaLoader, SchemaRegistry}
import com.hilabs.lakehouse.common.{DatasetId, EnvelopeColumns, IngestEvent}
import org.apache.spark.sql.types.{IntegerType, StringType, StructType, TimestampType, LongType}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.time.Instant

/**
 * Unit tests for `BronzeWriter` / schema loading.
 *
 * Spark is not started here - the bronze-ingestor compute path is exercised
 * end-to-end in the docker-compose integration tier. These tests pin down:
 *   - the StructType wired into the registry per dataset
 *   - the envelope columns the table DDL adds
 *   - the routine factory's coverage of every `DatasetId`
 */
class BronzeWriterSpec extends AnyFunSuite with Matchers {

  // ---------------------------------------------------------------------------
  // Schema sidecar loading
  // ---------------------------------------------------------------------------

  test("NPPES NPI schema loads 330 columns from the packaged header") {
    val schema = NppesNpiSchema.schema
    schema.length shouldBe NppesNpiSchema.ExpectedColumnCount
    schema.fields.forall(_.dataType == StringType) shouldBe true
    schema.fieldNames.headOption shouldBe Some("npi")
  }

  test("NPPES othername schema has the expected 4 cols") {
    val s = NppesOthernameSchema.schema
    s.length shouldBe NppesOthernameSchema.ExpectedColumnCount
    s.fieldNames should contain ("npi")
  }

  test("Open Payments general schema promotes program_year to Integer") {
    val s = OpenPaymentsGeneralSchema.schema
    val yr = s.fields.find(_.name == "program_year")
    yr.map(_.dataType) shouldBe Some(IntegerType)
  }

  // ---------------------------------------------------------------------------
  // Schema sanitiser
  // ---------------------------------------------------------------------------

  test("Column names are sanitised to snake_case identifiers") {
    SchemaLoader.sanitiseColumnName("Provider First Name") shouldBe "provider_first_name"
    SchemaLoader.sanitiseColumnName("Healthcare Provider Taxonomy Code_1") shouldBe
      "healthcare_provider_taxonomy_code_1"
    SchemaLoader.sanitiseColumnName("Provider Business Mailing Address Country Code (If outside U.S.)") shouldBe
      "provider_business_mailing_address_country_code_if_outside_u_s"
  }

  test("parseHeaderLine handles quoted commas and embedded quotes") {
    val line = """"NPI","Provider Last Name","Field, with comma","He said ""hi""""""
    val out  = SchemaLoader.parseHeaderLine(line)
    out shouldBe Vector("NPI", "Provider Last Name", "Field, with comma", """He said "hi"""")
  }

  // ---------------------------------------------------------------------------
  // Schema registry
  // ---------------------------------------------------------------------------

  test("Every canonical DatasetId resolves to a BronzeSchemaSpec") {
    DatasetId.All.foreach { ds =>
      withClue(s"dataset=${ds.wireId}: ") {
        SchemaRegistry.specFor(ds).isDefined shouldBe true
      }
    }
  }

  test("Open Payments specs declare a partition column") {
    SchemaRegistry.specFor(DatasetId.OpenPaymentsGeneral).flatMap(_.partitionCol) shouldBe Some("program_year")
    SchemaRegistry.specFor(DatasetId.NppesNpiMonthly).flatMap(_.partitionCol)     shouldBe None
  }

  // ---------------------------------------------------------------------------
  // Envelope columns
  // ---------------------------------------------------------------------------

  test("schemaWithEnvelope adds every required bronze envelope column") {
    val base    = StructType(Array(
      org.apache.spark.sql.types.StructField("a", StringType, nullable = true)))
    val full    = BronzeTables.schemaWithEnvelope(base)
    val present = full.fieldNames.toSet
    EnvelopeColumns.Bronze.All.foreach { col =>
      withClue(s"envelope $col missing from schemaWithEnvelope output"){
        present.contains(col) shouldBe true
      }
    }
    full.length shouldBe base.length + EnvelopeColumns.Bronze.All.size
  }

  test("envelope timestamp columns are typed TimestampType, kafka_offset is Long") {
    val full = BronzeTables.schemaWithEnvelope(StructType(Array.empty))
    full.fields.find(_.name == EnvelopeColumns.Bronze.IngestTs).map(_.dataType)    shouldBe Some(TimestampType)
    full.fields.find(_.name == EnvelopeColumns.Bronze.SrcEventTs).map(_.dataType)  shouldBe Some(TimestampType)
    full.fields.find(_.name == EnvelopeColumns.Bronze.KafkaOffset).map(_.dataType) shouldBe Some(LongType)
  }

  // ---------------------------------------------------------------------------
  // Routine factory
  // ---------------------------------------------------------------------------

  test("BronzeWriter.routineFor covers every DatasetId") {
    DatasetId.All.foreach { ds =>
      withClue(s"dataset=${ds.wireId}: ") {
        BronzeWriter.routineFor(ds).isRight shouldBe true
      }
    }
    BronzeWriter.registeredRoutines should contain theSameElementsAs DatasetId.All
  }

  test("BronzeWriter routines expose the matching dataset schema") {
    val r = BronzeWriter.routineFor(DatasetId.NppesNpiMonthly).toOption.get
    r.dataset shouldBe DatasetId.NppesNpiMonthly
    r.schema.length shouldBe NppesNpiSchema.ExpectedColumnCount
  }

  // ---------------------------------------------------------------------------
  // BronzeTables - DDL strategy
  // ---------------------------------------------------------------------------

  test("strategyFor maps full snapshots to days(_ingest_ts) on non-OP datasets") {
    BronzeTables.strategyFor(DatasetId.NppesNpiMonthly, IngestEvent.Mode.FullSnapshot) shouldBe
      BronzeTables.Strategy.DaysOfIngestTs
  }

  test("strategyFor maps Open Payments to YearAndDays") {
    BronzeTables.strategyFor(DatasetId.OpenPaymentsGeneral, IngestEvent.Mode.Append) shouldBe
      BronzeTables.Strategy.YearAndDays("program_year")
  }

  test("partitionClause emits the expected DDL fragment") {
    BronzeTables.partitionClause(BronzeTables.Strategy.DaysOfIngestTs) should include ("days(_ingest_ts)")
    BronzeTables.partitionClause(BronzeTables.Strategy.YearAndDays("program_year")) should
      include ("program_year")
    BronzeTables.partitionClause(BronzeTables.Strategy.Unpartitioned) shouldBe ""
  }

  test("createTableSql contains a CREATE TABLE IF NOT EXISTS preamble and TBLPROPERTIES") {
    val sql = BronzeTables.createTableSql(
      catalog   = "lakehouse",
      namespace = "bronze",
      dataset   = DatasetId.NppesNpiMonthly,
      strategy  = BronzeTables.Strategy.DaysOfIngestTs
    )
    sql should include ("CREATE TABLE IF NOT EXISTS lakehouse.bronze.nppes_npi_monthly")
    sql should include ("USING iceberg")
    sql should include ("'format-version' = '2'")
    sql should include ("days(_ingest_ts)")
  }

  // ---------------------------------------------------------------------------
  // Pointer envelope parsing path
  // ---------------------------------------------------------------------------

  test("BronzeIngestorApp.pointerEnvelopeSparkSchema mirrors IngestEvent fields") {
    val s = BronzeIngestorApp.pointerEnvelopeSparkSchema
    val names = s.fieldNames.toSet
    Seq("schema_version", "event_id", "producer_id", "dataset_id", "dataset_version",
        "s3_path", "format", "primary_file_in_zip", "schema_hint_uri",
        "row_count_hint", "checksum_md5", "event_ts", "ingest_mode").foreach { f =>
      withClue(s"missing envelope field $f"){ names.contains(f) shouldBe true }
    }
  }

  test("isZipPointer detects zip format and primary_file_in_zip") {
    val baseEv = IngestEvent(
      schemaVersion = "1.0", eventId = "id", producerId = "p", datasetId = "nppes_npi_monthly",
      datasetVersion = "2024-11", s3Path = "s3a://landing/a.zip", format = "zip",
      primaryFileInZip = Some("a.csv"), schemaHintUri = None, rowCountHint = None,
      checksumMd5 = "ab", eventTs = Instant.now(), ingestMode = IngestEvent.Mode.FullSnapshot
    )
    BronzeIngestorApp.isZipPointer(baseEv) shouldBe true
    BronzeIngestorApp.isZipPointer(baseEv.copy(format = "csv", primaryFileInZip = None)) shouldBe false
    BronzeIngestorApp.isZipPointer(baseEv.copy(format = "csv_in_zip")) shouldBe true
  }
}

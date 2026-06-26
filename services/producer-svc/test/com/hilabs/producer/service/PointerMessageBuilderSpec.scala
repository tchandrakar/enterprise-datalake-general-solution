package com.hilabs.producer.service

import com.hilabs.producer.config.{DatasetMapping, ProducerConfig, S3Config, StatusConfig, WatcherConfig}
import com.hilabs.producer.model.IngestMode
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * Exercises the filename -> dataset_id mapping table and version-inference logic.
 * Pure unit: no Play context, no Kafka, no S3 (mirrors the old PointerMessageBuilderTest).
 */
class PointerMessageBuilderSpec extends AnyFunSuite with Matchers:

  private def mapping(
      pattern: String,
      datasetId: String,
      format: String,
      mode: IngestMode,
      primaryFileInZip: Option[String]
  ): DatasetMapping =
    DatasetMapping(pattern, datasetId, format, mode, primaryFileInZip)

  private val config = ProducerConfig(
    producerId = "producer-svc@scalatest",
    objectKeyTemplate = ProducerConfig.DefaultObjectKeyTemplate,
    watcher = WatcherConfig("/tmp/incoming", 1500, 500, "_processed", "_failed", Seq.empty),
    datasetMapping = Seq(
      mapping("^npidata_pfile_.*\\.csv$", "nppes_npi_monthly", "csv", IngestMode.FULL_SNAPSHOT, None),
      mapping("^othername_pfile_.*\\.csv$", "nppes_othername", "csv", IngestMode.FULL_SNAPSHOT, None),
      mapping("^DAC_NationalDownloadableFile.*\\.csv$", "dac_national", "csv", IngestMode.FULL_SNAPSHOT, None),
      mapping("^OP_DTL_GNRL_PGYR.*\\.csv$", "op_general_payments_yearly", "csv", IngestMode.FULL_SNAPSHOT, None),
      mapping(
        "^NPPES_Data_Dissemination_.*\\.zip$",
        "nppes_npi_monthly",
        "zip",
        IngestMode.FULL_SNAPSHOT,
        Some("npidata_pfile.csv")
      )
    ),
    topics = Map(
      "nppes_npi_monthly" -> "ingest.events.nppes",
      "nppes_othername" -> "ingest.events.nppes",
      "dac_national" -> "ingest.events.dac",
      "op_general_payments_yearly" -> "ingest.events.openpayments"
    ),
    s3 = S3Config("http://localhost:9000", "us-east-1", "k", "s", "landing", true),
    status = StatusConfig(10)
  )

  private val builder = new PointerMessageBuilderImpl(config)

  test("npidata_pfile_*.csv routes to nppes_npi_monthly") {
    val m = builder.matchFile("npidata_pfile_20050523-20260510.csv")
    m.isDefined shouldBe true
    m.get.datasetId shouldBe "nppes_npi_monthly"
    m.get.format shouldBe "csv"
    m.get.ingestMode shouldBe IngestMode.FULL_SNAPSHOT
  }

  test("DAC file routes to dac_national") {
    builder.matchOrThrow("DAC_NationalDownloadableFile.csv").datasetId shouldBe "dac_national"
  }

  test("Open Payments yearly file routes to op_general_payments_yearly") {
    builder.matchOrThrow("OP_DTL_GNRL_PGYR2024_P06302025_06182025.csv").datasetId shouldBe
      "op_general_payments_yearly"
  }

  test("Bare NPPES zip carries primary_file_in_zip from the mapping") {
    val m = builder.matchOrThrow("NPPES_Data_Dissemination_May_2026_V2.zip")
    m.datasetId shouldBe "nppes_npi_monthly"
    m.format shouldBe "zip"
    m.primaryFileInZip shouldBe Some("npidata_pfile.csv")
  }

  test("Unknown filename has no mapping and matchOrThrow surfaces it") {
    builder.matchFile("totally_random_file.txt") shouldBe None
    val ex = intercept[java.util.NoSuchElementException](builder.matchOrThrow("totally_random_file.txt"))
    ex.getMessage should include("No dataset mapping")
  }

  test("NPPES filename version inference uses the trailing yyyymmdd") {
    builder.inferVersion("npidata_pfile_20050523-20260510.csv", "nppes_npi_monthly") shouldBe "2026-05"
  }

  test("Open Payments version preserves PGYR + publication date") {
    builder.inferVersion("OP_DTL_GNRL_PGYR2024_P06302025_06182025.csv", "op_general_payments_yearly") shouldBe
      "PGYR2024_P06302025"
  }

  test("Full envelope build populates schema_version, UUID event_id, and S3 path verbatim") {
    val m = builder.matchOrThrow("npidata_pfile_20050523-20260510.csv")
    val msg = builder.build(
      "npidata_pfile_20050523-20260510.csv",
      m,
      "s3a://landing/nppes_npi_monthly/2026/05/npidata_pfile_20050523-20260510.csv",
      "d41d8cd98f00b204e9800998ecf8427e",
      Some(7600000L),
      None,
      None
    )
    msg.schemaVersion shouldBe "1.0"
    msg.eventId should fullyMatch regex
      "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
    msg.datasetId shouldBe "nppes_npi_monthly"
    msg.datasetVersion shouldBe "2026-05"
    msg.s3Path should startWith("s3a://landing/")
    msg.checksumMd5 shouldBe "d41d8cd98f00b204e9800998ecf8427e"
    msg.ingestMode shouldBe IngestMode.FULL_SNAPSHOT
    msg.eventTs should not be null
    msg.rowCountHint shouldBe Some(7600000L)
  }

  test("Object key follows <dataset_id>/<yyyy>/<MM>/<filename>") {
    builder.objectKey("foo.csv", "dac_national") should fullyMatch regex "^dac_national/\\d{4}/\\d{2}/foo\\.csv$"
  }

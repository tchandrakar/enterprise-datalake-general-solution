package com.hilabs.lakehouse.common

import java.time.Instant

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class IngestEventSpec extends AnyFunSuite with Matchers {

  private val sample =
    """{
      |  "schema_version":      "1.0",
      |  "event_id":            "e7d2c2c7-3c41-4d5e-9e72-6e1b8de8a4f5",
      |  "producer_id":         "producer-svc-1",
      |  "dataset_id":          "nppes_npi_monthly",
      |  "dataset_version":     "2024-11",
      |  "s3_path":             "s3a://landing/incoming/nppes/2024-11.zip",
      |  "format":              "zip",
      |  "primary_file_in_zip": "npidata_pfile_20241001-20241031.csv",
      |  "schema_hint_uri":     null,
      |  "row_count_hint":      8000000,
      |  "checksum_md5":        "abcd1234",
      |  "event_ts":            "2024-11-15T10:00:00Z",
      |  "ingest_mode":         "full_snapshot"
      |}""".stripMargin

  test("parse a well-formed envelope") {
    val ev = IngestEvent.parse(sample).fold(err => fail(err.getMessage), identity)
    ev.schemaVersion       shouldBe "1.0"
    ev.datasetId           shouldBe "nppes_npi_monthly"
    ev.ingestMode          shouldBe IngestEvent.Mode.FullSnapshot
    ev.rowCountHint        shouldBe Some(8000000L)
    ev.primaryFileInZip    shouldBe Some("npidata_pfile_20241001-20241031.csv")
    ev.eventTs             shouldBe Instant.parse("2024-11-15T10:00:00Z")
  }

  test("round-trip via toJson") {
    val ev1 = IngestEvent.parse(sample).toOption.get
    val out = IngestEvent.toJson(ev1)
    val ev2 = IngestEvent.parse(out).toOption.get
    ev2 shouldBe ev1
  }

  test("reject unknown ingest_mode") {
    val bad = sample.replace("\"full_snapshot\"", "\"upsert_wat\"")
    IngestEvent.parse(bad).isLeft shouldBe true
  }

  test("DatasetId.parse round-trips known ids") {
    DatasetId.parse("nppes_npi_monthly")  shouldBe Right(DatasetId.NppesNpiMonthly)
    DatasetId.parse("UNKNOWN").isLeft     shouldBe true
  }

  test("DatasetId.parse resolves producer-side wire aliases") {
    // The producer/control-plane/envelope-schema spellings differ from the bronze
    // table names; parse must accept the wire contract verbatim (see DatasetId.aliases).
    DatasetId.parse("nppes_pracloc")              shouldBe Right(DatasetId.NppesPracticeLocation)
    DatasetId.parse("dac_national")               shouldBe Right(DatasetId.DacNationalDownloadable)
    DatasetId.parse("op_general_payments_yearly") shouldBe Right(DatasetId.OpenPaymentsGeneral)
    // Case/whitespace insensitive, like the canonical wireId path.
    DatasetId.parse("  NPPES_PRACLOC ")           shouldBe Right(DatasetId.NppesPracticeLocation)
  }

  test("isSupported on major version 1") {
    val ev = IngestEvent.parse(sample).toOption.get
    IngestEvent.isSupported(ev)          shouldBe true
    IngestEvent.isSupported(ev.copy(schemaVersion = "2.0")) shouldBe false
  }
}

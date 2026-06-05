package com.hilabs.lakehouse.common

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class MergeHelpersSpec extends AnyFunSuite with Matchers {

  test("buildMergePredicate joins on every business key") {
    val spec = MergeHelpers.MergeSpec(
      target        = "lakehouse.silver.practitioner",
      businessKey   = Seq("npi"),
      nonKeyColumns = Seq("first_name", "last_name")
    )
    MergeHelpers.buildMergePredicate(spec) shouldBe "tgt.npi = src.npi"
  }

  test("buildMergePredicate ANDs multi-column keys") {
    val spec = MergeHelpers.MergeSpec(
      target        = "lakehouse.gold.payment_summary_by_provider_year",
      businessKey   = Seq("npi", "program_year"),
      nonKeyColumns = Seq("total_amount")
    )
    MergeHelpers.buildMergePredicate(spec) shouldBe
      "tgt.npi = src.npi AND tgt.program_year = src.program_year"
  }

  test("buildInsertAssignments names every column") {
    val spec = MergeHelpers.MergeSpec(
      target        = "lakehouse.silver.practitioner",
      businessKey   = Seq("npi"),
      nonKeyColumns = Seq("first_name", "last_name")
    )
    MergeHelpers.buildInsertAssignments(spec) shouldBe
      "(npi, first_name, last_name) VALUES (src.npi, src.first_name, src.last_name)"
  }

  test("buildMergeSql with tombstone emits DELETE branch") {
    val spec = MergeHelpers.MergeSpec(
      target          = "lakehouse.silver.practitioner",
      businessKey     = Seq("npi"),
      nonKeyColumns   = Seq("first_name"),
      tombstoneColumn = Some("_is_deleted")
    )
    val sql = MergeHelpers.buildMergeSqlFromView(spec, "src_view")
    sql should include ("MERGE INTO lakehouse.silver.practitioner AS tgt")
    sql should include ("WHEN MATCHED AND src._is_deleted = true THEN DELETE")
    sql should include ("WHEN MATCHED THEN UPDATE SET first_name = src.first_name")
    sql should include ("WHEN NOT MATCHED THEN INSERT (npi, first_name) VALUES (src.npi, src.first_name)")
  }

  test("Checkpoints.sanitise replaces dots and unsafe chars") {
    Checkpoints.sanitise("lakehouse.bronze.nppes_npi_monthly") shouldBe
      "lakehouse_bronze_nppes_npi_monthly"
  }

  test("Checkpoints.defaultLocationFor builds expected path") {
    Checkpoints.defaultLocationFor("bronze-ingestor", "lakehouse.bronze.nppes_npi_monthly") shouldBe
      "s3a://warehouse/_checkpoints/bronze-ingestor/lakehouse_bronze_nppes_npi_monthly"
  }
}

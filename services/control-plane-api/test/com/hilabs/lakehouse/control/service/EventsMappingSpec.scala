package com.hilabs.lakehouse.control.service

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * Ported from EventsServiceMappingTest — locks down the two pure mapping rules
 * behind GET /api/v1/events: audit_event type+severity -> logical UI type, and
 * service/query -> medallion layer (substring-based because the silver/gold
 * transformers are many standalone services). Methods are package-private on
 * EventsServiceImpl, so a throwaway instance (null deps — these methods touch
 * none) is enough to call them.
 */
class EventsMappingSpec extends AnyFunSuite with Matchers:

  private val svc = new EventsServiceImpl(null, null)(using scala.concurrent.ExecutionContext.global)

  // ---- mapEventType ----

  test("error severity always wins") {
    svc.mapEventType("BRONZE_COMMIT", "ERROR") shouldBe "error"
    svc.mapEventType("anything", "FATAL") shouldBe "error"
  }
  test("medallion commits route by name") {
    svc.mapEventType("GOLD_MART_REFRESHED", "INFO") shouldBe "gold_commit"
    svc.mapEventType("SILVER_MERGE_DONE", null) shouldBe "silver_commit"
    svc.mapEventType("BRONZE_APPEND", "INFO") shouldBe "bronze_commit"
  }
  test("special types recognised") {
    svc.mapEventType("DLQ_ROW", "INFO") shouldBe "dlq"
    svc.mapEventType("SCHEMA_DRIFT", "INFO") shouldBe "schema_evolution"
    svc.mapEventType("REPLAY_REQUESTED", "INFO") shouldBe "replay"
    svc.mapEventType("JOB_STARTED", "INFO") shouldBe "job_lifecycle"
    svc.mapEventType("COMPACTION_DONE", "INFO") shouldBe "maintenance"
    svc.mapEventType("SNAPSHOT_EXPIRE", "INFO") shouldBe "maintenance"
  }
  test("unknown info falls back to maintenance") {
    svc.mapEventType("SOMETHING_ELSE", "INFO") shouldBe "maintenance"
    svc.mapEventType(null, null) shouldBe "maintenance"
  }

  // ---- medallionLayer ----

  test("layer inferred from split service names") {
    svc.medallionLayer("gold-provider-directory", "gold.provider_directory") shouldBe "gold"
    svc.medallionLayer("silver-fhir-practitioner", "silver.practitioner") shouldBe "silver"
    svc.medallionLayer("bronze-ingestor", "bronze.nppes_npi") shouldBe "bronze"
  }
  test("layer inferred from query when service ambiguous") {
    svc.medallionLayer("transformer", "gold.foo") shouldBe "gold"
    svc.medallionLayer("worker", "silver.bar") shouldBe "silver"
  }
  test("gold takes precedence") {
    svc.medallionLayer("gold-from-silver-rollup", null) shouldBe "gold"
  }
  test("defaults to bronze when no hint") {
    svc.medallionLayer("producer-svc", "events") shouldBe "bronze"
    svc.medallionLayer(null, null) shouldBe "bronze"
  }

  // ---- categoryFor / replayCategory ----

  test("categoryFor buckets by type + severity") {
    svc.categoryFor("bronze_commit", "INFO") shouldBe "success"
    svc.categoryFor("dlq", "WARN") shouldBe "warning"
    svc.categoryFor("job_lifecycle", "INFO") shouldBe "info"
    svc.categoryFor("gold_commit", "ERROR") shouldBe "error" // severity wins
  }
  test("replayCategory by outcome") {
    svc.replayCategory("FAILED") shouldBe "error"
    svc.replayCategory("PUBLISHED") shouldBe "success"
    svc.replayCategory("REQUESTED") shouldBe "info"
    svc.replayCategory(null) shouldBe "info"
  }

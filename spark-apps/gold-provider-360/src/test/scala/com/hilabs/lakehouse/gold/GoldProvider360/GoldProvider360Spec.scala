package com.hilabs.lakehouse.gold.GoldProvider360

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.hilabs.lakehouse.common.Config
import com.hilabs.lakehouse.common.audit.{AuditConfig, AuditLogger, AuditSink}

/**
 * Schema-level guardrails for the standalone gold-provider-360 service.
 *
 * No SparkSession — the test JVM stays fast in CI. The intent is to lock in the
 * public contract (target FQN, partition spec, column list, MERGE SQL shape,
 * checkpoint + query names) so refactoring inside the transform cannot silently
 * change what hits the Iceberg catalog. These mirror the guardrails that lived
 * in the monolithic gold-transformer before the split.
 */
class GoldProvider360Spec extends AnyFunSuite with Matchers {

  // Minimal AppConfig fixture — mirrors prod application.conf with obviously
  // test-y values.
  private val testCfg: Config.AppConfig = Config.AppConfig(
    appName = "gold-provider-360-test",
    kafka   = Config.KafkaConfig(bootstrapServers = "kafka-test:9092"),
    minio = Config.MinioConfig(
      endpoint  = "http://minio-test:9000",
      accessKey = "minio",
      secretKey = "minio12345"
    ),
    catalog = Config.CatalogConfig(
      jdbcUrl  = "jdbc:postgresql://postgres-test:5432/iceberg_catalog",
      jdbcUser = "iceberg",
      jdbcPass = "iceberg"
    )
  )

  // A no-op audit logger (disabled config + Noop sink): never starts a flusher
  // thread or touches a DB, so the transform can be constructed in a unit test.
  private val disabledAuditCfg: AuditConfig = AuditConfig(
    jdbcUrl          = "jdbc:postgresql://unused:5432/audit_log",
    jdbcUser         = "audit",
    jdbcPassword     = "audit",
    poolSize         = 1,
    queueCapacity    = 16,
    flushIntervalMs  = 1000L,
    flushBatchSize   = 16,
    connectTimeoutMs = 1000L,
    enabled          = false
  )
  private val audit: AuditLogger      = AuditLogger.withSink(disabledAuditCfg, AuditSink.Noop)
  private val transform: Transform    = new Transform(audit)

  test("transform name matches the service / checkpoint key") {
    transform.name shouldBe "provider_360"
    transform.serviceName shouldBe "gold-provider-360"
  }

  test("target table lives under lakehouse.gold") {
    transform.targetTable(testCfg) shouldBe "lakehouse.gold.provider_360"
    Schema.targetTable(testCfg) shouldBe "lakehouse.gold.provider_360"
  }

  test("partition spec uses bucket(64,npi) and truncate on state") {
    Schema.Partition should include("bucket(64, npi)")
    Schema.Partition should include("truncate(2, primary_practice_state)")
  }

  test("columns SQL fragment carries every documented gold.provider_360 column") {
    val cols = Schema.Columns
    Seq(
      "npi", "legal_name", "organization_name", "primary_specialty",
      "primary_practice_state", "primary_practice_county",
      "taxonomies", "locations", "endpoints",
      "dac_enrolled", "mips_score",
      "payments_received_count_lifetime", "payments_received_amount_lifetime",
      "last_payment_date", "_gold_ingest_ts"
    ).foreach { col =>
      cols should include(col)
    }
    // Nested struct shape for locations.
    cols should include("ARRAY<STRUCT<state: STRING, postal_code: STRING, location_id: STRING>>")
  }

  test("mergeSql is well-formed: MERGE INTO + business-key ON + UPDATE + INSERT branches") {
    val sql = transform.mergeSql(testCfg, "src_view")
    sql should include("MERGE INTO lakehouse.gold.provider_360")
    sql should include("ON tgt.npi = src.npi")
    sql should include("WHEN MATCHED")
    sql should include("UPDATE SET")
    sql should include("WHEN NOT MATCHED THEN INSERT")
    // Every non-key column must appear in the UPDATE clause.
    Seq(
      "legal_name", "taxonomies", "locations", "endpoints",
      "payments_received_amount_lifetime", "_gold_ingest_ts"
    ).foreach { col =>
      sql should include(s"$col = src.$col")
    }
    // Idempotency guard — the SQL must require src to be newer than tgt.
    sql should include("src._gold_ingest_ts > tgt._gold_ingest_ts")
  }

  test("query and checkpoint names are stable and unique") {
    transform.queryName shouldBe "gold_provider_360"
    transform.checkpointLocation(testCfg) should include("/gold-provider-360/")
    transform.checkpointLocation(testCfg) should include("lakehouse_gold_provider_360")
  }

  test("silver source FQNs resolve under lakehouse.silver.fhir_*") {
    Transform.SilverSources.All should contain allOf(
      "lakehouse.silver.fhir_practitioner",
      "lakehouse.silver.fhir_organization",
      "lakehouse.silver.fhir_location",
      "lakehouse.silver.fhir_practitioner_role",
      "lakehouse.silver.fhir_endpoint",
      "lakehouse.silver.fhir_payment_notice"
    )
  }
}

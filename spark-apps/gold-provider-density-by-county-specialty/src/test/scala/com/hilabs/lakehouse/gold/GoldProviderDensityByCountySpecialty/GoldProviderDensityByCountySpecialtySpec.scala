package com.hilabs.lakehouse.gold.GoldProviderDensityByCountySpecialty

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.hilabs.lakehouse.common.Config
import com.hilabs.lakehouse.common.audit.{AuditConfig, AuditLogger, AuditSink}

/**
 * Schema-level guardrails for the standalone gold-provider-density-by-county-specialty
 * service.
 *
 * No SparkSession — the test JVM stays fast in CI. The intent is to lock in the
 * public contract (target FQN, partition spec, column list, MERGE SQL shape,
 * checkpoint + query names, silver source) so refactoring inside the transform
 * cannot silently change what hits the Iceberg catalog. These mirror the
 * guardrails that lived in the monolithic gold-transformer before the split.
 */
class GoldProviderDensityByCountySpecialtySpec extends AnyFunSuite with Matchers {

  // Minimal AppConfig fixture — mirrors prod application.conf with obviously
  // test-y values.
  private val testCfg: Config.AppConfig = Config.AppConfig(
    appName = "gold-provider-density-by-county-specialty-test",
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
  private val audit: AuditLogger   = AuditLogger.withSink(disabledAuditCfg, AuditSink.Noop)
  private val transform: Transform = new Transform(audit)

  test("transform name matches the service / checkpoint key") {
    transform.name shouldBe "provider_density_by_county_specialty"
    transform.serviceName shouldBe "gold-provider-density-by-county-specialty"
  }

  test("target table lives under lakehouse.gold") {
    transform.targetTable(testCfg) shouldBe "lakehouse.gold.provider_density_by_county_specialty"
    Schema.targetTable(testCfg) shouldBe "lakehouse.gold.provider_density_by_county_specialty"
  }

  test("partition spec truncates on state (geo-first pruning per spec)") {
    Schema.Partition should include("truncate(2, state)")
  }

  test("columns SQL fragment carries every documented density column at the proven grain") {
    val cols = Schema.Columns
    Seq(
      "state", "county", "taxonomy_code",
      "provider_count", "active_provider_count",
      "_gold_ingest_ts"
    ).foreach { col =>
      cols should include(col)
    }
    // DISTINCT-NPI counts are non-additive aggregates -> BIGINT.
    cols should include("provider_count         BIGINT")
    cols should include("active_provider_count  BIGINT")
  }

  test("mergeSql is well-formed: MERGE INTO + (state,county,taxonomy) ON + UPDATE + INSERT") {
    val sql = transform.mergeSql(testCfg, "src_view")
    sql should include("MERGE INTO lakehouse.gold.provider_density_by_county_specialty")
    sql should include("ON tgt.state = src.state")
    sql should include("AND tgt.county = src.county")
    sql should include("AND tgt.taxonomy_code = src.taxonomy_code")
    sql should include("WHEN MATCHED")
    sql should include("UPDATE SET")
    sql should include("WHEN NOT MATCHED THEN INSERT")
    // Every non-key column must appear in the UPDATE clause.
    Seq("provider_count", "active_provider_count", "_gold_ingest_ts").foreach { col =>
      sql should include(s"$col = src.$col")
    }
    // The business key columns must appear in the INSERT column list.
    sql should include("(state, county, taxonomy_code, provider_count, active_provider_count, _gold_ingest_ts)")
    // Idempotency guard — the SQL must require src to be newer than tgt.
    sql should include("src._gold_ingest_ts > tgt._gold_ingest_ts")
  }

  test("query and checkpoint names are stable and unique") {
    transform.queryName shouldBe "gold_provider_density_by_county_specialty"
    transform.checkpointLocation(testCfg) should include("/gold-provider-density-by-county-specialty/")
    transform.checkpointLocation(testCfg) should include("lakehouse_gold_provider_density_by_county_specialty")
  }

  test("silver source FQN resolves under lakehouse.silver.fhir_practitioner_role") {
    Transform.SilverSources.All should contain("lakehouse.silver.fhir_practitioner_role")
    Transform.SilverSources.PractitionerRole shouldBe "lakehouse.silver.fhir_practitioner_role"
  }
}

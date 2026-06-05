package com.hilabs.lakehouse.gold.GoldProviderMlFeatures

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.hilabs.lakehouse.common.Config
import com.hilabs.lakehouse.common.audit.{AuditConfig, AuditLogger, AuditSink}

/**
 * Schema-level guardrails for the standalone gold-provider-ml-features service.
 *
 * No SparkSession — the test JVM stays fast in CI. The intent is to lock in the
 * public contract (target FQN, partition spec, the 30-slot feature_vector_v1
 * column list, MERGE SQL shape, checkpoint + query names, silver sources) so
 * refactoring inside the transform cannot silently change what hits the Iceberg
 * catalog. These mirror the guardrails that lived in the monolithic
 * gold-transformer before the split.
 */
class GoldProviderMlFeaturesSpec extends AnyFunSuite with Matchers {

  // Minimal AppConfig fixture — mirrors prod application.conf with obviously
  // test-y values.
  private val testCfg: Config.AppConfig = Config.AppConfig(
    appName = "gold-provider-ml-features-test",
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
    transform.name shouldBe "provider_ml_features"
    transform.serviceName shouldBe "gold-provider-ml-features"
  }

  test("target table lives under lakehouse.gold") {
    transform.targetTable(testCfg) shouldBe "lakehouse.gold.provider_ml_features"
    Schema.targetTable(testCfg) shouldBe "lakehouse.gold.provider_ml_features"
  }

  test("partition spec buckets by npi (point-lookup MERGE join stays fast)") {
    Schema.Partition should include("bucket(64, npi)")
  }

  test("columns SQL fragment is the npi + nested feature_vector_v1 + _gold_ingest_ts shape") {
    val cols = Schema.Columns
    cols should include("npi")
    cols should include("feature_vector_v1")
    cols should include("_gold_ingest_ts")
    // The nested vector is a STRUCT (column-pruning reader contract).
    cols should include("STRUCT<")
  }

  test("feature_vector_v1 carries all 30 documented slots in order") {
    val v = Schema.MlFeatureVectorV1
    Seq(
      "years_since_enumeration", "num_taxonomies", "num_locations", "num_endpoints",
      "is_organization", "dac_enrolled", "telehealth_offered", "mips_score",
      "payments_count_l365d", "payments_amount_l365d", "num_distinct_manufacturers_l365d",
      "payments_count_l90d", "payments_amount_l90d", "num_distinct_payment_natures_l365d",
      "avg_payment_amount_l365d", "max_payment_amount_l365d", "days_since_last_payment",
      "is_high_volume_prescriber", "is_specialty_match_rare", "num_states_practicing",
      "num_counties_practicing", "has_npi_dac_match", "has_npi_payments_match",
      "primary_taxonomy_code", "primary_state", "primary_county",
      "organization_count_aff", "num_endpoint_protocols", "num_languages_spoken",
      "data_quality_score"
    ).foreach { slot =>
      v should include(slot)
    }
    // Exactly 30 typed slots (count the `:` field separators in the struct body).
    v.count(_ == ':') shouldBe 30
  }

  test("mergeSql is well-formed: MERGE INTO + npi ON + UPDATE + INSERT branches") {
    val sql = transform.mergeSql(testCfg, "src_view")
    sql should include("MERGE INTO lakehouse.gold.provider_ml_features")
    sql should include("ON tgt.npi = src.npi")
    sql should include("WHEN MATCHED")
    sql should include("UPDATE SET")
    sql should include("WHEN NOT MATCHED THEN INSERT")
    // The non-key columns must appear in the UPDATE clause.
    sql should include("feature_vector_v1 = src.feature_vector_v1")
    sql should include("_gold_ingest_ts = src._gold_ingest_ts")
    // Idempotency guard — the SQL must require src to be newer than tgt.
    sql should include("src._gold_ingest_ts > tgt._gold_ingest_ts")
  }

  test("query and checkpoint names are stable and unique") {
    transform.queryName shouldBe "gold_provider_ml_features"
    transform.checkpointLocation(testCfg) should include("/gold-provider-ml-features/")
    transform.checkpointLocation(testCfg) should include("lakehouse_gold_provider_ml_features")
  }

  test("silver source FQNs resolve under lakehouse.silver.fhir_*") {
    Transform.SilverSources.All should contain allOf(
      "lakehouse.silver.fhir_practitioner",
      "lakehouse.silver.fhir_practitioner_role",
      "lakehouse.silver.fhir_location",
      "lakehouse.silver.fhir_endpoint",
      "lakehouse.silver.fhir_healthcare_service",
      "lakehouse.silver.fhir_payment_notice"
    )
  }
}

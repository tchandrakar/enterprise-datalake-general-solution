package com.hilabs.lakehouse.gold.GoldPaymentVelocityTimeseries

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.hilabs.lakehouse.common.Config
import com.hilabs.lakehouse.common.audit.{AuditConfig, AuditLogger, AuditSink}

/**
 * Schema-level guardrails for the standalone gold-payment-velocity-timeseries
 * service.
 *
 * No SparkSession — the test JVM stays fast in CI. The intent is to lock in the
 * public contract (target FQN, partition spec, column list, MERGE SQL shape,
 * checkpoint + query names, silver source FQN) so refactoring inside the
 * transform cannot silently change what hits the Iceberg catalog. These mirror
 * the guardrails that lived in the monolithic gold-transformer before the split.
 */
class GoldPaymentVelocityTimeseriesSpec extends AnyFunSuite with Matchers {

  // Minimal AppConfig fixture — mirrors prod application.conf with obviously
  // test-y values.
  private val testCfg: Config.AppConfig = Config.AppConfig(
    appName = "gold-payment-velocity-timeseries-test",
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
    transform.name shouldBe "payment_velocity_timeseries"
    transform.serviceName shouldBe "gold-payment-velocity-timeseries"
  }

  test("target table lives under lakehouse.gold") {
    transform.targetTable(testCfg) shouldBe "lakehouse.gold.payment_velocity_timeseries"
    Schema.targetTable(testCfg) shouldBe "lakehouse.gold.payment_velocity_timeseries"
  }

  test("partition spec uses months(payment_date) per the spec") {
    Schema.Partition shouldBe "months(payment_date)"
    Schema.Partition should include("months(payment_date)")
  }

  test("columns SQL fragment carries every documented gold.payment_velocity_timeseries column") {
    val cols = Schema.Columns
    Seq(
      "payment_date",
      "manufacturer_id",
      "manufacturer_name",
      "recipient_primary_specialty_bucket",
      "total_amount_usd",
      "payment_count",
      "distinct_recipient_count",
      "avg_payment_usd",
      "rolling_7d_amount_usd",
      "rolling_30d_amount_usd",
      "zscore_vs_90d_baseline",
      "_gold_updated_ts"
    ).foreach { col =>
      cols should include(col)
    }
    // The analytics columns carry the spec's declared precisions.
    cols should include("DECIMAL(18,2)")
    cols should include("DECIMAL(8,3)")
  }

  test("mergeSql is well-formed: MERGE INTO + 3-col business-key ON + UPDATE + INSERT branches") {
    val sql = transform.mergeSql(testCfg, "src_view")
    sql should include("MERGE INTO lakehouse.gold.payment_velocity_timeseries")
    // Composite key join on all three grain columns.
    sql should include("tgt.payment_date = src.payment_date")
    sql should include("tgt.manufacturer_id = src.manufacturer_id")
    sql should include("tgt.recipient_primary_specialty_bucket = src.recipient_primary_specialty_bucket")
    sql should include("WHEN MATCHED")
    sql should include("UPDATE SET")
    sql should include("WHEN NOT MATCHED THEN INSERT")
    // Every non-key column must appear in the UPDATE clause.
    Seq(
      "manufacturer_name",
      "total_amount_usd",
      "payment_count",
      "distinct_recipient_count",
      "avg_payment_usd",
      "rolling_7d_amount_usd",
      "rolling_30d_amount_usd",
      "zscore_vs_90d_baseline",
      "_gold_updated_ts"
    ).foreach { col =>
      sql should include(s"$col = src.$col")
    }
    // The grain columns must NOT be in the UPDATE SET (only in ON + INSERT).
    sql should not include "payment_date = src.payment_date,"
    // Idempotency guard — the SQL must require src to be newer than tgt.
    sql should include("src._gold_updated_ts > tgt._gold_updated_ts")
  }

  test("query and checkpoint names are stable and unique") {
    transform.queryName shouldBe "gold_payment_velocity_timeseries"
    transform.checkpointLocation(testCfg) should include("/gold-payment-velocity-timeseries/")
    transform.checkpointLocation(testCfg) should include("lakehouse_gold_payment_velocity_timeseries")
  }

  test("silver source FQN resolves under lakehouse.silver.fhir_payment_notice") {
    Transform.SilverSources.PaymentNotice shouldBe "lakehouse.silver.fhir_payment_notice"
    Transform.SilverSources.All should contain("lakehouse.silver.fhir_payment_notice")
  }

  test("rolling lookback covers the 90-day z-score baseline with headroom") {
    Transform.RollingLookbackDays should be >= 90
  }
}

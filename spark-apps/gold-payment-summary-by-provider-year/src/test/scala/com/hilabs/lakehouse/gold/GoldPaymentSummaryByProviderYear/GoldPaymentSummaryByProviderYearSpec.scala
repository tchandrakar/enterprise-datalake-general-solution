package com.hilabs.lakehouse.gold.GoldPaymentSummaryByProviderYear

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.hilabs.lakehouse.common.Config
import com.hilabs.lakehouse.common.audit.{AuditConfig, AuditLogger, AuditSink}

/**
 * Schema-level guardrails for the standalone gold-payment-summary-by-provider-year
 * service.
 *
 * No SparkSession — the test JVM stays fast in CI. The intent is to lock in the
 * public contract (target FQN, partition spec, column list, MERGE SQL shape,
 * checkpoint + query names, silver source, extension URLs) so refactoring inside
 * the transform cannot silently change what hits the Iceberg catalog. These
 * mirror the guardrails that lived in the monolithic gold-transformer before the
 * split — upgraded to the full authoritative 13-column DDL.
 */
class GoldPaymentSummaryByProviderYearSpec extends AnyFunSuite with Matchers {

  // Minimal AppConfig fixture — mirrors prod application.conf with obviously
  // test-y values.
  private val testCfg: Config.AppConfig = Config.AppConfig(
    appName = "gold-payment-summary-by-provider-year-test",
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
    transform.name shouldBe "payment_summary_by_provider_year"
    transform.serviceName shouldBe "gold-payment-summary-by-provider-year"
  }

  test("target table lives under lakehouse.gold") {
    transform.targetTable(testCfg) shouldBe "lakehouse.gold.payment_summary_by_provider_year"
    Schema.targetTable(testCfg) shouldBe "lakehouse.gold.payment_summary_by_provider_year"
  }

  test("partition spec uses program_year then bucket(64, npi) per the spec") {
    Schema.Partition should include("program_year")
    Schema.Partition should include("bucket(64, npi)")
    // program_year must come FIRST (identity partition for the dominant filter).
    Schema.Partition.indexOf("program_year") should be < Schema.Partition.indexOf("bucket(64, npi)")
  }

  test("columns SQL fragment carries every authoritative gold column + grain key") {
    val cols = Schema.Columns
    Seq(
      "npi", "program_year", "nature_of_payment",
      "total_amount_usd", "payment_count",
      "distinct_manufacturer_count", "distinct_product_count",
      "first_payment_date", "last_payment_date",
      "largest_single_payment_usd",
      "travel_payment_amount_usd", "food_payment_amount_usd",
      "pct_of_provider_year_total", "_gold_updated_ts"
    ).foreach { col =>
      cols should include(col)
    }
    // Precision-sensitive types from the spec DDL.
    cols should include("DECIMAL(18,2)")
    cols should include("DECIMAL(6,3)")
  }

  test("mergeSql is well-formed: MERGE INTO + 3-part business-key ON + UPDATE + INSERT") {
    val sql = transform.mergeSql(testCfg, "src_view")
    sql should include("MERGE INTO lakehouse.gold.payment_summary_by_provider_year")
    // Composite business key — all three key predicates must be present.
    sql should include("tgt.npi = src.npi")
    sql should include("tgt.program_year = src.program_year")
    sql should include("tgt.nature_of_payment = src.nature_of_payment")
    sql should include("WHEN MATCHED")
    sql should include("UPDATE SET")
    sql should include("WHEN NOT MATCHED THEN INSERT")
    // Every measure column must appear in the UPDATE clause.
    Seq(
      "total_amount_usd", "payment_count",
      "distinct_manufacturer_count", "distinct_product_count",
      "first_payment_date", "last_payment_date",
      "largest_single_payment_usd",
      "travel_payment_amount_usd", "food_payment_amount_usd",
      "pct_of_provider_year_total", "_gold_updated_ts"
    ).foreach { col =>
      sql should include(s"$col = src.$col")
    }
    // Idempotency guard — the SQL must require src to be newer than tgt.
    sql should include("src._gold_updated_ts > tgt._gold_updated_ts")
  }

  test("query and checkpoint names are stable and unique") {
    transform.queryName shouldBe "gold_payment_summary_by_provider_year"
    transform.checkpointLocation(testCfg) should include("/gold-payment-summary-by-provider-year/")
    transform.checkpointLocation(testCfg) should include("lakehouse_gold_payment_summary_by_provider_year")
  }

  test("silver source FQN resolves to lakehouse.silver.fhir_payment_notice") {
    Transform.SilverSources.PaymentNotice shouldBe "lakehouse.silver.fhir_payment_notice"
    Transform.SilverSources.All should contain("lakehouse.silver.fhir_payment_notice")
  }

  test("sunshine-act extension URLs match the silver-fhir mapping contract") {
    Transform.NatureOfPaymentExtUrl shouldBe
      "http://cms.gov/sunshine-act/StructureDefinition/nature-of-payment"
    Transform.ProgramYearExtUrl shouldBe
      "http://cms.gov/sunshine-act/StructureDefinition/program-year"
    Transform.AssociatedProductExtUrl shouldBe
      "http://cms.gov/sunshine-act/StructureDefinition/associated-product"
    Transform.UsNpiSystem shouldBe "http://hl7.org/fhir/sid/us-npi"
  }
}

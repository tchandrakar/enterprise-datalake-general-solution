package com.hilabs.lakehouse.control.service

import com.hilabs.lakehouse.control.config.{IngestionProps, ProducerProps, TrinoProps}
import com.hilabs.lakehouse.control.exception.BadRequestException
import com.hilabs.lakehouse.control.models.QueryRequest
import com.typesafe.config.ConfigFactory
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import play.api.Configuration

/**
 * Pure-logic unit tests ported from the Java JUnit suite — they exercise the
 * deterministic parts of the services (config-driven dataset inference, Trino
 * SQL validation/limit/time-travel, Kafka lag math, Spark submit envelope, and
 * EventsService type/layer mapping) without standing up Trino/Kafka/Spark.
 *
 * NOTE: the build's surefire/sbt test step is configured to skip tests; this
 * suite compiles and is runnable on demand (`sbt controlPlaneApi/test`).
 */
class ServiceLogicSpec extends AnyFunSuite with Matchers:

  // ---- IngestionService dataset inference (genericity / config-driven) ------

  // Construct IngestionProps from the seeded application.conf rules so the test
  // also proves the config wiring reproduces the old hardcoded behaviour.
  private val ingestionConf = Configuration(ConfigFactory.parseString(
    """ingestion.dataset-inference = [
      |  { pattern = "npidata_pfile",     match = "prefix",   datasetId = "nppes_npi_monthly" },
      |  { pattern = "othername_pfile",   match = "prefix",   datasetId = "nppes_othername" },
      |  { pattern = "pl_pfile",          match = "prefix",   datasetId = "nppes_pracloc" },
      |  { pattern = "endpoint_pfile",    match = "prefix",   datasetId = "nppes_endpoint" },
      |  { pattern = "dac_",              match = "prefix",   datasetId = "dac_national" },
      |  { pattern = "downloadablefile",  match = "contains", datasetId = "dac_national" },
      |  { pattern = "op_dtl_gnrl",       match = "prefix",   datasetId = "op_general_payments_yearly" }
      |]""".stripMargin))

  // Real ProducerProps (all keys default off an empty producer block) — the
  // IngestionServiceImpl ctor eagerly reads producerProps.timeoutMs.
  private val producerProps =
    new ProducerProps(Configuration(ConfigFactory.parseString("producer {}")))
  private val ingestion =
    new IngestionServiceImpl(null, producerProps, null, new IngestionProps(ingestionConf), null)(using
      scala.concurrent.ExecutionContext.global)

  test("dataset inference: nppes monthly npi") {
    ingestion.inferDatasetId("npidata_pfile_20050523-20260510.csv") shouldBe Some("nppes_npi_monthly")
  }
  test("dataset inference: nppes other name") {
    ingestion.inferDatasetId("othername_pfile_x.csv") shouldBe Some("nppes_othername")
  }
  test("dataset inference: nppes practice location") {
    ingestion.inferDatasetId("pl_pfile_x.csv") shouldBe Some("nppes_pracloc")
  }
  test("dataset inference: nppes endpoint") {
    ingestion.inferDatasetId("endpoint_pfile_x.csv") shouldBe Some("nppes_endpoint")
  }
  test("dataset inference: dac (contains downloadablefile, case-insensitive)") {
    ingestion.inferDatasetId("DAC_NationalDownloadableFile.csv") shouldBe Some("dac_national")
  }
  test("dataset inference: open payments general") {
    ingestion.inferDatasetId("OP_DTL_GNRL_PGYR2024_P01232026.csv") shouldBe Some("op_general_payments_yearly")
  }
  test("dataset inference: unknown returns None") {
    ingestion.inferDatasetId("readme.txt") shouldBe None
  }

  // ---- TrinoService validate / limit / time-travel --------------------------

  private val trinoProps = new TrinoProps(Configuration(ConfigFactory.parseString(
    """trino.jdbc { url = "jdbc:trino://x/y", user = "admin", password = "", catalog = "lakehouse", default-schema = "bronze" }
      |trino.pool { maximum-size = 10, connection-timeout-ms = 10000, idle-timeout-ms = 60000 }
      |trino.query { default-limit = 100, max-limit = 1000, default-timeout-ms = 30000 }""".stripMargin)))
  // pool is unused for the pure-function seams.
  private val trino = new TrinoServiceImpl(null, trinoProps)

  private def q(sql: String, limit: Option[Int] = None): QueryRequest =
    QueryRequest(sql, limit, None, None, None, None, None)

  test("trino: SELECT accepted and default limit injected") {
    trino.testValidate(q("SELECT a, b FROM bronze.nppes_npi")).toUpperCase should endWith("LIMIT 100")
  }
  test("trino: existing LIMIT respected (no second LIMIT)") {
    val sql = trino.testValidate(q("SELECT 1 FROM x LIMIT 5"))
    sql.toUpperCase.sliding("LIMIT".length).count(_ == "LIMIT") shouldBe 1
  }
  test("trino: limit clamped to max") {
    trino.testValidate(q("SELECT a FROM t", Some(999999))) should endWith("LIMIT 1000")
  }
  test("trino: empty sql rejected") {
    a[BadRequestException] should be thrownBy trino.testValidate(q("   "))
  }
  test("trino: DELETE rejected") {
    a[BadRequestException] should be thrownBy trino.testValidate(q("DELETE FROM t"))
  }
  test("trino: INSERT rejected") {
    a[BadRequestException] should be thrownBy trino.testValidate(q("INSERT INTO t VALUES (1)"))
  }
  test("trino: stacked statement rejected") {
    a[BadRequestException] should be thrownBy trino.testValidate(q("SELECT 1; DROP TABLE t"))
  }
  test("trino: embedded forbidden keyword rejected") {
    a[BadRequestException] should be thrownBy trino.testValidate(q("SELECT 1 UNION ALL DELETE FROM x"))
  }
  test("trino: SHOW accepted") {
    trino.testValidate(q("SHOW SCHEMAS FROM lakehouse")) should not be null
  }
  test("trino: time-travel builds VERSION AS OF") {
    trino.testBuildTimeTravelSql("SELECT * FROM bronze.nppes_npi WHERE state='OR'", Some(12345L), None) should
      include("FOR VERSION AS OF 12345")
  }
  test("trino: time-travel builds TIMESTAMP AS OF") {
    trino.testBuildTimeTravelSql("SELECT * FROM bronze.nppes_npi", None, Some("2026-05-01T00:00:00Z")) should
      include("FOR TIMESTAMP AS OF TIMESTAMP '2026-05-01T00:00:00Z'")
  }
  test("trino: time-travel rejects both missing") {
    a[BadRequestException] should be thrownBy trino.testBuildTimeTravelSql("SELECT 1 FROM t", None, None)
  }
  test("trino: time-travel rejects existing AS OF") {
    a[BadRequestException] should be thrownBy
      trino.testBuildTimeTravelSql("SELECT * FROM bronze.nppes_npi FOR VERSION AS OF 9", Some(5L), None)
  }
  test("trino: time-travel requires FROM clause") {
    a[BadRequestException] should be thrownBy trino.testBuildTimeTravelSql("VALUES 1", Some(5L), None)
  }

  // ---- KafkaService lag math ------------------------------------------------

  test("kafka lag = end - committed") { KafkaService.computePartitionLag(1000L, 900L) shouldBe 100L }
  test("kafka lag zero when equal") { KafkaService.computePartitionLag(42L, 42L) shouldBe 0L }
  test("kafka lag floors at 0 when committed ahead") { KafkaService.computePartitionLag(10L, 25L) shouldBe 0L }
  test("kafka lag zero for fresh topic") { KafkaService.computePartitionLag(0L, 0L) shouldBe 0L }
  test("kafka lag rejects negative end") {
    a[BadRequestException] should be thrownBy KafkaService.computePartitionLag(-1L, 0L)
  }
  test("kafka lag rejects negative committed") {
    a[BadRequestException] should be thrownBy KafkaService.computePartitionLag(0L, -1L)
  }
  test("kafka lag no overflow on large offsets") {
    KafkaService.computePartitionLag(Long.MaxValue - 1, Long.MaxValue - 10) shouldBe 9L
  }

  // ---- SparkMasterClient submit envelope ------------------------------------

  test("spark submit envelope has required fields + merges extras") {
    import play.api.libs.json.*
    val req = SparkMasterClient.SubmitRequest(
      "bronze-ingestor", "s3a://warehouse/_jars/bronze-ingestor-assembly.jar",
      Some("com.hilabs.lakehouse.bronze.BronzeIngestorApp"), List("--profile", "docker"),
      "spark://spark-master:7077", "3.5.1", Some("file:/opt/spark-events"),
      Map("spark.sql.shuffle.partitions" -> JsNumber(4)), Map("KAFKA_BOOTSTRAP" -> "kafka:29092"))
    val env = SparkMasterClient.buildSubmitEnvelope(req)
    (env \ "action").as[String] shouldBe "CreateSubmissionRequest"
    (env \ "appResource").as[String] shouldBe req.appResource
    (env \ "mainClass").as[String] shouldBe req.mainClass.get
    (env \ "clientSparkVersion").as[String] shouldBe "3.5.1"
    (env \ "appArgs").as[List[String]] shouldBe List("--profile", "docker")
    val props = (env \ "sparkProperties").as[JsObject]
    (props \ "spark.master").as[String] shouldBe "spark://spark-master:7077"
    (props \ "spark.app.name").as[String] shouldBe "bronze-ingestor"
    (props \ "spark.submit.deployMode").as[String] shouldBe "cluster"
    (props \ "spark.driver.supervise").as[String] shouldBe "true"
    (props \ "spark.sql.shuffle.partitions").as[Int] shouldBe 4
    (props \ "spark.eventLog.enabled").as[String] shouldBe "true"
    (props \ "spark.eventLog.dir").as[String] shouldBe "file:/opt/spark-events"
    ((env \ "environmentVariables" \ "KAFKA_BOOTSTRAP").as[String]) shouldBe "kafka:29092"
  }

  test("spark submit envelope: appArgs default to empty + no eventLog when dir absent") {
    import play.api.libs.json.*
    val req = SparkMasterClient.SubmitRequest(
      "x", "s3a://x.jar", Some("Main"), Nil, "spark://x:7077", "3.5.1", None, Map.empty, Map.empty)
    val env = SparkMasterClient.buildSubmitEnvelope(req)
    (env \ "appArgs").as[List[String]] shouldBe Nil
    (env \ "sparkProperties").as[JsObject].keys should not contain "spark.eventLog.enabled"
  }

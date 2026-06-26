package com.hilabs.lakehouse.control.config

import jakarta.inject.{Inject, Singleton}
import play.api.Configuration

import scala.jdk.CollectionConverters.*

/**
 * Typed config holders, ported 1:1 from the Spring `@ConfigurationProperties`
 * beans. Each reads its block out of the injected Play [[Configuration]]
 * (HOCON `conf/application.conf`). Defaults match the old Java field defaults so
 * a missing key behaves identically.
 */

// ---- iceberg.* -------------------------------------------------------------

final case class IcebergS3(
    endpoint: String, accessKey: String, secretKey: String,
    region: String, pathStyleAccess: Boolean
)
final case class IcebergJdbc(url: String, user: String, password: String)
final case class IcebergCatalog(
    name: String, jdbc: IcebergJdbc, warehouse: String, s3: IcebergS3
)

@Singleton
class IcebergProps @Inject() (config: Configuration):
  val catalog: IcebergCatalog =
    val c = config.get[Configuration]("iceberg.catalog")
    val j = c.get[Configuration]("jdbc")
    val s = c.get[Configuration]("s3")
    IcebergCatalog(
      name = c.getOptional[String]("name").getOrElse("lakehouse"),
      jdbc = IcebergJdbc(j.get[String]("url"), j.get[String]("user"), j.get[String]("password")),
      warehouse = c.getOptional[String]("warehouse").getOrElse("s3a://warehouse/"),
      s3 = IcebergS3(
        endpoint = s.get[String]("endpoint"),
        accessKey = s.get[String]("access-key"),
        secretKey = s.get[String]("secret-key"),
        region = s.getOptional[String]("region").getOrElse("us-east-1"),
        pathStyleAccess = s.getOptional[Boolean]("path-style-access").getOrElse(true)
      )
    )

// ---- trino.* ---------------------------------------------------------------

final case class TrinoJdbc(
    url: String, user: String, password: String, catalog: String, defaultSchema: String
)
final case class TrinoPool(maximumSize: Int, connectionTimeoutMs: Long, idleTimeoutMs: Long)
final case class TrinoQuery(defaultLimit: Int, maxLimit: Int, defaultTimeoutMs: Long)

@Singleton
class TrinoProps @Inject() (config: Configuration):
  private val c = config.get[Configuration]("trino")
  val jdbc: TrinoJdbc =
    val j = c.get[Configuration]("jdbc")
    TrinoJdbc(
      url = j.get[String]("url"),
      user = j.getOptional[String]("user").getOrElse("admin"),
      password = j.getOptional[String]("password").getOrElse(""),
      catalog = j.getOptional[String]("catalog").getOrElse("lakehouse"),
      defaultSchema = j.getOptional[String]("default-schema").getOrElse("bronze")
    )
  val pool: TrinoPool =
    val p = c.get[Configuration]("pool")
    TrinoPool(
      maximumSize = p.getOptional[Int]("maximum-size").getOrElse(10),
      connectionTimeoutMs = p.getOptional[Long]("connection-timeout-ms").getOrElse(10000L),
      idleTimeoutMs = p.getOptional[Long]("idle-timeout-ms").getOrElse(60000L)
    )
  val query: TrinoQuery =
    val q = c.get[Configuration]("query")
    TrinoQuery(
      defaultLimit = q.getOptional[Int]("default-limit").getOrElse(1000),
      maxLimit = q.getOptional[Int]("max-limit").getOrElse(100000),
      defaultTimeoutMs = q.getOptional[Long]("default-timeout-ms").getOrElse(30000L)
    )

// ---- kafka.* ---------------------------------------------------------------

final case class KafkaAdmin(requestTimeoutMs: Long)
final case class KafkaPeek(pollTimeoutMs: Long, maxRecords: Int)

@Singleton
class KafkaProps @Inject() (config: Configuration):
  private val c = config.get[Configuration]("kafka")
  val bootstrapServers: String =
    c.getOptional[String]("bootstrap-servers").getOrElse("localhost:9092")
  /** Logical name -> topic name. Insertion order preserved for the UI. */
  val topics: Map[String, String] =
    c.getOptional[Configuration]("topics")
      .map(t => t.subKeys.toList.map(k => k -> t.get[String](k)).toMap)
      .getOrElse(Map.empty)
  val admin: KafkaAdmin =
    KafkaAdmin(c.get[Configuration]("admin").getOptional[Long]("request-timeout-ms").getOrElse(10000L))
  val peek: KafkaPeek =
    val p = c.get[Configuration]("peek")
    KafkaPeek(
      pollTimeoutMs = p.getOptional[Long]("poll-timeout-ms").getOrElse(1500L),
      maxRecords = p.getOptional[Int]("max-records").getOrElse(50)
    )

// ---- spark.master.* --------------------------------------------------------

final case class SparkMaster(url: String, webUi: String, timeoutMs: Long)

@Singleton
class SparkProps @Inject() (config: Configuration):
  val master: SparkMaster =
    val m = config.get[Configuration]("spark.master")
    SparkMaster(
      url = m.getOptional[String]("url").getOrElse("http://localhost:6066"),
      webUi = m.getOptional[String]("web-ui").getOrElse("http://localhost:8080"),
      timeoutMs = m.getOptional[Long]("timeout-ms").getOrElse(8000L)
    )

// ---- producer.* ------------------------------------------------------------

@Singleton
class ProducerProps @Inject() (config: Configuration):
  private val c = config.get[Configuration]("producer")
  val baseUrl: String = c.getOptional[String]("base-url").getOrElse("http://localhost:8090")
  val replayPath: String = c.getOptional[String]("replay-path").getOrElse("/api/v1/replay")
  val pendingPath: String = c.getOptional[String]("pending-path").getOrElse("/api/v1/pending")
  val timeoutMs: Long = c.getOptional[Long]("timeout-ms").getOrElse(10000L)

// ---- landing.* -------------------------------------------------------------

@Singleton
class LandingProps @Inject() (config: Configuration):
  private val c = config.get[Configuration]("landing")
  val incomingDir: String = c.getOptional[String]("incoming-dir").getOrElse("./landing/incoming")
  val processedDir: String = c.getOptional[String]("processed-dir").getOrElse("./landing/_processed")
  val failedDir: String = c.getOptional[String]("failed-dir").getOrElse("./landing/_failed")

// ---- metrics.* -------------------------------------------------------------

@Singleton
class MetricsProps @Inject() (config: Configuration):
  private val c = config.get[Configuration]("metrics")
  val ringBufferCapacityPerNode: Int =
    c.getOptional[Int]("ring-buffer.capacity-per-node").getOrElse(720)
  val defaultWindowMinutes: Int =
    c.getOptional[Int]("default-window-minutes").getOrElse(15)

// ---- topology.* ------------------------------------------------------------

@Singleton
class TopologyProps @Inject() (config: Configuration):
  private val c = config.get[Configuration]("topology")
  val resource: String = c.getOptional[String]("resource").getOrElse("topology.json")
  val refreshSeconds: Int = c.getOptional[Int]("refresh-seconds").getOrElse(60)

// ---- jobs.registry[] -------------------------------------------------------

final case class JobDef(
    id: String, name: String, kind: String,
    mainClass: Option[String], description: Option[String]
)

@Singleton
class JobsProps @Inject() (config: Configuration):
  val registry: List[JobDef] =
    config.underlying.getConfigList("jobs.registry").asScala.toList.map { j =>
      def opt(k: String): Option[String] = if j.hasPath(k) then Some(j.getString(k)) else None
      JobDef(
        id = j.getString("id"),
        name = j.getString("name"),
        kind = if j.hasPath("kind") then j.getString("kind") else "SPARK_STREAMING",
        mainClass = opt("mainClass"),
        description = opt("description")
      )
    }

// ---- ingestion.dataset-inference[] (genericity) ----------------------------

/** match = "prefix" (filename starts with pattern) | "contains". */
final case class DatasetInferenceRule(pattern: String, `match`: String, datasetId: String)

@Singleton
class IngestionProps @Inject() (config: Configuration):
  /**
   * Filename → datasetId rules. Replaces the hardcoded NPPES/DAC/OpenPayments
   * patterns from the Java `IngestionService.inferDatasetId`, so an enterprise
   * can plug in its own datasets via config. First matching rule wins.
   */
  val datasetInference: List[DatasetInferenceRule] =
    if config.underlying.hasPath("ingestion.dataset-inference") then
      config.underlying.getConfigList("ingestion.dataset-inference").asScala.toList.map { r =>
        DatasetInferenceRule(
          pattern = r.getString("pattern"),
          `match` = if r.hasPath("match") then r.getString("match") else "prefix",
          datasetId = r.getString("datasetId")
        )
      }
    else List.empty

// ---- control-plane.db.* ----------------------------------------------------

@Singleton
class ControlPlaneDbProps @Inject() (config: Configuration):
  private val c = config.get[Configuration]("control-plane.db")
  val url: Option[String] = c.getOptional[String]("url").filter(_.trim.nonEmpty)

// ---- app.* + transform.* (settings metadata) ------------------------------

@Singleton
class AppProps @Inject() (config: Configuration):
  val name: String = config.getOptional[String]("app.name").getOrElse("control-plane-api")
  val version: String = config.getOptional[String]("app.version").getOrElse("0.1.0-SNAPSHOT")
  val pollIntervalMs: Int = config.getOptional[Int]("app.poll-interval-ms").getOrElse(5000)
  val coverageEnforced: Boolean =
    config.getOptional[Boolean]("transform.coverage-enforced").getOrElse(true)

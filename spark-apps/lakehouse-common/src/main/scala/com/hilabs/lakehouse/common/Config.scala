package com.hilabs.lakehouse.common

import com.typesafe.scalalogging.StrictLogging
import pureconfig._
import pureconfig.generic.auto._
import pureconfig.error.ConfigReaderFailures

/**
 * App-level configuration shared by every streaming app.
 *
 * Loading strategy:
 *   1. Read `application.conf` (HOCON) from the classpath, with substitutions
 *      already resolved against the JVM environment by Typesafe Config.
 *   2. Overlay any field explicitly set via an environment variable (a thin
 *     escape hatch for spark-submit `--conf spark.executorEnv.*` or k8s env).
 *
 * The pureconfig-derived schema is intentionally flat - each app picks the
 * sub-section it needs (e.g. bronze app uses Kafka + MinIO + Catalog).
 */
object Config extends StrictLogging {

  // ---------------------------------------------------------------------------
  // Case classes
  // ---------------------------------------------------------------------------
  final case class KafkaConfig(
    bootstrapServers: String,
    groupIdPrefix:    String           = "lakehouse",
    securityProtocol: String           = "PLAINTEXT",
    extraOptions:     Map[String, String] = Map.empty
  )

  final case class MinioConfig(
    endpoint:    String,            // e.g. http://minio:9000
    accessKey:   String,
    secretKey:   String,
    region:      String  = "us-east-1",
    pathStyle:   Boolean = true,
    sslEnabled:  Boolean = false
  )

  final case class CatalogConfig(
    name:        String = "lakehouse",
    jdbcUrl:     String,
    jdbcUser:    String,
    jdbcPass:    String,
    warehouse:   String = "s3a://warehouse/"
  )

  final case class StreamingConfig(
    checkpointBase:        String = "s3a://warehouse/_checkpoints",
    triggerProcessingTime: String = "10 seconds",
    maxOffsetsPerTrigger:  Long   = 5000L,
    shufflePartitions:     Int    = 8
  )

  final case class AppConfig(
    appName:    String,
    kafka:      KafkaConfig,
    minio:      MinioConfig,
    catalog:    CatalogConfig,
    streaming:  StreamingConfig = StreamingConfig()
  )

  // ---------------------------------------------------------------------------
  // Loaders
  // ---------------------------------------------------------------------------

  /**
   * Load `AppConfig` from classpath HOCON. Throws a descriptive
   * `IllegalStateException` if the config is invalid; the caller (the app's
   * `main`) lets it bubble up so spark-submit exits non-zero.
   */
  def load(): AppConfig = {
    val raw = ConfigSource.default.load[AppConfig]
    raw.fold(
      failures => throw new IllegalStateException(renderFailures(failures)),
      cfg => {
        val patched = applyEnvOverrides(cfg)
        logger.info(s"Loaded AppConfig: app=${patched.appName} kafka=${patched.kafka.bootstrapServers} " +
          s"catalog=${patched.catalog.name} warehouse=${patched.catalog.warehouse}")
        patched
      }
    )
  }

  /**
   * Convenience for tests / interactive use - feed a HOCON string directly.
   */
  def loadFromString(hocon: String): AppConfig =
    ConfigSource.string(hocon).loadOrThrow[AppConfig]

  // ---------------------------------------------------------------------------
  // Helpers
  // ---------------------------------------------------------------------------

  /**
   * Allow a small list of environment variables to override config fields
   * without rebuilding the jar. Anything not set falls through to the HOCON
   * value loaded above.
   */
  private def applyEnvOverrides(cfg: AppConfig): AppConfig = {
    def env(k: String): Option[String] = sys.env.get(k).filter(_.nonEmpty)

    cfg.copy(
      kafka = cfg.kafka.copy(
        bootstrapServers = env("KAFKA_BOOTSTRAP_SERVERS").getOrElse(cfg.kafka.bootstrapServers)
      ),
      minio = cfg.minio.copy(
        endpoint  = env("MINIO_ENDPOINT").getOrElse(cfg.minio.endpoint),
        accessKey = env("MINIO_ACCESS_KEY").getOrElse(cfg.minio.accessKey),
        secretKey = env("MINIO_SECRET_KEY").getOrElse(cfg.minio.secretKey)
      ),
      catalog = cfg.catalog.copy(
        jdbcUrl  = env("ICEBERG_JDBC_URL").getOrElse(cfg.catalog.jdbcUrl),
        jdbcUser = env("ICEBERG_JDBC_USER").getOrElse(cfg.catalog.jdbcUser),
        jdbcPass = env("ICEBERG_JDBC_PASS").getOrElse(cfg.catalog.jdbcPass)
      )
    )
  }

  private def renderFailures(failures: ConfigReaderFailures): String =
    "Invalid configuration:\n" + failures.toList
      .map(f => s"  - ${f.description}")
      .mkString("\n")
}

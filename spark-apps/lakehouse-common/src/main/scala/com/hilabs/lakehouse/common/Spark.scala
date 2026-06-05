package com.hilabs.lakehouse.common

import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession

/**
 * Spark session factory pre-configured for the lakehouse:
 *   - Iceberg JDBC catalog `lakehouse` backed by Postgres
 *   - S3A filesystem pointed at MinIO
 *   - Kryo serializer
 *   - Sensible streaming defaults
 *
 * Apps call `Spark.buildSparkSession("bronze-ingestor")` and get back a fully
 * wired `SparkSession`. Configuration is sourced from `Config.load()` unless an
 * explicit `AppConfig` is supplied (for tests).
 */
object Spark extends StrictLogging {

  /** Build a SparkSession, loading config from classpath/env. */
  def buildSparkSession(appName: String): SparkSession =
    buildSparkSession(appName, Config.load())

  /** Build a SparkSession with an explicit `AppConfig`. */
  def buildSparkSession(appName: String, cfg: Config.AppConfig): SparkSession = {
    val sparkConf = baseConf(appName, cfg)
    logSummary(appName, cfg)

    val spark = SparkSession
      .builder()
      .appName(appName)
      .config(sparkConf)
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    spark
  }

  /**
   * Build the underlying `SparkConf`. Exposed so tests can introspect what
   * we would have configured without actually building a SparkSession.
   */
  def baseConf(appName: String, cfg: Config.AppConfig): SparkConf = {
    val conf = new SparkConf()
      .setAppName(appName)
      // ---------------------------------------------------------------
      // Serializer + general perf
      // ---------------------------------------------------------------
      // Serializer + AQE are env-configurable (defaults: Java serializer, AQE off —
      // Spark disables AQE for streaming anyway). Kept toggleable for tuning.
      .set("spark.serializer",
        sys.env.getOrElse("SPARK_SERIALIZER", "org.apache.spark.serializer.JavaSerializer"))
      .set("spark.sql.shuffle.partitions", cfg.streaming.shufflePartitions.toString)
      .set("spark.sql.adaptive.enabled", sys.env.getOrElse("SPARK_AQE_ENABLED", "false"))
      .set("spark.sql.adaptive.coalescePartitions.enabled", sys.env.getOrElse("SPARK_AQE_ENABLED", "false"))
      // Slower executor heartbeat: in local[*] the heartbeater otherwise tries to
      // re-register the BlockManager before NettyBlockTransferService has assigned a
      // port (id == null -> "Registering BlockManager null" NPE noise every 10s during
      // the ~30s startup). A longer interval lets init finish first.
      .set("spark.executor.heartbeatInterval",
        sys.env.getOrElse("SPARK_HEARTBEAT_INTERVAL", "30s"))
      .set("spark.sql.session.timeZone", "UTC")
      // ---------------------------------------------------------------
      // Iceberg JDBC catalog `lakehouse`
      // ---------------------------------------------------------------
      .set("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
      .set(s"spark.sql.catalog.${cfg.catalog.name}", "org.apache.iceberg.spark.SparkCatalog")
      .set(s"spark.sql.catalog.${cfg.catalog.name}.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
      // The Iceberg JdbcCatalog needs the V1 schema for VIEW support. The streaming
      // MERGE plan touches the catalog's view code path and otherwise throws
      // "JDBC catalog is initialized without view support" (UnsupportedOperationException),
      // which terminates the Silver query (bronze's plain append never hits it).
      // V1 auto-migrates the catalog DB (adds iceberg_views) on connect.
      .set(s"spark.sql.catalog.${cfg.catalog.name}.jdbc.schema-version", "V1")
      .set(s"spark.sql.catalog.${cfg.catalog.name}.uri", cfg.catalog.jdbcUrl)
      .set(s"spark.sql.catalog.${cfg.catalog.name}.jdbc.user", cfg.catalog.jdbcUser)
      .set(s"spark.sql.catalog.${cfg.catalog.name}.jdbc.password", cfg.catalog.jdbcPass)
      .set(s"spark.sql.catalog.${cfg.catalog.name}.warehouse", cfg.catalog.warehouse)
      .set(s"spark.sql.catalog.${cfg.catalog.name}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
      .set(s"spark.sql.catalog.${cfg.catalog.name}.s3.endpoint", cfg.minio.endpoint)
      .set(s"spark.sql.catalog.${cfg.catalog.name}.s3.path-style-access", cfg.minio.pathStyle.toString)
      .set(s"spark.sql.catalog.${cfg.catalog.name}.s3.access-key-id", cfg.minio.accessKey)
      .set(s"spark.sql.catalog.${cfg.catalog.name}.s3.secret-access-key", cfg.minio.secretKey)
      // NOTE: spark.sql.defaultCatalog is deliberately NOT pinned to the Iceberg
      // catalog in the chain — see the SPARK_DEFAULT_CATALOG handling below.
      // ---------------------------------------------------------------
      // S3A (used for raw landing reads + checkpoints)
      // ---------------------------------------------------------------
      .set("spark.hadoop.fs.s3a.endpoint", cfg.minio.endpoint)
      .set("spark.hadoop.fs.s3a.access.key", cfg.minio.accessKey)
      .set("spark.hadoop.fs.s3a.secret.key", cfg.minio.secretKey)
      .set("spark.hadoop.fs.s3a.path.style.access", cfg.minio.pathStyle.toString)
      .set("spark.hadoop.fs.s3a.connection.ssl.enabled", cfg.minio.sslEnabled.toString)
      .set("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
      .set("spark.hadoop.fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
      // ---------------------------------------------------------------
      // Streaming
      // ---------------------------------------------------------------
      .set("spark.sql.streaming.metricsEnabled", "true")
      .set("spark.sql.streaming.minBatchesToRetain", "20")

    cfg.kafka.extraOptions.foreach { case (k, v) => conf.set(s"spark.streaming.kafka.$k", v) }

    // Pinning the Iceberg catalog as `spark.sql.defaultCatalog` makes Spark's
    // `ReplaceCurrentLike` optimizer rule resolve current_namespace on EVERY
    // micro-batch — including idle foreachBatch batches that touch no table — which
    // spins up a fresh SparkCatalog + S3FileIO in the transient batch session and
    // never closes it, so the GC cleaner logs "Unclosed S3FileIO instance" each
    // batch. All our table refs are fully-qualified (lakehouse.<ns>.<table> via
    // IcebergCatalog.qualifyTable), so the session default catalog is irrelevant for
    // resolution. We leave it as the built-in catalog by default; set
    // SPARK_DEFAULT_CATALOG=lakehouse to restore the old behavior WITHOUT a rebuild.
    sys.env.get("SPARK_DEFAULT_CATALOG").map(_.trim).filter(_.nonEmpty)
      .foreach(c => conf.set("spark.sql.defaultCatalog", c))

    conf
  }

  private def logSummary(appName: String, cfg: Config.AppConfig): Unit = {
    logger.info(
      s"""SparkSession config:
         |  appName    = $appName
         |  catalog    = ${cfg.catalog.name} (jdbc=${cfg.catalog.jdbcUrl})
         |  warehouse  = ${cfg.catalog.warehouse}
         |  minio      = ${cfg.minio.endpoint} (pathStyle=${cfg.minio.pathStyle})
         |  kafka      = ${cfg.kafka.bootstrapServers}
         |  streaming  = trigger=${cfg.streaming.triggerProcessingTime} maxOffsetsPerTrigger=${cfg.streaming.maxOffsetsPerTrigger}""".stripMargin
    )
  }
}

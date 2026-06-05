import sbt._

/**
 * Centralised library coordinates for every sub-project in spark-apps.
 *
 * Conventions:
 *   - `*Provided` collections are marked `% "provided"` because the cluster (or
 *     spark-submit) supplies them at runtime; we still need them on the
 *     compile classpath so IDEs and tests work.
 *   - Iceberg + AWS bundle are NOT provided - we want them baked into the
 *     fat-jar so `spark-submit` does not need extra `--packages`.
 *   - hadoop-aws is provided because Spark 3.5.x ships a compatible hadoop
 *     runtime; we only need its API at compile time. For local `sbt run`
 *     against MinIO it can be flipped to compile in IDE.
 */
object Dependencies {

  // ---------------------------------------------------------------------------
  // Versions
  // ---------------------------------------------------------------------------
  object V {
    val Scala               = "2.13.14"

    val Spark               = "3.5.1"
    val Iceberg             = "1.6.1"
    val Hadoop              = "3.3.4"      // matches Spark 3.5.x bundled hadoop

    val Postgres            = "42.7.4"

    val Circe               = "0.14.10"
    val PureConfig          = "0.17.7"

    val ScalaLogging        = "3.9.5"
    val Logback             = "1.5.8"
    val Slf4j               = "2.0.16"

    val JsonSchemaValidator = "1.5.2"      // com.networknt
    val Jackson             = "2.17.2"     // align with Spark 3.5.1

    val HikariCP            = "5.1.0"      // JDBC pool for the Postgres audit sink

    val ScalaTest           = "3.2.19"
    val MockitoScala        = "1.17.37"
  }

  // ---------------------------------------------------------------------------
  // Spark - "provided" for fat-jar apps, but lakehouse-common still depends on
  // them at compile scope (handled per build.sbt).
  // ---------------------------------------------------------------------------
  val sparkSql           = "org.apache.spark" %% "spark-sql"                  % V.Spark
  val sparkStreaming     = "org.apache.spark" %% "spark-streaming"            % V.Spark
  val sparkStreamingKafka= "org.apache.spark" %% "spark-streaming-kafka-0-10" % V.Spark
  val sparkSqlKafka      = "org.apache.spark" %% "spark-sql-kafka-0-10"       % V.Spark
  val sparkHive          = "org.apache.spark" %% "spark-hive"                 % V.Spark

  val sparkAll: Seq[ModuleID] = Seq(
    sparkSql,
    sparkStreaming,
    sparkStreamingKafka,
    sparkSqlKafka
  )

  // Same set, but `% provided` for fat-jar packaging
  val sparkAllProvided: Seq[ModuleID] = sparkAll.map(_ % Provided)

  // ---------------------------------------------------------------------------
  // Iceberg + AWS - baked into the fat-jar
  // ---------------------------------------------------------------------------
  val icebergSparkRuntime = "org.apache.iceberg" %% "iceberg-spark-runtime-3.5" % V.Iceberg
  val icebergAwsBundle    = "org.apache.iceberg" %  "iceberg-aws-bundle"        % V.Iceberg

  // ---------------------------------------------------------------------------
  // Hadoop / S3A
  // ---------------------------------------------------------------------------
  val hadoopAws    = "org.apache.hadoop"  % "hadoop-aws"           % V.Hadoop
  val hadoopClient = "org.apache.hadoop"  % "hadoop-client-api"    % V.Hadoop

  // ---------------------------------------------------------------------------
  // JDBC catalog driver
  // ---------------------------------------------------------------------------
  val postgresJdbc = "org.postgresql" % "postgresql" % V.Postgres

  // ---------------------------------------------------------------------------
  // Postgres audit sink - HikariCP pool + the Postgres JDBC driver above.
  // Lives in lakehouse-common (com.hilabs.lakehouse.common.audit). Compile
  // scope so every transformer that depends on lakehouse-common can emit audit
  // rows without re-declaring these.
  // ---------------------------------------------------------------------------
  val hikariCp = "com.zaxxer" % "HikariCP" % V.HikariCP

  /** Everything the audit sink needs on the compile classpath. */
  val auditAll: Seq[ModuleID] = Seq(hikariCp, postgresJdbc)

  // ---------------------------------------------------------------------------
  // JSON - Circe for envelope + Jackson (Spark already drags it in)
  // ---------------------------------------------------------------------------
  val circeCore    = "io.circe" %% "circe-core"    % V.Circe
  val circeGeneric = "io.circe" %% "circe-generic" % V.Circe
  val circeParser  = "io.circe" %% "circe-parser"  % V.Circe
  val circeAll: Seq[ModuleID]  = Seq(circeCore, circeGeneric, circeParser)

  // ---------------------------------------------------------------------------
  // Config
  // ---------------------------------------------------------------------------
  val pureConfig   = "com.github.pureconfig" %% "pureconfig" % V.PureConfig

  // ---------------------------------------------------------------------------
  // Logging
  // ---------------------------------------------------------------------------
  val scalaLogging = "com.typesafe.scala-logging" %% "scala-logging"  % V.ScalaLogging
  val logback      = "ch.qos.logback"              % "logback-classic" % V.Logback
  val slf4jApi     = "org.slf4j"                   % "slf4j-api"       % V.Slf4j

  val loggingAll: Seq[ModuleID] = Seq(scalaLogging, slf4jApi, logback)

  // ---------------------------------------------------------------------------
  // JSON Schema runtime validator (for schema_hint_uri)
  // ---------------------------------------------------------------------------
  val jsonSchemaValidator = "com.networknt" % "json-schema-validator" % V.JsonSchemaValidator

  // ---------------------------------------------------------------------------
  // Test
  // ---------------------------------------------------------------------------
  val scalaTest    = "org.scalatest" %% "scalatest"            % V.ScalaTest    % Test
  val mockitoScala = "org.mockito"   %% "mockito-scala-scalatest" % V.MockitoScala % Test
  val testAll: Seq[ModuleID] = Seq(scalaTest, mockitoScala)
}

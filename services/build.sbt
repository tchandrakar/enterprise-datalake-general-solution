// ---------------------------------------------------------------------------
//  datalake control-plane backend — pure Scala 3 (Play 3.0 + Slick 3.5)
//
//  This single multi-project build replaces the previous polyglot Java/Maven
//  services (control-plane-api, producer-svc, lakehouse-audit-java).
//
//  Modules:
//    lakehouse-audit    — pure Scala 3 + Slick library (shared audit sink/reader)
//    control-plane-api  — Play 3.0 REST API for the React UI (service + impl layering)
//    producer-svc       — Play 3.0 drop-watcher + Kafka pointer producer
//
//  The Spark apps under ../spark-apps stay on Scala 2.13 (Spark 3.5 has no Scala 3
//  runtime) and are built by their own sbt build. The React UI under
//  ./pipeline-status-ui is a Node project and is not part of this build.
// ---------------------------------------------------------------------------

ThisBuild / scalaVersion     := "3.3.4"          // Scala 3 LTS (the only line Play 3.0 supports)
ThisBuild / organization     := "com.hilabs.lakehouse"
ThisBuild / version          := "0.1.0-SNAPSHOT"
ThisBuild / versionScheme    := Some("early-semver")

// Centralised dependency versions (kept in sync with the Spark apps + infra).
val slickVersion       = "3.5.2"
val playSlickVersion   = "6.1.1"   // Play 3.0 + Slick 3.5 + Scala 3.3
val postgresVersion    = "42.7.4"
val trinoJdbcVersion   = "443"
val icebergVersion     = "1.6.1"
val kafkaVersion       = "3.7.1"
val awsSdkVersion      = "2.28.16"
val jacksonVersion     = "2.17.2"
val jsonSchemaVersion  = "1.5.2"
val logbackEncoder     = "8.0"

lazy val commonSettings = Seq(
  scalacOptions ++= Seq(
    "-deprecation",
    "-feature",
    "-unchecked",
    "-Wunused:imports",
    "-Wvalue-discard"
  ),
  // Iceberg / AWS / Kafka all ship their own Jackson; pin to one line to avoid clashes.
  dependencyOverrides ++= Seq(
    "com.fasterxml.jackson.core"    % "jackson-databind"      % jacksonVersion,
    "com.fasterxml.jackson.core"    % "jackson-core"          % jacksonVersion,
    "com.fasterxml.jackson.core"    % "jackson-annotations"   % jacksonVersion,
    "com.fasterxml.jackson.datatype"% "jackson-datatype-jsr310" % jacksonVersion,
    // Play pulls jackson-module-scala 2.14.x; align it with the databind override
    // above so its strict databind-version check passes (else logback JSON config
    // fails to load at runtime with a JsonMappingException).
    "com.fasterxml.jackson.module" %% "jackson-module-scala"  % jacksonVersion
  ),
  // Force the ScalaTest runner so specs are actually discovered/run under Play 3 / Scala 3
  // (with only scalatestplus-play on the classpath, sbt found 0 suites).
  libraryDependencies += "org.scalatest" %% "scalatest" % "3.2.19" % Test,
  Test / testFrameworks := Seq(TestFramework("org.scalatest.tools.Framework"))
)

// ---------------------------------------------------------------------------
//  lakehouse-audit — shared audit library (Slick 3.5, no Play dependency)
// ---------------------------------------------------------------------------
lazy val lakehouseAudit = (project in file("lakehouse-audit"))
  .settings(commonSettings: _*)
  .settings(
    name := "lakehouse-audit",
    libraryDependencies ++= Seq(
      "com.typesafe.slick"          %% "slick"            % slickVersion,
      "com.typesafe.slick"          %% "slick-hikaricp"   % slickVersion,
      "org.postgresql"               % "postgresql"       % postgresVersion,
      "com.fasterxml.jackson.core"   % "jackson-databind" % jacksonVersion,
      "com.fasterxml.jackson.datatype" % "jackson-datatype-jsr310" % jacksonVersion,
      "org.slf4j"                    % "slf4j-api"        % "2.0.16",
      "org.scalatest"               %% "scalatest"        % "3.2.19" % Test
    )
  )

// ---------------------------------------------------------------------------
//  control-plane-api — Play 3.0 REST API
// ---------------------------------------------------------------------------
lazy val controlPlaneApi = (project in file("control-plane-api"))
  .enablePlugins(PlayScala)
  .dependsOn(lakehouseAudit)
  .settings(commonSettings: _*)
  .settings(
    name := "control-plane-api",
    libraryDependencies ++= Seq(
      guice,
      ws,
      "org.playframework"          %% "play-slick"          % playSlickVersion,
      "org.postgresql"              % "postgresql"          % postgresVersion,
      "io.trino"                    % "trino-jdbc"          % trinoJdbcVersion,
      "org.apache.iceberg"          % "iceberg-core"        % icebergVersion,
      "org.apache.iceberg"          % "iceberg-aws"         % icebergVersion,
      "org.apache.iceberg"          % "iceberg-aws-bundle"  % icebergVersion,
      "org.apache.kafka"            % "kafka-clients"       % kafkaVersion,
      "software.amazon.awssdk"      % "s3"                  % awsSdkVersion,
      "software.amazon.awssdk"      % "url-connection-client" % awsSdkVersion,
      "net.logstash.logback"        % "logstash-logback-encoder" % logbackEncoder,
      "org.scalatestplus.play"     %% "scalatestplus-play"  % "7.0.1" % Test
    ),
    // The Iceberg/AWS bundles are large; bump the assembly/dist memory a touch.
    Universal / javaOptions ++= Seq("-J-Xmx1g")
  )

// ---------------------------------------------------------------------------
//  producer-svc — Play 3.0 drop-watcher + Kafka pointer producer
// ---------------------------------------------------------------------------
lazy val producerSvc = (project in file("producer-svc"))
  .enablePlugins(PlayScala)
  .dependsOn(lakehouseAudit)
  .settings(commonSettings: _*)
  .settings(
    name := "producer-svc",
    libraryDependencies ++= Seq(
      guice,
      "org.postgresql"              % "postgresql"          % postgresVersion,
      "org.apache.kafka"            % "kafka-clients"       % kafkaVersion,
      "software.amazon.awssdk"      % "s3"                  % awsSdkVersion,
      "software.amazon.awssdk"      % "url-connection-client" % awsSdkVersion,
      "com.networknt"               % "json-schema-validator" % jsonSchemaVersion,
      "net.logstash.logback"        % "logstash-logback-encoder" % logbackEncoder,
      "org.scalatestplus.play"     %% "scalatestplus-play"  % "7.0.1" % Test
    )
  )

// Root aggregator (not itself a deployable app).
lazy val root = (project in file("."))
  .aggregate(lakehouseAudit, controlPlaneApi, producerSvc)
  .settings(
    name := "datalake-services",
    publish / skip := true
  )

import Dependencies._
import sbtassembly.AssemblyPlugin.autoImport._

// =============================================================================
// Parent build for the HiLabs Datalake POC spark-apps (INTEGRATED aggregate).
//
// Sub-projects (15 = 1 shared lib + 14 fat-jar apps):
//   * lakehouse-common                  - shared library (Spark/Iceberg helpers,
//                                          envelope, config, JSON, audit, metrics)
//   * bronze-ingestor                   - Kafka pointer events -> Iceberg bronze.*
//                                          (CoW append)
//   * silver-fhir-practitioner          - bronze NPPES/DAC  -> silver.fhir_practitioner
//   * silver-fhir-organization          - bronze NPPES      -> silver.fhir_organization
//   * silver-fhir-location              - bronze NPPES      -> silver.fhir_location
//   * silver-fhir-practitioner-role     - bronze NPPES (+silver) -> silver.fhir_practitioner_role
//   * silver-fhir-endpoint              - bronze NPPES      -> silver.fhir_endpoint
//   * silver-fhir-healthcare-service    - bronze DAC        -> silver.fhir_healthcare_service
//   * silver-fhir-payment-notice        - bronze OpenPayments -> silver.fhir_payment_notice
//   * gold-provider-360                          - silver -> gold.provider_360
//   * gold-payment-summary-by-provider-year      - silver -> gold.payment_summary_by_provider_year
//   * gold-provider-density-by-county-specialty  - silver -> gold.provider_density_by_county_specialty
//   * gold-payment-velocity-timeseries           - silver -> gold.payment_velocity_timeseries
//   * gold-provider-ml-features                  - silver -> gold.provider_ml_features
//   * maintenance-job                   - Iceberg compaction / rewrite / expire
//
// The 7 silver-fhir-* and 5 gold-* modules were each developed as a standalone
// sbt build (their own build.sbt re-declares ThisBuild axes / a sibling
// lakehouse-common ProjectRef so they can `sbt assembly` in isolation inside
// their Docker builder). The integration contract here is the inverse: the ROOT
// owns the project graph. Every app project is (re)declared below from this file
// with the shared `assemblyCommon` merge strategy, the centralised
// `Dependencies` coordinates, and the single inter-project edge that only the
// root may express — `.dependsOn(`lakehouse-common`)`. Each module directory's
// own build.sbt is intentionally NOT auto-sourced as a sub-project definition;
// the directory is mounted here purely as the project base, and all settings
// that matter for the aggregate build are restated below so the fat-jars are
// byte-compatible whether built from the module Dockerfile or from this root.
// =============================================================================

ThisBuild / scalaVersion       := V.Scala
ThisBuild / organization       := "com.hilabs"
ThisBuild / organizationName   := "HiLabs"
ThisBuild / version            := sys.env.getOrElse("BUILD_VERSION", "0.1.0-SNAPSHOT")

ThisBuild / scalacOptions ++= Seq(
  "-deprecation",
  "-feature",
  "-unchecked",
  "-encoding", "UTF-8",
  "-release", "11"          // Spark 3.5 requires Java 11/17 bytecode
)

ThisBuild / Test / parallelExecution := false
ThisBuild / Test / fork               := true

// scalafmt
ThisBuild / scalafmtOnCompile := false

// -----------------------------------------------------------------------------
// Assembly settings reused by every fat-jar app
// -----------------------------------------------------------------------------
lazy val assemblyCommon = Seq(
  assembly / assemblyMergeStrategy := {
    case PathList("META-INF", "MANIFEST.MF")                      => MergeStrategy.discard
    case PathList("META-INF", xs @ _*) if xs.lastOption.exists(s =>
           s.endsWith(".SF") || s.endsWith(".DSA") || s.endsWith(".RSA")) => MergeStrategy.discard
    case PathList("META-INF", "services", xs @ _*)                => MergeStrategy.concat
    case PathList("META-INF", "io.netty.versions.properties")     => MergeStrategy.first
    case PathList("META-INF", "native-image", _ @ _*)             => MergeStrategy.first
    case PathList("reference.conf")                               => MergeStrategy.concat
    case PathList("application.conf")                             => MergeStrategy.concat
    case "module-info.class"                                      => MergeStrategy.discard
    case PathList("META-INF", "versions", xs @ _*)                => MergeStrategy.first
    case PathList("git.properties")                               => MergeStrategy.discard
    // The baked-in iceberg-spark-runtime / iceberg-aws-bundle are shaded uber
    // jars that re-pack annotation + tooling classes which then collide with the
    // standalone jars Spark/Iceberg also drag in (jetbrains/intellij annotations,
    // apache yetus audience-annotations, arrow codegen templates, commons-codec).
    // These are byte-identical-in-purpose duplicates; take the first occurrence.
    case PathList("org", "intellij", _ @ _*)                      => MergeStrategy.first
    case PathList("org", "jetbrains", _ @ _*)                     => MergeStrategy.first
    case PathList("org", "apache", "yetus", _ @ _*)               => MergeStrategy.first
    case PathList("org", "apache", "commons", "codec", _ @ _*)    => MergeStrategy.first
    case PathList("codegen", _ @ _*)                              => MergeStrategy.first
    case PathList("google", "protobuf", _ @ _*)                   => MergeStrategy.first
    case x if x.endsWith(".proto")                                => MergeStrategy.first
    case x if x.endsWith("project.properties")                    => MergeStrategy.first
    // Resource-file collisions between the baked iceberg/aws/hadoop bundles and
    // their unshaded originals (and the app's own logback.xml). None affect
    // runtime correctness for a Spark-provided uber-jar, so take the first copy.
    case x if x.endsWith("git.properties")                        => MergeStrategy.first
    case x if x.endsWith("arrow-git.properties")                  => MergeStrategy.first
    case x if x.endsWith("public-suffix-list.txt")               => MergeStrategy.first
    case x if x.endsWith("mime.types")                            => MergeStrategy.first
    case x if x.endsWith("mailcap")                               => MergeStrategy.first
    case x if x.endsWith("logback.xml")                           => MergeStrategy.first
    case x if x.endsWith("Log4j2Plugins.dat")                     => MergeStrategy.first
    case PathList("META-INF", "DEPENDENCIES")                     => MergeStrategy.discard
    case x if x.startsWith("LICENSE")                             => MergeStrategy.first
    case x if x.startsWith("NOTICE")                              => MergeStrategy.first
    case x if x.endsWith("LICENSE") || x.endsWith("LICENSE.txt")  => MergeStrategy.first
    case x if x.endsWith("NOTICE")  || x.endsWith("NOTICE.txt")   => MergeStrategy.first
    // Final safety net: any remaining duplicate .class is resolved to the first
    // copy (standard practice for a Spark uber-jar where Spark itself is provided
    // at runtime); everything else falls through to sbt-assembly's default.
    case x if x.endsWith(".class")                                => MergeStrategy.first
    case x                                                        =>
      val old = (assembly / assemblyMergeStrategy).value
      old(x)
  },
  assembly / test            := {},
  assembly / assemblyJarName := s"${name.value}-${version.value}.jar"
)

// Dependency stack shared by every fat-jar streaming/batch app:
//   - Spark is `provided` (the bitnami/spark runtime supplies it),
//   - Iceberg + the AWS bundle ARE baked into the fat-jar,
//   - hadoop-aws is compile-time only (S3A API), provided at runtime,
//   - everything else (Circe / pureconfig / HikariCP / Postgres / audit) is
//     dragged in transitively through `lakehouse-common`.
lazy val appDeps: Seq[ModuleID] =
  sparkAllProvided ++
    Seq(icebergSparkRuntime, icebergAwsBundle) ++
    Seq(hadoopAws % Provided) ++
    Seq(postgresJdbc) ++
    testAll

// -----------------------------------------------------------------------------
// lakehouse-common - shared library, NO main class, no assembly
// -----------------------------------------------------------------------------
lazy val `lakehouse-common` = (project in file("lakehouse-common"))
  .settings(
    name := "lakehouse-common",
    // Spark is PROVIDED here too: provided deps are still on lakehouse-common's
    // compile classpath (helpers compile fine), but they are NOT propagated into
    // downstream service fat-jars. With plain `sparkAll` (compile), every service
    // that .dependsOn(lakehouse-common) transitively BUNDLED Spark (~12k classes)
    // despite its own `sparkAllProvided`, and that duplicate Spark collided with
    // the runtime /opt/spark during shuffle (BlockManagerId NPE in MERGE).
    libraryDependencies ++= sparkAllProvided        // provided - runtime supplies Spark
      ++ Seq(icebergSparkRuntime, icebergAwsBundle) // compile
      ++ Seq(hadoopAws)                             // compile
      ++ Seq(postgresJdbc)                          // catalog driver + audit sink
      ++ Seq(hikariCp)                              // Postgres audit sink pool
      ++ circeAll
      ++ Seq(pureConfig)
      ++ loggingAll
      ++ Seq(jsonSchemaValidator)
      ++ testAll
  )

// -----------------------------------------------------------------------------
// bronze-ingestor
// -----------------------------------------------------------------------------
lazy val `bronze-ingestor` = (project in file("bronze-ingestor"))
  .dependsOn(`lakehouse-common`)
  .settings(assemblyCommon: _*)
  .settings(
    name := "bronze-ingestor",
    assembly / mainClass := Some("com.hilabs.lakehouse.bronze.BronzeIngestorApp"),
    libraryDependencies ++= appDeps
  )

// -----------------------------------------------------------------------------
// silver-fhir-* — one Iceberg table per FHIR resource, MoR MERGE.
// One project per resource so each is its own container / fat-jar.
// -----------------------------------------------------------------------------
lazy val `silver-fhir-practitioner` = (project in file("silver-fhir-practitioner"))
  .dependsOn(`lakehouse-common`)
  .settings(assemblyCommon: _*)
  .settings(
    name := "silver-fhir-practitioner",
    assembly / mainClass := Some("com.hilabs.lakehouse.silver.SilverFhirPractitioner.Main"),
    libraryDependencies ++= appDeps
  )

lazy val `silver-fhir-organization` = (project in file("silver-fhir-organization"))
  .dependsOn(`lakehouse-common`)
  .settings(assemblyCommon: _*)
  .settings(
    name := "silver-fhir-organization",
    assembly / mainClass := Some("com.hilabs.lakehouse.silver.SilverFhirOrganization.Main"),
    libraryDependencies ++= appDeps
  )

lazy val `silver-fhir-location` = (project in file("silver-fhir-location"))
  .dependsOn(`lakehouse-common`)
  .settings(assemblyCommon: _*)
  .settings(
    name := "silver-fhir-location",
    assembly / mainClass := Some("com.hilabs.lakehouse.silver.SilverFhirLocation.Main"),
    libraryDependencies ++= appDeps
  )

lazy val `silver-fhir-practitioner-role` = (project in file("silver-fhir-practitioner-role"))
  .dependsOn(`lakehouse-common`)
  .settings(assemblyCommon: _*)
  .settings(
    name := "silver-fhir-practitioner-role",
    assembly / mainClass := Some("com.hilabs.lakehouse.silver.SilverFhirPractitionerRole"),
    libraryDependencies ++= appDeps
  )

lazy val `silver-fhir-endpoint` = (project in file("silver-fhir-endpoint"))
  .dependsOn(`lakehouse-common`)
  .settings(assemblyCommon: _*)
  .settings(
    name := "silver-fhir-endpoint",
    assembly / mainClass := Some("com.hilabs.lakehouse.silver.SilverFhirEndpoint.Main"),
    libraryDependencies ++= appDeps
  )

lazy val `silver-fhir-healthcare-service` = (project in file("silver-fhir-healthcare-service"))
  .dependsOn(`lakehouse-common`)
  .settings(assemblyCommon: _*)
  .settings(
    name := "silver-fhir-healthcare-service",
    assembly / mainClass := Some("com.hilabs.lakehouse.silver.SilverFhirHealthcareService.Main"),
    libraryDependencies ++= appDeps
  )

lazy val `silver-fhir-payment-notice` = (project in file("silver-fhir-payment-notice"))
  .dependsOn(`lakehouse-common`)
  .settings(assemblyCommon: _*)
  .settings(
    name := "silver-fhir-payment-notice",
    assembly / mainClass := Some("com.hilabs.lakehouse.silver.SilverFhirPaymentNotice.Main"),
    libraryDependencies ++= appDeps
  )

// -----------------------------------------------------------------------------
// gold-* — denormalised analytic marts, MoR MERGE. One project per mart.
// -----------------------------------------------------------------------------
lazy val `gold-provider-360` = (project in file("gold-provider-360"))
  .dependsOn(`lakehouse-common`)
  .settings(assemblyCommon: _*)
  .settings(
    name := "gold-provider-360",
    assembly / mainClass := Some("com.hilabs.lakehouse.gold.GoldProvider360.Main"),
    libraryDependencies ++= appDeps
  )

lazy val `gold-payment-summary-by-provider-year` = (project in file("gold-payment-summary-by-provider-year"))
  .dependsOn(`lakehouse-common`)
  .settings(assemblyCommon: _*)
  .settings(
    name := "gold-payment-summary-by-provider-year",
    assembly / mainClass := Some("com.hilabs.lakehouse.gold.GoldPaymentSummaryByProviderYear.Main"),
    libraryDependencies ++= appDeps
  )

lazy val `gold-provider-density-by-county-specialty` = (project in file("gold-provider-density-by-county-specialty"))
  .dependsOn(`lakehouse-common`)
  .settings(assemblyCommon: _*)
  .settings(
    name := "gold-provider-density-by-county-specialty",
    assembly / mainClass := Some("com.hilabs.lakehouse.gold.GoldProviderDensityByCountySpecialty.Main"),
    libraryDependencies ++= appDeps
  )

lazy val `gold-payment-velocity-timeseries` = (project in file("gold-payment-velocity-timeseries"))
  .dependsOn(`lakehouse-common`)
  .settings(assemblyCommon: _*)
  .settings(
    name := "gold-payment-velocity-timeseries",
    assembly / mainClass := Some("com.hilabs.lakehouse.gold.GoldPaymentVelocityTimeseries.Main"),
    libraryDependencies ++= appDeps
  )

lazy val `gold-provider-ml-features` = (project in file("gold-provider-ml-features"))
  .dependsOn(`lakehouse-common`)
  .settings(assemblyCommon: _*)
  .settings(
    name := "gold-provider-ml-features",
    assembly / mainClass := Some("com.hilabs.lakehouse.gold.GoldProviderMlFeatures.Main"),
    libraryDependencies ++= appDeps
  )

// -----------------------------------------------------------------------------
// maintenance-job
// -----------------------------------------------------------------------------
lazy val `maintenance-job` = (project in file("maintenance-job"))
  .dependsOn(`lakehouse-common`)
  .settings(assemblyCommon: _*)
  .settings(
    name := "maintenance-job",
    assembly / mainClass := Some("com.hilabs.lakehouse.maintenance.MaintenanceJobApp"),
    libraryDependencies ++= appDeps
  )

// -----------------------------------------------------------------------------
// config-transformer — generic metadata-driven engine. Runs EVERY enabled
// `transform_definition` (no-code silver/gold transforms authored in the UI) in
// one process: incremental Iceberg readStream -> join/filter/project/group-by-agg
// -> ensure-table-from-schema -> MERGE. The runtime counterpart to the hand-coded
// silver-fhir-* / gold-* services.
// -----------------------------------------------------------------------------
lazy val `config-transformer` = (project in file("config-transformer"))
  .dependsOn(`lakehouse-common`)
  .settings(assemblyCommon: _*)
  .settings(
    name := "config-transformer",
    assembly / mainClass := Some("com.hilabs.lakehouse.transform.Main"),
    libraryDependencies ++= appDeps
  )

// -----------------------------------------------------------------------------
// Aggregator root
// -----------------------------------------------------------------------------
lazy val root = (project in file("."))
  .aggregate(
    `lakehouse-common`,
    `bronze-ingestor`,
    `silver-fhir-practitioner`,
    `silver-fhir-organization`,
    `silver-fhir-location`,
    `silver-fhir-practitioner-role`,
    `silver-fhir-endpoint`,
    `silver-fhir-healthcare-service`,
    `silver-fhir-payment-notice`,
    `gold-provider-360`,
    `gold-payment-summary-by-provider-year`,
    `gold-provider-density-by-county-specialty`,
    `gold-payment-velocity-timeseries`,
    `gold-provider-ml-features`,
    `maintenance-job`,
    `config-transformer`
  )
  .settings(
    name           := "spark-apps",
    publish / skip := true
  )

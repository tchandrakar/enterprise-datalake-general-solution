// =============================================================================
// gold-provider-ml-features  (integrated module — settings owned by the parent build)
//
// Silver FHIR -> gold.provider_ml_features, MoR MERGE.
//
// INTEGRATION: this module is a sub-project of the spark-apps aggregate. The
// project graph, inter-project edge `dependsOn(`lakehouse-common`)`, the shared
// `assemblyCommon` merge strategy, the centralised `Dependencies` coordinates,
// and the assembly main class
//   com.hilabs.lakehouse.gold.GoldProviderMlFeatures.Main
// are all declared for this project in the ROOT ../build.sbt. sbt auto-sources
// THIS file as the project's settings, so it deliberately carries nothing that
// could conflict with the root (no ThisBuild axes, no duplicate lakehouse-common
// project, no second libraryDependencies/mainClass). The Docker image builds the
// fat-jar via `sbt "project gold-provider-ml-features" assembly` against that same root build.
// =============================================================================

name := "gold-provider-ml-features"

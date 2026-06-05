// =============================================================================
// silver-fhir-organization  (integrated module — settings owned by the parent build)
//
// Bronze NPPES (organization NPIs) -> silver.fhir_organization (US Core Organization), MoR MERGE.
//
// INTEGRATION: this module is a sub-project of the spark-apps aggregate. The
// project graph, inter-project edge `dependsOn(`lakehouse-common`)`, the shared
// `assemblyCommon` merge strategy, the centralised `Dependencies` coordinates,
// and the assembly main class
//   com.hilabs.lakehouse.silver.SilverFhirOrganization.Main
// are all declared for this project in the ROOT ../build.sbt. sbt auto-sources
// THIS file as the project's settings, so it deliberately carries nothing that
// could conflict with the root (no ThisBuild axes, no duplicate lakehouse-common
// project, no second libraryDependencies/mainClass). The Docker image builds the
// fat-jar via `sbt "project silver-fhir-organization" assembly` against that same root build.
// =============================================================================

name := "silver-fhir-organization"

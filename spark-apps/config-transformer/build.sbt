// =============================================================================
// config-transformer  (integrated module — settings owned by the parent build)
//
// Generic, metadata-driven Spark Structured Streaming engine. Instead of a
// hand-coded transform per table, it reads `transform_definition` rows from the
// control_plane Postgres DB and, per enabled definition, runs an incremental
// Iceberg readStream on the primary source -> foreachBatch (join refs, filter,
// project / group-by-agg) -> ensure target table from the schema -> MERGE on the
// merge keys. One process runs ALL enabled definitions (silver + gold).
//
// INTEGRATION: this is a sub-project of the spark-apps aggregate. The project
// graph, the `dependsOn(`lakehouse-common`)` edge, the `assemblyCommon` merge
// strategy, the shared `appDeps`, and the assembly main class
//   com.hilabs.lakehouse.transform.Main
// are declared for this project in the ROOT ../build.sbt. sbt auto-sources THIS
// file as the project's settings, so it deliberately carries nothing that could
// conflict with the root. The Docker image builds the fat-jar via
//   sbt "project config-transformer" assembly
// against that same root build.
// =============================================================================

name := "config-transformer"

// =============================================================================
// maintenance-job
//
// Scheduled Iceberg housekeeping job. Triggered out-of-band by a supercronic
// container (see Dockerfile.cron + cron/crontab) which spark-submits this fat
// jar against the spark-master REST endpoint.
//
// Operations supported (selected via --ops):
//   * compact           - rewrite_data_files (binpack, 128 MB targets)
//   * rewrite-deletes   - rewrite_position_delete_files (MoR tables only)
//   * expire            - expire_snapshots subject to RetentionPolicy
//   * orphan            - remove_orphan_files (older_than = retention - 14d)
//   * rewrite-manifests - rewrite_manifests when manifest count > 200
//
// Compile/runtime layering matches the other Spark apps - Spark + Iceberg are
// `provided` because spark-submit supplies them on the classpath.
// =============================================================================

name := "maintenance-job"

// Build settings (assemblyCommon + Scala version + scalacOptions) are
// inherited from the parent build.sbt - this file deliberately stays terse.

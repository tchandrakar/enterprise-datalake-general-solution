package com.hilabs.lakehouse.common

/**
 * Checkpoint location resolver for Spark Structured Streaming queries.
 *
 * Layout under the warehouse bucket:
 *   s3a://warehouse/_checkpoints/<appName>/<sinkName>/
 *
 *   * appName  -> the streaming app (bronze-ingestor, silver-transformer, ...)
 *   * sinkName -> the target table (e.g. "bronze.nppes_npi_monthly") with dots
 *                 replaced by `_` so it lives in a single sub-directory.
 *
 * Keeping the checkpoint root in lakehouse-common means the maintenance-job
 * can enumerate / prune them safely.
 */
object Checkpoints {

  /**
   * Build a checkpoint location for the given app + sink.
   *
   * Example:
   * {{{
   *   Checkpoints.locationFor("bronze-ingestor", "lakehouse.bronze.nppes_npi_monthly")
   *   // -> "s3a://warehouse/_checkpoints/bronze-ingestor/lakehouse_bronze_nppes_npi_monthly"
   * }}}
   */
  def locationFor(
    appName:  String,
    sinkName: String,
    cfg:      Config.AppConfig
  ): String = {
    require(appName.nonEmpty,  "appName must be non-empty")
    require(sinkName.nonEmpty, "sinkName must be non-empty")
    val safeApp  = sanitise(appName)
    val safeSink = sanitise(sinkName)
    val base     = cfg.streaming.checkpointBase.stripSuffix("/")
    s"$base/$safeApp/$safeSink"
  }

  /** Same, but using the default checkpoint base `s3a://warehouse/_checkpoints`. */
  def defaultLocationFor(appName: String, sinkName: String): String = {
    val safeApp  = sanitise(appName)
    val safeSink = sanitise(sinkName)
    s"s3a://warehouse/_checkpoints/$safeApp/$safeSink"
  }

  /** Build a checkpoint location keyed by `DatasetId`. */
  def locationForDataset(
    appName:  String,
    dataset:  DatasetId,
    cfg:      Config.AppConfig
  ): String = locationFor(appName, s"${dataset.family.name.toLowerCase}_${dataset.wireId}", cfg)

  /**
   * Sanitise a path component: replace anything outside [A-Za-z0-9-_] with `_`
   * and collapse runs of underscores. Keeps paths readable in `mc tree`.
   */
  private[common] def sanitise(s: String): String = {
    val replaced = s.map {
      case c if c.isLetterOrDigit || c == '-' || c == '_' => c
      case _                                              => '_'
    }
    replaced.replaceAll("_+", "_")
  }
}

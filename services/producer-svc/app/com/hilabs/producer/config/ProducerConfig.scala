package com.hilabs.producer.config

import com.hilabs.producer.model.IngestMode
import com.typesafe.config.Config

import scala.jdk.CollectionConverters.*

/**
 * Typed binding of the `producer.*` block in conf/application.conf — the Scala 3 / Play
 * equivalent of the old Spring `ProducerProperties`.
 *
 * Captures the watcher root, the filename-pattern -> dataset_id table, the dataset_id ->
 * topic map, and S3 / MinIO connection settings. Everything is config-driven: no dataset
 * names are hardcoded in code, so producer-svc stays a reusable, pluggable medallion
 * framework — drop a new mapping + topic in application.conf and it routes a new dataset.
 */
final case class WatcherConfig(
    root: String,
    quietPeriodMs: Long,
    pollIntervalMs: Long,
    processedSubdir: String,
    failedSubdir: String,
    ignoredPatterns: Seq[String]
)

final case class DatasetMapping(
    pattern: String,
    datasetId: String,
    format: String,
    ingestMode: IngestMode,
    primaryFileInZip: Option[String]
)

final case class S3Config(
    endpoint: String,
    region: String,
    accessKey: String,
    secretKey: String,
    bucket: String,
    pathStyleAccess: Boolean
)

final case class StatusConfig(
    recentEventBuffer: Int
)

final case class ProducerConfig(
    producerId: String,
    objectKeyTemplate: String,
    watcher: WatcherConfig,
    datasetMapping: Seq[DatasetMapping],
    topics: Map[String, String],
    s3: S3Config,
    status: StatusConfig
)

object ProducerConfig:

  /** Default canonical S3 object-key layout: `<dataset_id>/<yyyy>/<MM>/<filename>`. */
  val DefaultObjectKeyTemplate: String = "{datasetId}/{yyyy}/{MM}/{filename}"

  /** Build a [[ProducerConfig]] from the root Typesafe [[Config]] (Play's `configuration.underlying`). */
  def from(root: Config): ProducerConfig =
    val c = root.getConfig("producer")

    val watcherC = c.getConfig("watcher")
    val watcher = WatcherConfig(
      root = watcherC.getString("root"),
      quietPeriodMs = watcherC.getLong("quiet-period-ms"),
      pollIntervalMs = watcherC.getLong("poll-interval-ms"),
      processedSubdir = watcherC.getString("processed-subdir"),
      failedSubdir = watcherC.getString("failed-subdir"),
      ignoredPatterns = watcherC.getStringList("ignored-patterns").asScala.toSeq
    )

    val mappings: Seq[DatasetMapping] =
      c.getConfigList("dataset-mapping").asScala.toSeq.map { m =>
        DatasetMapping(
          pattern = m.getString("pattern"),
          datasetId = m.getString("dataset-id"),
          format = m.getString("format"),
          ingestMode = IngestMode.fromWire(m.getString("ingest-mode")),
          primaryFileInZip =
            if m.hasPath("primary-file-in-zip") then Some(m.getString("primary-file-in-zip")) else None
        )
      }

    val topicsC = c.getConfig("topics")
    val topics: Map[String, String] =
      topicsC.root().keySet().asScala.toSeq.map(k => k -> topicsC.getString(k)).toMap

    val s3C = c.getConfig("s3")
    val s3 = S3Config(
      endpoint = s3C.getString("endpoint"),
      region = s3C.getString("region"),
      accessKey = s3C.getString("access-key"),
      secretKey = s3C.getString("secret-key"),
      bucket = s3C.getString("bucket"),
      pathStyleAccess = if s3C.hasPath("path-style-access") then s3C.getBoolean("path-style-access") else true
    )

    val statusC = c.getConfig("status")
    val status = StatusConfig(recentEventBuffer = statusC.getInt("recent-event-buffer"))

    ProducerConfig(
      producerId = c.getString("producer-id"),
      objectKeyTemplate =
        if c.hasPath("object-key-template") then c.getString("object-key-template") else DefaultObjectKeyTemplate,
      watcher = watcher,
      datasetMapping = mappings,
      topics = topics,
      s3 = s3,
      status = status
    )

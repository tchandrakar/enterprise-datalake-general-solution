package com.hilabs.lakehouse.bronze

import com.hilabs.lakehouse.common.{Checkpoints, Config, DatasetId, IngestEvent, Metrics, S3Io, Spark}
import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.{DataFrame, SparkSession, functions => F}
import org.apache.spark.sql.streaming.{DataStreamWriter, StreamingQuery, Trigger}
import org.apache.spark.sql.types.{LongType, StringType, StructField, StructType, TimestampType}

import scala.util.{Failure, Success, Try}

/**
 * `bronze-ingestor` driver.
 *
 * Flow (Spark Structured Streaming):
 *
 *     ingest.events.*   ===>  parse envelope  ===>  foreachBatch:
 *         (Kafka)              (IngestEvent)         per-event:
 *                                                      S3 download +
 *                                                      unzip if zip +
 *                                                      BronzeWriter.write()
 *
 * The streaming query commits offsets via a single S3 checkpoint dir under
 * `s3a://warehouse/_checkpoints/bronze-ingestor/kafka`, so on restart the
 * ingestor resumes from the last committed pointer message.
 *
 * Per-event work runs inside `foreachBatch` on the driver - acceptable because
 * each event is just a "fetch a file, write to Iceberg" job, and we keep
 * `maxOffsetsPerTrigger` low.
 */
object BronzeIngestorApp extends StrictLogging {

  /**
   * Standard Spark entry-point. `args` is currently unused - configuration is
   * driven from HOCON + env vars (see `BronzeConfig`).
   */
  def main(args: Array[String]): Unit = {
    logger.info(s"Starting bronze-ingestor build=${describeBuild()} args=${args.mkString(",")}")
    val (appCfg, bronzeCfg) = BronzeConfig.load()

    val spark: SparkSession = Spark.buildSparkSession("bronze-ingestor", appCfg)
    sys.addShutdownHook {
      logger.info("Shutdown hook: stopping SparkSession")
      Try(spark.streams.active.foreach(q => Try(q.stop())))
      Try(spark.close())
    }

    // Wire metrics + bootstrap tables.
    Metrics.attach(spark)
    if (bronzeCfg.enableIcebergBootstrap) BronzeTables.bootstrapAll(spark, appCfg)

    val query: StreamingQuery = buildStreamingQuery(spark, appCfg, bronzeCfg)

    logger.info(s"Streaming query started: name=${query.name} id=${query.id}")
    query.awaitTermination()
  }

  /**
   * Compile-time build descriptor (sbt-buildinfo populates `BronzeBuildInfo`).
   * Falls back to "unknown" if the generated object isn't on the classpath
   * (only relevant in IDE-incremental runs).
   */
  private def describeBuild(): String = {
    Try {
      val cls    = Class.forName("com.hilabs.lakehouse.bronze.BronzeBuildInfo$")
      val module = cls.getField("MODULE$").get(null)
      cls.getMethod("toString").invoke(module).toString
    }.getOrElse("BronzeBuildInfo(unknown)")
  }

  // ---------------------------------------------------------------------------
  // Streaming query
  // ---------------------------------------------------------------------------

  /** Build (but don't await) the streaming query. Exposed for testing. */
  def buildStreamingQuery(
    spark:     SparkSession,
    appCfg:    Config.AppConfig,
    bronzeCfg: BronzeConfig
  ): StreamingQuery = {
    val kafkaDf = readKafkaSource(spark, appCfg, bronzeCfg)
    val parsed  = parseEnvelopes(kafkaDf)

    val writer: DataStreamWriter[org.apache.spark.sql.Row] = parsed.writeStream
      .queryName("bronze_pointer_ingest")
      .option("checkpointLocation",
        Checkpoints.locationFor("bronze-ingestor", "kafka", appCfg))
      .trigger(Trigger.ProcessingTime(bronzeCfg.triggerProcessingTime))
      .foreachBatch { (batchDf: DataFrame, batchId: Long) =>
        processBatch(spark, appCfg, batchId, batchDf)
      }

    writer.start()
  }

  /** Build the Kafka DataFrame for the pointer-message stream. */
  def readKafkaSource(
    spark:     SparkSession,
    appCfg:    Config.AppConfig,
    bronzeCfg: BronzeConfig
  ): DataFrame = {
    val options = Map(
      "kafka.bootstrap.servers"         -> appCfg.kafka.bootstrapServers,
      "subscribePattern"                -> bronzeCfg.kafkaTopicPattern,
      "kafka.group.id"                  -> bronzeCfg.kafkaGroupId,
      "startingOffsets"                 -> bronzeCfg.startingOffsets,
      "failOnDataLoss"                  -> bronzeCfg.failOnDataLoss.toString,
      "maxOffsetsPerTrigger"            -> bronzeCfg.maxOffsetsPerTrigger.toString,
      "kafka.security.protocol"         -> appCfg.kafka.securityProtocol,
      "kafka.client.dns.lookup"         -> "use_all_dns_ips"
    )
    logger.info(s"Subscribing to Kafka pattern=${bronzeCfg.kafkaTopicPattern}")
    spark.readStream.format("kafka").options(options).load()
  }

  /**
   * Parse the binary `value` payload of the Kafka stream into a typed
   * envelope-bearing DataFrame.
   *
   * Output schema:
   *   value_json string, topic string, partition int, offset long, ts ts
   *   envelope: struct<all-pointer-fields>
   */
  def parseEnvelopes(kafkaDf: DataFrame): DataFrame = {
    val withJson = kafkaDf.selectExpr(
      "CAST(value AS STRING) AS value_json",
      "topic              AS topic",
      "partition          AS partition",
      "offset             AS offset",
      "timestamp          AS kafka_ts"
    )
    val envelopeSchema = pointerEnvelopeSparkSchema
    withJson.withColumn(
      "envelope",
      F.from_json(F.col("value_json"), envelopeSchema, Map("mode" -> "PERMISSIVE"))
    )
  }

  /**
   * Spark StructType mirror of `IngestEvent` - the JSON parser uses this. It's
   * a lightweight projection (the typed parse happens in `IngestEvent.parse`
   * later); we only need the dataset_id, s3_path, format, ingest_mode, offset,
   * event_ts here to group + dispatch.
   */
  def pointerEnvelopeSparkSchema: StructType = StructType(Array(
    StructField("schema_version",      StringType,    nullable = true),
    StructField("event_id",            StringType,    nullable = true),
    StructField("producer_id",         StringType,    nullable = true),
    StructField("dataset_id",          StringType,    nullable = true),
    StructField("dataset_version",     StringType,    nullable = true),
    StructField("s3_path",             StringType,    nullable = true),
    StructField("format",              StringType,    nullable = true),
    StructField("primary_file_in_zip", StringType,    nullable = true),
    StructField("schema_hint_uri",     StringType,    nullable = true),
    StructField("row_count_hint",      LongType,      nullable = true),
    StructField("checksum_md5",        StringType,    nullable = true),
    StructField("event_ts",            StringType,    nullable = true),
    StructField("ingest_mode",         StringType,    nullable = true)
  ))

  // ---------------------------------------------------------------------------
  // Batch processing
  // ---------------------------------------------------------------------------

  /**
   * Driver-side processing of a single micro-batch. The batch DataFrame is
   * collected (it's only pointer messages - small) and each event is handled
   * sequentially. We deliberately serialise per dataset_id to keep file
   * locality and avoid mass-concurrent S3 reads.
   */
  def processBatch(
    spark:    SparkSession,
    appCfg:   Config.AppConfig,
    batchId:  Long,
    batchDf:  DataFrame
  ): Unit = {
    val rows = batchDf.collect()
    logger.info(s"Processing batch=$batchId pointerCount=${rows.length}")
    rows.zipWithIndex.foreach { case (row, idx) =>
      val valueJson = Option(row.getAs[String]("value_json")).getOrElse("")
      val offset    = row.getAs[Long]("offset")
      val topic     = row.getAs[String]("topic")

      IngestEvent.parse(valueJson) match {
        case Left(err) =>
          logger.warn(s"batch=$batchId idx=$idx topic=$topic offset=$offset: " +
            s"failed to parse envelope: ${err.getMessage}; value=${valueJson.take(256)}")
        case Right(event) if !IngestEvent.isSupported(event) =>
          logger.warn(s"batch=$batchId idx=$idx topic=$topic offset=$offset: " +
            s"unsupported schema_version=${event.schemaVersion}; dropping")
        case Right(event) =>
          handleEvent(spark, appCfg, batchId, topic, offset, event)
      }
    }
    logger.info(s"Batch $batchId processed")
  }

  /** Handle a single decoded pointer event: download, unzip if needed, write. */
  private[bronze] def handleEvent(
    spark:   SparkSession,
    appCfg:  Config.AppConfig,
    batchId: Long,
    topic:   String,
    offset:  Long,
    event:   IngestEvent
  ): Unit = {
    val datasetEither = DatasetId.parse(event.datasetId)
    datasetEither match {
      case Left(err) =>
        logger.warn(s"batch=$batchId topic=$topic offset=$offset: unknown dataset_id ${event.datasetId}: $err")
      case Right(dataset) =>
        val download = Try(S3Io.downloadToLocal(event.s3Path, appCfg))
        download match {
          case Failure(ex) =>
            logger.error(s"batch=$batchId offset=$offset dataset=${dataset.wireId}: " +
              s"failed to download ${event.s3Path}: ${ex.getMessage}", ex)
          case Success(zipOrCsv) =>
            try {
              val csvLocal = if (isZipPointer(event)) {
                logger.info(s"Unzipping ${event.s3Path} -> primary=${event.primaryFileInZip.getOrElse("<first>")}")
                S3Io.unzipPrimary(zipOrCsv, event.primaryFileInZip)
              } else zipOrCsv

              event.checksumMd5 match {
                case s if s != null && s.nonEmpty && !isZipPointer(event) =>
                  S3Io.verifyChecksum(csvLocal, s) match {
                    case Right(_)  => logger.debug(s"checksum OK for $csvLocal")
                    case Left(msg) => logger.warn(s"batch=$batchId offset=$offset $msg (continuing)")
                  }
                case _ => ()
              }

              BronzeWriter.write(spark, appCfg, dataset, csvLocal, event, offset) match {
                case Right(rows) =>
                  logger.info(s"batch=$batchId offset=$offset dataset=${dataset.wireId} wrote rows=$rows " +
                    s"version=${event.datasetVersion}")
                case Left(ex)    =>
                  logger.error(s"batch=$batchId offset=$offset dataset=${dataset.wireId}: " +
                    s"bronze write failed: ${ex.getMessage}")
              }
            } finally {
              Try(S3Io.deleteRecursively(zipOrCsv.getParent))
                .failed.foreach(ex => logger.warn(s"cleanup failed: ${ex.getMessage}"))
            }
        }
    }
  }

  /** True if the pointer envelope describes a zip-of-CSV bundle. */
  private[bronze] def isZipPointer(event: IngestEvent): Boolean =
    Option(event.format).map(_.trim.toLowerCase) match {
      case Some(f) => f == "zip" || f == "csv_in_zip"
      case None    => event.primaryFileInZip.isDefined
    }
}

/**
 * Thin shim that satisfies a `Main.scala`-style entry path. The actual logic
 * lives in `BronzeIngestorApp`; this object exists so a user typing
 * `bronze.Main` (the more familiar Scala convention) gets the same thing.
 *
 * The parent `build.sbt` configures `assembly / mainClass` to point at
 * `BronzeIngestorApp` - either name works at runtime.
 */
object Main {
  def main(args: Array[String]): Unit = BronzeIngestorApp.main(args)
}

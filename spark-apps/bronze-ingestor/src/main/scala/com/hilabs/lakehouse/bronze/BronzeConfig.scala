package com.hilabs.lakehouse.bronze

import com.hilabs.lakehouse.common.Config
import com.typesafe.scalalogging.StrictLogging
import pureconfig._
import pureconfig.generic.auto._

/**
 * bronze-ingestor specific configuration block.
 *
 * The Kafka pointer-message subscription, schema-hint URI resolver root, and
 * a small handful of streaming knobs that don't belong on the shared
 * `Config.AppConfig`. Loaded from the `bronze {}` section in application.conf.
 */
final case class BronzeConfig(
  kafkaTopicPattern:      String,
  kafkaGroupId:           String,
  triggerProcessingTime:  String,
  maxOffsetsPerTrigger:   Long,
  schemaHintBaseUri:      String,
  startingOffsets:        String  = "latest",
  failOnDataLoss:         Boolean = false,
  enableIcebergBootstrap: Boolean = true
)

object BronzeConfig extends StrictLogging {

  /**
   * Load the bronze block from the classpath HOCON, alongside the shared
   * `Config.AppConfig` used by every app. Returns the pair so callers can
   * stitch them together without re-parsing.
   */
  def load(): (Config.AppConfig, BronzeConfig) = {
    val app    = Config.load()
    val bronze = ConfigSource.default.at("bronze").loadOrThrow[BronzeConfig]
    logger.info(
      s"BronzeConfig: topicPattern=${bronze.kafkaTopicPattern} groupId=${bronze.kafkaGroupId} " +
        s"trigger=${bronze.triggerProcessingTime} maxOffsets=${bronze.maxOffsetsPerTrigger} " +
        s"schemaHintBase=${bronze.schemaHintBaseUri}"
    )
    (app, bronze)
  }
}

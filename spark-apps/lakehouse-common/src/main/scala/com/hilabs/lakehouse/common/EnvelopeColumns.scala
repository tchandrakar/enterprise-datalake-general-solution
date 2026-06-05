package com.hilabs.lakehouse.common

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.DataTypes
import org.apache.spark.sql.{Column, types => st}

/**
 * Column helpers for the lakehouse envelope.
 *
 * Bronze envelope (added by bronze-ingestor on first write):
 *   _ingest_ts        : timestamp the row landed in bronze
 *   _src_path         : s3a:// path the row was read from
 *   _src_checksum     : md5 of the source file (from pointer envelope)
 *   _src_event_ts     : producer event ts (from pointer envelope)
 *   _src_dataset_ver  : producer dataset version (from pointer envelope)
 *   _kafka_offset     : Kafka offset of the pointer message
 *   _ingest_mode      : full_snapshot | delta | append (from pointer envelope)
 *
 * Silver envelope (added by silver-transformer when projecting bronze -> FHIR):
 *   _silver_ingest_ts   : timestamp the row landed in silver
 *   _src_bronze_table   : FQN of the source bronze table
 *   _hash_natural_key   : sha2-256 of the business key tuple (MERGE join key)
 *   _is_deleted         : tombstone flag for soft-deletes
 */
object EnvelopeColumns {

  // ---------------------------------------------------------------------------
  // Column name constants - referenced from MERGE statements and downstream
  // projections so they MUST stay in sync.
  // ---------------------------------------------------------------------------
  object Bronze {
    val IngestTs       = "_ingest_ts"
    val SrcPath        = "_src_path"
    val SrcChecksum    = "_src_checksum"
    val SrcEventTs     = "_src_event_ts"
    val SrcDatasetVer  = "_src_dataset_ver"
    val KafkaOffset    = "_kafka_offset"
    val IngestMode     = "_ingest_mode"

    val All: Seq[String] = Seq(
      IngestTs, SrcPath, SrcChecksum, SrcEventTs, SrcDatasetVer, KafkaOffset, IngestMode
    )
  }

  object Silver {
    val IngestTs        = "_silver_ingest_ts"
    val SrcBronzeTable  = "_src_bronze_table"
    val HashNaturalKey  = "_hash_natural_key"
    val IsDeleted       = "_is_deleted"

    val All: Seq[String] = Seq(IngestTs, SrcBronzeTable, HashNaturalKey, IsDeleted)
  }

  // ---------------------------------------------------------------------------
  // Bronze decorators
  // ---------------------------------------------------------------------------

  /**
   * Attach the full bronze envelope to a DataFrame. Values are passed as
   * literals because the same envelope applies to every row of a single
   * pointer message. Caller is expected to have already passed the values
   * through `IngestEvent`.
   */
  def addBronzeEnvelope(
    df:           DataFrame,
    srcPath:      String,
    srcChecksum:  String,
    srcEventTs:   java.time.Instant,
    datasetVer:   String,
    kafkaOffset:  Long,
    ingestMode:   String
  ): DataFrame = {
    df.withColumn(Bronze.IngestTs,      current_timestamp())
      .withColumn(Bronze.SrcPath,       lit(srcPath))
      .withColumn(Bronze.SrcChecksum,   lit(srcChecksum))
      .withColumn(Bronze.SrcEventTs,    lit(java.sql.Timestamp.from(srcEventTs)))
      .withColumn(Bronze.SrcDatasetVer, lit(datasetVer))
      .withColumn(Bronze.KafkaOffset,   lit(kafkaOffset))
      .withColumn(Bronze.IngestMode,    lit(ingestMode))
  }

  /**
   * Same envelope but driven off existing columns in the DataFrame - useful
   * for the streaming pipeline where each Kafka record has its own envelope.
   */
  def addBronzeEnvelopePerRow(df: DataFrame): DataFrame = {
    df.withColumn(Bronze.IngestTs, current_timestamp())
  }

  // ---------------------------------------------------------------------------
  // Silver decorators
  // ---------------------------------------------------------------------------

  /**
   * Add silver envelope columns. `naturalKeyCols` identify the business key
   * over which the silver MERGE will join.
   */
  def addSilverEnvelope(
    df:             DataFrame,
    srcBronzeTable: String,
    naturalKeyCols: Seq[String],
    isDeleted:      Column = lit(false)
  ): DataFrame = {
    require(naturalKeyCols.nonEmpty, "naturalKeyCols must be non-empty")
    val keyExpr = concat_ws("|", naturalKeyCols.map(c => coalesce(col(c).cast(st.StringType), lit(""))): _*)
    df.withColumn(Silver.IngestTs,       current_timestamp())
      .withColumn(Silver.SrcBronzeTable, lit(srcBronzeTable))
      .withColumn(Silver.HashNaturalKey, sha2(keyExpr, 256))
      .withColumn(Silver.IsDeleted,      isDeleted.cast(DataTypes.BooleanType))
  }

  /**
   * Return only the envelope columns of a DataFrame - useful for SELECT
   * projections that want to forward envelope only.
   */
  def projectEnvelope(df: DataFrame, layer: String): DataFrame = {
    val cols = layer.toLowerCase match {
      case "bronze" => Bronze.All
      case "silver" => Silver.All
      case other    => throw new IllegalArgumentException(s"Unknown layer: $other")
    }
    df.select(cols.map(col): _*)
  }
}

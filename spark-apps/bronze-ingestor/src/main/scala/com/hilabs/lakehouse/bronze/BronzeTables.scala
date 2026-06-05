package com.hilabs.lakehouse.bronze

import com.hilabs.lakehouse.bronze.schemas.SchemaRegistry
import com.hilabs.lakehouse.common.{Config, DatasetId, EnvelopeColumns, IcebergCatalog, IngestEvent}
import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.{StringType, StructField, StructType, TimestampType, LongType}

/**
 * DDL helper that ensures every bronze Iceberg table exists with the right
 * shape before the streaming writer first targets it.
 *
 * Partitioning policy:
 *   - Full-snapshot datasets (NPPES monthly, DAC weekly snapshot) - partitioned
 *     by `days(_ingest_ts)` so the most recent snapshot rewrites a single
 *     partition under dynamic-overwrite mode.
 *   - Delta datasets (NPPES weekly delta if/when ingested) - partitioned by
 *     `days(_src_event_ts)` to keep new arrivals colocated.
 *   - Open Payments yearly publications - partitioned by `program_year` plus
 *     `days(_ingest_ts)` so we can rewrite a single publication year safely.
 *
 * Iceberg table format version v2 (MoR-friendly).
 *
 * All writes are CoW from bronze's side - MoR happens in silver/gold.
 */
object BronzeTables extends StrictLogging {

  /** Strategy hints driving the DDL we emit. */
  sealed trait Strategy
  object Strategy {
    /** Partitioned by `days(_ingest_ts)` - used by full snapshots. */
    case object DaysOfIngestTs   extends Strategy
    /** Partitioned by `days(_src_event_ts)` - used by deltas. */
    case object DaysOfSrcEventTs extends Strategy
    /** Open Payments style: program_year + days(_ingest_ts). */
    final case class YearAndDays(yearColumn: String) extends Strategy
    /** Unpartitioned bronze table - used by very small dimension drops. */
    case object Unpartitioned extends Strategy
  }

  /** Pick a partitioning strategy for a dataset family. */
  def strategyFor(dataset: DatasetId, mode: IngestEvent.Mode): Strategy = (dataset, mode) match {
    case (DatasetId.OpenPaymentsGeneral,   _) => Strategy.YearAndDays("program_year")
    case (DatasetId.OpenPaymentsResearch,  _) => Strategy.YearAndDays("program_year")
    case (DatasetId.OpenPaymentsOwnership, _) => Strategy.YearAndDays("program_year")
    case (_, IngestEvent.Mode.Delta)          => Strategy.DaysOfSrcEventTs
    case (_, IngestEvent.Mode.Append)         => Strategy.DaysOfSrcEventTs
    case (_, IngestEvent.Mode.FullSnapshot)   => Strategy.DaysOfIngestTs
  }

  /** Build the partition clause text for a strategy. */
  def partitionClause(strategy: Strategy): String = strategy match {
    case Strategy.DaysOfIngestTs        => s"PARTITIONED BY (days(${EnvelopeColumns.Bronze.IngestTs}))"
    case Strategy.DaysOfSrcEventTs      => s"PARTITIONED BY (days(${EnvelopeColumns.Bronze.SrcEventTs}))"
    case Strategy.YearAndDays(yearCol)  => s"PARTITIONED BY ($yearCol, days(${EnvelopeColumns.Bronze.IngestTs}))"
    case Strategy.Unpartitioned         => ""
  }

  /** Compose the full StructType emitted to the table (business cols + envelope). */
  def schemaWithEnvelope(business: StructType): StructType = {
    val envelopeFields = Array(
      StructField(EnvelopeColumns.Bronze.IngestTs,      TimestampType, nullable = false),
      StructField(EnvelopeColumns.Bronze.SrcPath,       StringType,    nullable = true),
      StructField(EnvelopeColumns.Bronze.SrcChecksum,   StringType,    nullable = true),
      StructField(EnvelopeColumns.Bronze.SrcEventTs,    TimestampType, nullable = true),
      StructField(EnvelopeColumns.Bronze.SrcDatasetVer, StringType,    nullable = true),
      StructField(EnvelopeColumns.Bronze.KafkaOffset,   LongType,      nullable = true),
      StructField(EnvelopeColumns.Bronze.IngestMode,    StringType,    nullable = true)
    )
    StructType(business.fields ++ envelopeFields)
  }

  /** Render a single column to Spark SQL DDL (no NOT NULL - bronze tolerates nulls). */
  private def columnDdl(f: StructField): String = {
    val typeStr = f.dataType.catalogString
    s"  `${f.name}` $typeStr"
  }

  /**
   * Emit `CREATE TABLE IF NOT EXISTS` DDL for the requested dataset using the
   * registered schema and chosen strategy.
   */
  def createTableSql(
    catalog:    String,
    namespace:  String,
    dataset:    DatasetId,
    strategy:   Strategy
  ): String = {
    val spec      = SchemaRegistry.specFor(dataset).getOrElse(
      throw new IllegalStateException(s"No registered schema for dataset $dataset"))
    val fqn       = IcebergCatalog.qualifyTable(catalog, namespace, spec.tableName)
    val full      = schemaWithEnvelope(spec.schema)
    val colDdls   = full.fields.map(columnDdl).mkString(",\n")
    val partition = partitionClause(strategy)

    s"""CREATE TABLE IF NOT EXISTS $fqn (
       |$colDdls
       |)
       |USING iceberg
       |$partition
       |TBLPROPERTIES (
       |  'format-version' = '2',
       |  'write.delete.mode'      = 'copy-on-write',
       |  'write.update.mode'      = 'copy-on-write',
       |  'write.merge.mode'       = 'copy-on-write',
       |  'write.distribution-mode' = 'hash',
       |  'write.metadata.delete-after-commit.enabled' = 'true',
       |  'write.metadata.previous-versions-max'       = '20'
       |)
       |""".stripMargin
  }

  /**
   * Idempotently ensure the bronze namespace + a single table exists.
   *
   * Returns the fully-qualified table name so callers can compose follow-up
   * writes without re-deriving it.
   */
  def ensureTable(
    spark:    SparkSession,
    cfg:      Config.AppConfig,
    dataset:  DatasetId,
    mode:     IngestEvent.Mode
  ): String = {
    IcebergCatalog.ensureNamespace(spark, cfg, IcebergCatalog.Namespace.Bronze)
    val strat = strategyFor(dataset, mode)
    val sql   = createTableSql(cfg.catalog.name, IcebergCatalog.Namespace.Bronze, dataset, strat)
    logger.info(s"Ensuring bronze table for dataset=${dataset.wireId} strategy=$strat")
    logger.debug(sql)
    spark.sql(sql)

    SchemaRegistry.specFor(dataset).map { spec =>
      IcebergCatalog.qualifyTable(cfg, IcebergCatalog.Namespace.Bronze, spec.tableName)
    }.getOrElse(throw new IllegalStateException(s"No schema for dataset $dataset"))
  }

  /**
   * Bootstrap every known dataset on app start - saves the first event from
   * triggering a "table-not-found" exception when Iceberg's catalog cache is
   * cold.
   */
  def bootstrapAll(spark: SparkSession, cfg: Config.AppConfig): Unit = {
    logger.info("Bootstrapping bronze tables for all known datasets")
    DatasetId.All.foreach { ds =>
      try {
        // Use full-snapshot strategy at bootstrap; the writer reissues the
        // proper strategy on first event if it differs (Iceberg DDL is
        // idempotent on subsequent IF NOT EXISTS calls).
        ensureTable(spark, cfg, ds, IngestEvent.Mode.FullSnapshot)
      } catch {
        case ex: Throwable =>
          logger.warn(s"bootstrap of bronze.${ds.bronzeTable} failed: ${ex.getMessage}")
      }
    }
  }
}

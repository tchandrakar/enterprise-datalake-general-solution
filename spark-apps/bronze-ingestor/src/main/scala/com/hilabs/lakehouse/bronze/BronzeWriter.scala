package com.hilabs.lakehouse.bronze

import com.hilabs.lakehouse.bronze.schemas.{SchemaLoader, SchemaRegistry}
import com.hilabs.lakehouse.common.{Config, CsvReader, DatasetId, EnvelopeColumns, IngestEvent}
import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.{DataFrame, DataFrameWriter, Row, SaveMode, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{StructType, TimestampType}

import java.nio.file.{Files, Path}
import scala.util.{Failure, Success, Try}

/**
 * Per-dataset bronze writer.
 *
 * Lifecycle (driven by Main / `BronzeIngestorApp` foreachBatch):
 *   1. The streaming app downloads the source file from S3 (and unzips if
 *      necessary) - we receive the local Path here.
 *   2. `routineFor(datasetId)` returns a `BronzeRoutine` that knows the right
 *      StructType, CSV options, and write mode.
 *   3. `BronzeRoutine.run(...)` reads the CSV, decorates with the bronze
 *      envelope columns, ensures the target Iceberg table exists, and writes.
 *
 * Write modes:
 *   - `IngestEvent.Mode.FullSnapshot` -> Iceberg dynamic partition overwrite.
 *     Bronze tables for monthly snapshots are partitioned by `days(_ingest_ts)`,
 *     so a single write only rewrites the partition for "today". (Snapshot
 *     drops always run on a single day - if you re-run, the previous partition
 *     for that day is overwritten cleanly.)
 *   - `IngestEvent.Mode.Append`  -> plain append (yearly publications).
 *   - `IngestEvent.Mode.Delta`   -> plain append (weekly NPPES delta).
 *
 * Silver does the MERGE INTO; bronze deliberately stays append-only on
 * row content, with snapshot semantics handled at the partition level.
 */
object BronzeWriter extends StrictLogging {

  /** Behaviour bundle returned by `routineFor`. */
  trait BronzeRoutine {
    def dataset:     DatasetId
    def schema:      StructType
    /**
     * Read the CSV at `localPath`, decorate, and write to bronze.
     * Returns the number of rows written.
     */
    def run(
      spark:     SparkSession,
      cfg:       Config.AppConfig,
      localPath: Path,
      event:     IngestEvent,
      offset:    Long
    ): Long

    /** Per-dataset overrides for the shared `CsvReader.DefaultOptions`. */
    def csvOptions: Map[String, String] = Map.empty
  }

  // ===========================================================================
  // Routine factory
  // ===========================================================================

  /**
   * Look up a routine for the dataset. Returns `Right(routine)` for the
   * canonical dataset set, `Left(message)` when the wireId is unmapped. The
   * caller logs and drops the event in the latter case.
   */
  def routineFor(dataset: DatasetId): Either[String, BronzeRoutine] = dataset match {
    case DatasetId.NppesNpiMonthly         => Right(new NppesNpiMonthlyRoutine)
    case DatasetId.NppesOthername          => Right(new NppesOthernameRoutine)
    case DatasetId.NppesPracticeLocation   => Right(new NppesPracticeLocationRoutine)
    case DatasetId.NppesEndpoint           => Right(new NppesEndpointRoutine)
    case DatasetId.DacNationalDownloadable => Right(new DacNationalRoutine)
    case DatasetId.OpenPaymentsGeneral     => Right(new OpenPaymentsGeneralRoutine)
    case DatasetId.OpenPaymentsResearch    => Right(new OpenPaymentsResearchRoutine)
    case DatasetId.OpenPaymentsOwnership   => Right(new OpenPaymentsOwnershipRoutine)
  }

  /**
   * Entry-point used by `BronzeIngestorApp.foreachBatch`. Resolves the routine
   * and delegates. Errors are caught and logged - bronze deliberately favours
   * forward progress over failing the entire batch.
   */
  def write(
    spark:     SparkSession,
    cfg:       Config.AppConfig,
    dataset:   DatasetId,
    localPath: Path,
    event:     IngestEvent,
    offset:    Long
  ): Either[Throwable, Long] = {
    routineFor(dataset) match {
      case Left(msg) =>
        logger.warn(s"No bronze routine for dataset=${dataset.wireId}: $msg")
        Left(new IllegalStateException(msg))
      case Right(routine) =>
        Try(routine.run(spark, cfg, localPath, event, offset)) match {
          case Success(n)  =>
            logger.info(s"Bronze write OK dataset=${dataset.wireId} rows=$n " +
              s"version=${event.datasetVersion} mode=${event.ingestMode.value}")
            Right(n)
          case Failure(ex) =>
            logger.error(s"Bronze write FAILED dataset=${dataset.wireId} " +
              s"version=${event.datasetVersion} path=$localPath: ${ex.getMessage}", ex)
            Left(ex)
        }
    }
  }

  // ===========================================================================
  // Shared helpers
  // ===========================================================================

  private[bronze] def csvOptionsFor(routine: BronzeRoutine): Map[String, String] =
    CsvReader.DefaultOptions ++ routine.csvOptions

  /**
   * Read a CSV from a local path using the routine's StructType and options.
   * Forces multiLine=true to handle the NPPES quirks (embedded newlines in
   * quoted text fields).
   */
  private[bronze] def readCsv(
    spark:     SparkSession,
    localPath: Path,
    schema:    StructType,
    overrides: Map[String, String]
  ): DataFrame = {
    val merged = (csvBase ++ overrides).updated("multiLine", overrides.getOrElse("multiLine", "true"))
    logger.info(s"Reading CSV $localPath rows=? expectedCols=${schema.length}")
    spark.read.format("csv").options(merged).schema(schema).load(localPath.toUri.toString)
  }

  /** Defaults for the bronze reader (broader than CsvReader.DefaultOptions). */
  private val csvBase: Map[String, String] = Map(
    "header"                    -> "true",
    "quote"                     -> "\"",
    "escape"                    -> "\"",
    "multiLine"                 -> "true",
    "ignoreLeadingWhiteSpace"   -> "true",
    "ignoreTrailingWhiteSpace"  -> "true",
    "mode"                      -> "PERMISSIVE",
    "columnNameOfCorruptRecord" -> "_corrupt_record",
    "nullValue"                 -> "",
    "emptyValue"                -> "",
    "encoding"                  -> "UTF-8"
  )

  /** Decorate a business DataFrame with the full bronze envelope. */
  private[bronze] def addEnvelope(
    df:     DataFrame,
    event:  IngestEvent,
    offset: Long
  ): DataFrame =
    EnvelopeColumns.addBronzeEnvelope(
      df             = df,
      srcPath        = event.s3Path,
      srcChecksum    = event.checksumMd5,
      srcEventTs     = event.eventTs,
      datasetVer     = event.datasetVersion,
      kafkaOffset    = offset,
      ingestMode     = event.ingestMode.value
    )

  /** Choose the Spark write mode from the ingest mode. */
  private[bronze] def writeMode(event: IngestEvent): SaveMode = event.ingestMode match {
    case IngestEvent.Mode.FullSnapshot => SaveMode.Overwrite
    case IngestEvent.Mode.Append       => SaveMode.Append
    case IngestEvent.Mode.Delta        => SaveMode.Append
  }

  /**
   * Apply the chosen write mode to an Iceberg DataFrameWriter. Includes the
   * dynamic-overwrite hint when running a full snapshot.
   */
  private[bronze] def applyWrite(
    df:     DataFrame,
    fqn:    String,
    event:  IngestEvent,
    spark:  SparkSession
  ): Unit = {
    val mode = writeMode(event)
    if (mode == SaveMode.Overwrite) {
      // Iceberg honours partition-level overwrite when this is set; otherwise
      // it would clobber the whole table.
      spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    }
    logger.info(s"Writing to $fqn mode=$mode rows=approx_${df.rdd.getNumPartitions}_partitions")
    val w: DataFrameWriter[Row] = df.write.format("iceberg").mode(mode)
    w.save(fqn)
  }

  /** Read CSV + decorate + ensure-table + write - generic body shared by routines. */
  private[bronze] def runStandard(
    spark:     SparkSession,
    cfg:       Config.AppConfig,
    localPath: Path,
    event:     IngestEvent,
    offset:    Long,
    dataset:   DatasetId,
    schema:    StructType,
    overrides: Map[String, String] = Map.empty
  ): Long = {
    require(Files.exists(localPath), s"Local file does not exist: $localPath")

    val fqn       = BronzeTables.ensureTable(spark, cfg, dataset, event.ingestMode)
    val rawDf     = readCsv(spark, localPath, schema, overrides)
    val withEnv   = addEnvelope(rawDf, event, offset).withColumn(
      EnvelopeColumns.Bronze.SrcEventTs,
      col(EnvelopeColumns.Bronze.SrcEventTs).cast(TimestampType)
    )

    // Reorder/coerce to match the table schema generated by BronzeTables.
    val targetSchema = BronzeTables.schemaWithEnvelope(schema)
    val aligned      = alignToTarget(withEnv, targetSchema)
    val rowCount     = aligned.persist().count()
    try {
      applyWrite(aligned, fqn, event, spark)
    } finally {
      aligned.unpersist()
    }
    rowCount
  }

  /**
   * Project the writer DF onto the target schema's column order. Missing
   * columns get a literal null; extras are dropped.
   */
  private[bronze] def alignToTarget(df: DataFrame, target: StructType): DataFrame = {
    val have      = df.columns.toSet
    val projected = target.fields.map { f =>
      if (have.contains(f.name)) col(f.name).cast(f.dataType).as(f.name)
      else lit(null).cast(f.dataType).as(f.name)
    }
    df.select(projected.toIndexedSeq: _*)
  }

  // ===========================================================================
  // Routine implementations
  // ===========================================================================

  /**
   * Reusable base for "one CSV + standard envelope" routines. Override
   * `dataset` and (rarely) `csvOptions` per dataset family.
   */
  abstract class StandardRoutine(val dataset: DatasetId) extends BronzeRoutine {
    override lazy val schema: StructType =
      SchemaRegistry.specFor(dataset).map(_.schema).getOrElse(
        throw new IllegalStateException(s"No schema for $dataset"))

    override def run(
      spark:     SparkSession,
      cfg:       Config.AppConfig,
      localPath: Path,
      event:     IngestEvent,
      offset:    Long
    ): Long = runStandard(spark, cfg, localPath, event, offset, dataset, schema, csvOptions)
  }

  // ---- NPPES family ---------------------------------------------------------
  final class NppesNpiMonthlyRoutine        extends StandardRoutine(DatasetId.NppesNpiMonthly)
  final class NppesOthernameRoutine         extends StandardRoutine(DatasetId.NppesOthername)
  final class NppesPracticeLocationRoutine  extends StandardRoutine(DatasetId.NppesPracticeLocation)
  final class NppesEndpointRoutine          extends StandardRoutine(DatasetId.NppesEndpoint)

  // ---- DAC ------------------------------------------------------------------
  final class DacNationalRoutine extends StandardRoutine(DatasetId.DacNationalDownloadable) {
    // DAC publishes weekly full snapshots - same shape, no special options.
  }

  // ---- Open Payments --------------------------------------------------------

  /**
   * Open Payments general / research / ownership share the yearly publication
   * pattern. The bronze table is partitioned by `program_year`, so we add an
   * extra coercion to make sure the column is integer (its CSV value is the
   * 4-digit year already, so a plain `cast(IntegerType)` works).
   */
  abstract class OpenPaymentsYearlyRoutine(ds: DatasetId) extends StandardRoutine(ds) {
    override def run(
      spark:     SparkSession,
      cfg:       Config.AppConfig,
      localPath: Path,
      event:     IngestEvent,
      offset:    Long
    ): Long = {
      require(Files.exists(localPath), s"Local file does not exist: $localPath")
      val fqn         = BronzeTables.ensureTable(spark, cfg, dataset, event.ingestMode)
      val rawDf       = readCsv(spark, localPath, schema, csvOptions)
      val withEnv     = addEnvelope(rawDf, event, offset)
      val withYearInt = if (rawDf.columns.contains("program_year"))
        withEnv.withColumn("program_year", col("program_year").cast("int"))
      else withEnv

      val targetSchema = BronzeTables.schemaWithEnvelope(schema)
      val aligned      = alignToTarget(withYearInt, targetSchema)
      val rowCount     = aligned.persist().count()
      try {
        applyWrite(aligned, fqn, event, spark)
      } finally {
        aligned.unpersist()
      }
      rowCount
    }
  }

  final class OpenPaymentsGeneralRoutine   extends OpenPaymentsYearlyRoutine(DatasetId.OpenPaymentsGeneral)
  final class OpenPaymentsResearchRoutine  extends OpenPaymentsYearlyRoutine(DatasetId.OpenPaymentsResearch)
  final class OpenPaymentsOwnershipRoutine extends OpenPaymentsYearlyRoutine(DatasetId.OpenPaymentsOwnership)

  /**
   * Diagnostics: enumerate every routine the writer can serve. Used by
   * `BronzeIngestorApp` at startup to log capability and (optionally) by
   * control-plane-api over a /capabilities endpoint.
   */
  def registeredRoutines: Seq[DatasetId] = DatasetId.All.collect {
    case d if routineFor(d).isRight => d
  }
}

/**
 * Expose the `SchemaLoader` import path under the BronzeWriter namespace so
 * downstream call sites don't have to know the sub-package.
 */
object BronzeWriterSchema {
  val Loader = SchemaLoader
}

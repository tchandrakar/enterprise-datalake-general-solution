package com.hilabs.producer.service

import com.hilabs.producer.config.{DatasetMapping, ProducerConfig}
import com.hilabs.producer.model.{IngestMode, PointerMessage}
import org.slf4j.LoggerFactory

import java.time.format.DateTimeFormatter
import java.time.{OffsetDateTime, ZoneOffset}
import java.util.{Locale, NoSuchElementException, UUID}
import java.util.regex.Pattern
import javax.inject.{Inject, Singleton}

/**
 * Resolves a landed filename to a [[PointerMessageBuilder.MappingMatch]] (dataset_id +
 * default format + default ingest_mode) and builds a fully-populated [[PointerMessage]].
 *
 * The mapping table is the `producer.dataset-mapping` list in application.conf. First match
 * wins, evaluated in order; regex is case-insensitive against the bare filename.
 *
 * `dataset_version` is inferred per dataset family:
 *  - NPPES files carry a yyyymmdd-yyyymmdd range; we use the second date trimmed to `yyyy-MM`.
 *  - Open Payments names embed `PGYR<year>_P<mmddyyyy>_<mmddyyyy>`; we keep `PGYR<year>_P<mmddyyyy>`.
 *  - Otherwise fall back to today's `yyyy-MM`.
 */
trait PointerMessageBuilder:
  def matchFile(fileName: String): Option[PointerMessageBuilder.MappingMatch]
  def matchOrThrow(fileName: String): PointerMessageBuilder.MappingMatch
  def build(
      fileName: String,
      mapping: PointerMessageBuilder.MappingMatch,
      s3Path: String,
      md5Hex: String,
      rowCountHint: Option[Long],
      schemaHintUri: Option[String],
      overrideIngestMode: Option[IngestMode]
  ): PointerMessage
  def inferVersion(fileName: String, datasetId: String): String
  def objectKey(fileName: String, datasetId: String): String

object PointerMessageBuilder:

  /** Resolved mapping for a filename: the dataset plus its default physical attributes. */
  final case class MappingMatch(
      datasetId: String,
      format: String,
      ingestMode: IngestMode,
      primaryFileInZip: Option[String]
  )

  private[service] final case class CompiledMapping(pattern: Pattern, mapping: DatasetMapping)

@Singleton
final class PointerMessageBuilderImpl @Inject() (config: ProducerConfig) extends PointerMessageBuilder:

  import PointerMessageBuilder.*

  private val log = LoggerFactory.getLogger(classOf[PointerMessageBuilderImpl])

  private val YearMonth: DateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM")
  private val NppesRange: Pattern = Pattern.compile("(\\d{8})-(\\d{8})")
  private val OpVersion: Pattern = Pattern.compile("PGYR(\\d{4})_P(\\d{8})")

  // Compiled once at construction (Spring did this in @PostConstruct).
  private val compiled: Seq[CompiledMapping] =
    val out = config.datasetMapping.map { m =>
      CompiledMapping(Pattern.compile(m.pattern, Pattern.CASE_INSENSITIVE), m)
    }
    log.info("Compiled {} dataset filename mappings", out.size)
    out

  override def matchFile(fileName: String): Option[MappingMatch] =
    compiled.collectFirst {
      case cm if cm.pattern.matcher(fileName).matches() =>
        MappingMatch(
          cm.mapping.datasetId,
          cm.mapping.format,
          cm.mapping.ingestMode,
          cm.mapping.primaryFileInZip
        )
    }

  override def matchOrThrow(fileName: String): MappingMatch =
    matchFile(fileName).getOrElse(
      throw new NoSuchElementException(s"No dataset mapping matches filename: $fileName")
    )

  override def build(
      fileName: String,
      mapping: MappingMatch,
      s3Path: String,
      md5Hex: String,
      rowCountHint: Option[Long],
      schemaHintUri: Option[String],
      overrideIngestMode: Option[IngestMode]
  ): PointerMessage =
    PointerMessage(
      schemaVersion = PointerMessage.CurrentSchemaVersion,
      eventId = UUID.randomUUID().toString,
      producerId = config.producerId,
      datasetId = mapping.datasetId,
      datasetVersion = inferVersion(fileName, mapping.datasetId),
      s3Path = s3Path,
      format = mapping.format,
      primaryFileInZip = mapping.primaryFileInZip,
      schemaHintUri = schemaHintUri,
      rowCountHint = rowCountHint,
      checksumMd5 = md5Hex,
      eventTs = OffsetDateTime.now(ZoneOffset.UTC),
      ingestMode = overrideIngestMode.getOrElse(mapping.ingestMode)
    )

  override def inferVersion(fileName: String, datasetId: String): String =
    if datasetId.startsWith("nppes_") then
      val m = NppesRange.matcher(fileName)
      if m.find() then
        val end = m.group(2) // yyyymmdd
        return end.substring(0, 4) + "-" + end.substring(4, 6)
    if datasetId == "op_general_payments_yearly" then
      val m = OpVersion.matcher(fileName)
      if m.find() then return "PGYR" + m.group(1) + "_P" + m.group(2)
    // Fall-through: stamp with today's yyyy-MM so we still produce a valid version label.
    OffsetDateTime.now(ZoneOffset.UTC).format(YearMonth)

  /**
   * Canonical S3 object key for a landed file. Default template (config-driven via
   * `producer.object-key-template`) is `<dataset_id>/<yyyy>/<MM>/<filename>`; tokens
   * `{datasetId}` `{yyyy}` `{MM}` `{filename}` are substituted with zero-padded values.
   */
  override def objectKey(fileName: String, datasetId: String): String =
    val now = OffsetDateTime.now(ZoneOffset.UTC)
    config.objectKeyTemplate
      .replace("{datasetId}", datasetId)
      .replace("{yyyy}", String.format(Locale.ROOT, "%04d", Integer.valueOf(now.getYear)))
      .replace("{MM}", String.format(Locale.ROOT, "%02d", Integer.valueOf(now.getMonthValue)))
      .replace("{filename}", fileName)

package com.hilabs.lakehouse.common

import java.time.Instant

import com.networknt.schema.{JsonSchema, JsonSchemaFactory, SpecVersion}
import com.typesafe.scalalogging.StrictLogging
import io.circe._
import io.circe.parser._
import io.circe.syntax._

import scala.jdk.CollectionConverters._
import scala.util.{Failure, Success, Try}

/**
 * Pointer-message envelope produced by `producer-svc` and consumed by
 * `bronze-ingestor` off Kafka topic `ingest.events.<dataset>`.
 *
 * Versioning: every change to this case class MUST bump `schemaVersion` /
 * `schema_version`. The bronze ingestor refuses unknown major versions.
 *
 * Wire format is snake_case JSON, e.g.
 *
 * {{{
 * {
 *   "schema_version":  "1.0",
 *   "event_id":        "0a8e...uuid",
 *   "producer_id":     "producer-svc-1",
 *   "dataset_id":      "nppes_npi_monthly",
 *   "dataset_version": "2024-11",
 *   "s3_path":         "s3a://landing/incoming/nppes/2024-11.zip",
 *   "format":          "zip",
 *   "primary_file_in_zip": "npidata_pfile_20241001-20241031.csv",
 *   "schema_hint_uri": null,
 *   "row_count_hint":  null,
 *   "checksum_md5":    "ab12...",
 *   "event_ts":        "2024-11-15T10:00:00Z",
 *   "ingest_mode":     "full_snapshot"
 * }
 * }}}
 */
final case class IngestEvent(
  schemaVersion:      String,
  eventId:            String,
  producerId:         String,
  datasetId:          String,
  datasetVersion:     String,
  s3Path:             String,
  format:             String,
  primaryFileInZip:   Option[String],
  schemaHintUri:      Option[String],
  rowCountHint:       Option[Long],
  checksumMd5:        String,
  eventTs:            Instant,
  ingestMode:         IngestEvent.Mode
)

object IngestEvent extends StrictLogging {

  /** Supported ingest modes. */
  sealed trait Mode { def value: String }
  object Mode {
    case object FullSnapshot extends Mode { val value = "full_snapshot" }
    case object Delta        extends Mode { val value = "delta" }
    case object Append       extends Mode { val value = "append" }

    val All: Seq[Mode] = Seq(FullSnapshot, Delta, Append)

    def parse(s: String): Either[String, Mode] =
      All.find(_.value.equalsIgnoreCase(s))
         .toRight(s"Unknown ingest mode '$s' (expected one of ${All.map(_.value).mkString(", ")})")

    implicit val encoder: Encoder[Mode] = Encoder.encodeString.contramap(_.value)
    implicit val decoder: Decoder[Mode] = Decoder.decodeString.emap(parse)
  }

  // ---------------------------------------------------------------------------
  // Circe codecs - snake_case JSON <-> camelCase Scala
  // ---------------------------------------------------------------------------
  private implicit val instantEncoder: Encoder[Instant] = Encoder.encodeString.contramap(_.toString)
  private implicit val instantDecoder: Decoder[Instant] =
    Decoder.decodeString.emapTry(s => Try(Instant.parse(s)))

  implicit val encoder: Encoder[IngestEvent] = Encoder.AsObject.instance { ev =>
    JsonObject(
      "schema_version"      -> Json.fromString(ev.schemaVersion),
      "event_id"            -> Json.fromString(ev.eventId),
      "producer_id"         -> Json.fromString(ev.producerId),
      "dataset_id"          -> Json.fromString(ev.datasetId),
      "dataset_version"     -> Json.fromString(ev.datasetVersion),
      "s3_path"             -> Json.fromString(ev.s3Path),
      "format"              -> Json.fromString(ev.format),
      "primary_file_in_zip" -> ev.primaryFileInZip.fold(Json.Null)(Json.fromString),
      "schema_hint_uri"     -> ev.schemaHintUri.fold(Json.Null)(Json.fromString),
      "row_count_hint"      -> ev.rowCountHint.fold(Json.Null)(Json.fromLong),
      "checksum_md5"        -> Json.fromString(ev.checksumMd5),
      "event_ts"            -> Json.fromString(ev.eventTs.toString),
      "ingest_mode"         -> ev.ingestMode.asJson
    )
  }

  implicit val decoder: Decoder[IngestEvent] = Decoder.instance { c =>
    for {
      schemaVersion  <- c.downField("schema_version").as[String]
      eventId        <- c.downField("event_id").as[String]
      producerId     <- c.downField("producer_id").as[String]
      datasetId      <- c.downField("dataset_id").as[String]
      datasetVersion <- c.downField("dataset_version").as[String]
      s3Path         <- c.downField("s3_path").as[String]
      format         <- c.downField("format").as[String]
      primaryFile    <- c.downField("primary_file_in_zip").as[Option[String]]
      schemaHintUri  <- c.downField("schema_hint_uri").as[Option[String]]
      rowCountHint   <- c.downField("row_count_hint").as[Option[Long]]
      checksumMd5    <- c.downField("checksum_md5").as[String]
      eventTs        <- c.downField("event_ts").as[Instant]
      ingestMode     <- c.downField("ingest_mode").as[Mode]
    } yield IngestEvent(schemaVersion, eventId, producerId, datasetId, datasetVersion,
      s3Path, format, primaryFile, schemaHintUri, rowCountHint, checksumMd5, eventTs, ingestMode)
  }

  // ---------------------------------------------------------------------------
  // Parsing API
  // ---------------------------------------------------------------------------

  /** Parse a JSON string into an `IngestEvent`. */
  def parse(json: String): Either[Error, IngestEvent] =
    decode[IngestEvent](json)

  /** Render an `IngestEvent` as a snake_case JSON string. */
  def toJson(ev: IngestEvent): String = ev.asJson.noSpaces

  /** Major version compatibility check - we accept the same major version. */
  def majorVersion(ev: IngestEvent): Int =
    ev.schemaVersion.split("\\.").headOption.flatMap(s => Try(s.toInt).toOption).getOrElse(-1)

  def isSupported(ev: IngestEvent, supportedMajor: Int = 1): Boolean =
    majorVersion(ev) == supportedMajor

  // ---------------------------------------------------------------------------
  // JSON Schema validator (optional - for runtime safety against malformed
  // pointer messages from external producers).
  // ---------------------------------------------------------------------------

  /**
   * Validate a JSON document against a loaded JSON Schema. Returns the list
   * of violation messages (empty = valid).
   */
  def validate(schema: JsonSchema, jsonText: String): Seq[String] = {
    Try {
      val mapper = new com.fasterxml.jackson.databind.ObjectMapper()
      val node   = mapper.readTree(jsonText)
      schema.validate(node).asScala.toSeq.map(_.getMessage)
    } match {
      case Success(msgs) => msgs
      case Failure(ex) =>
        logger.warn(s"JSON Schema validation threw ${ex.getClass.getSimpleName}: ${ex.getMessage}")
        Seq(s"validator-exception: ${ex.getMessage}")
    }
  }

  /** Compile a JSON Schema (draft 2020-12) from a text body. */
  def compileSchema(jsonSchemaText: String): JsonSchema = {
    val factory = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012)
    factory.getSchema(jsonSchemaText)
  }
}

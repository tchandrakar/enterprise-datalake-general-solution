package com.hilabs.producer.model

import play.api.libs.json.*

import java.time.OffsetDateTime
import java.time.format.DateTimeFormatter

/**
 * Wire-level pointer envelope. The JSON serialization is the contract between producer-svc
 * and every bronze Spark Structured Streaming job; it is JSON-Schema-validated against
 * `conf/schemas/pointer-message.schema.json` before publish.
 *
 * Field names are snake_case on the wire (matching the schema and the previous Jackson
 * `@JsonProperty` mapping). Optional fields are OMITTED when None (the Java `@JsonInclude(NON_NULL)`).
 */
final case class PointerMessage(
    schemaVersion: String,
    eventId: String,
    producerId: String,
    datasetId: String,
    datasetVersion: String,
    s3Path: String,
    format: String,
    primaryFileInZip: Option[String],
    schemaHintUri: Option[String],
    rowCountHint: Option[Long],
    checksumMd5: String,
    eventTs: OffsetDateTime,
    ingestMode: IngestMode
)

object PointerMessage:

  val CurrentSchemaVersion: String = "1.0"

  // ISO-8601 with offset (e.g. 2026-06-04T18:24:11Z) — matches Jackson's WRITE_DATES_AS_TIMESTAMPS=false.
  private val TsFormat: DateTimeFormatter = DateTimeFormatter.ISO_OFFSET_DATE_TIME

  /**
   * Snake_case writer that drops None-valued optional fields, exactly like the Java
   * `@JsonInclude(JsonInclude.Include.NON_NULL)` + `@JsonProperty` envelope.
   */
  given Writes[PointerMessage] = new Writes[PointerMessage]:
    def writes(m: PointerMessage): JsValue =
      val base = Seq(
        "schema_version"  -> (JsString(m.schemaVersion): JsValue),
        "event_id"        -> JsString(m.eventId),
        "producer_id"     -> JsString(m.producerId),
        "dataset_id"      -> JsString(m.datasetId),
        "dataset_version" -> JsString(m.datasetVersion),
        "s3_path"         -> JsString(m.s3Path),
        "format"          -> JsString(m.format)
      )
      val optionals = Seq(
        m.primaryFileInZip.map(v => "primary_file_in_zip" -> (JsString(v): JsValue)),
        m.schemaHintUri.map(v => "schema_hint_uri"        -> (JsString(v): JsValue)),
        m.rowCountHint.map(v => "row_count_hint"          -> (JsNumber(BigDecimal(v)): JsValue))
      ).flatten
      val tail = Seq(
        "checksum_md5" -> (JsString(m.checksumMd5): JsValue),
        "event_ts"     -> JsString(m.eventTs.format(TsFormat)),
        "ingest_mode"  -> Json.toJson(m.ingestMode)
      )
      JsObject(base ++ optionals ++ tail)

  /** Reader (not strictly needed for publish, but keeps the model symmetric / testable). */
  given Reads[PointerMessage] = new Reads[PointerMessage]:
    def reads(json: JsValue): JsResult[PointerMessage] =
      try
        JsSuccess(
          PointerMessage(
            schemaVersion = (json \ "schema_version").as[String],
            eventId = (json \ "event_id").as[String],
            producerId = (json \ "producer_id").as[String],
            datasetId = (json \ "dataset_id").as[String],
            datasetVersion = (json \ "dataset_version").as[String],
            s3Path = (json \ "s3_path").as[String],
            format = (json \ "format").as[String],
            primaryFileInZip = (json \ "primary_file_in_zip").asOpt[String],
            schemaHintUri = (json \ "schema_hint_uri").asOpt[String],
            rowCountHint = (json \ "row_count_hint").asOpt[Long],
            checksumMd5 = (json \ "checksum_md5").as[String],
            eventTs = OffsetDateTime.parse((json \ "event_ts").as[String], TsFormat),
            ingestMode = (json \ "ingest_mode").as[IngestMode]
          )
        )
      catch case e: Exception => JsError(s"Invalid PointerMessage: ${e.getMessage}")

package com.hilabs.producer.model

import play.api.libs.json.*

import java.util.Locale

/**
 * Mirrors the `ingest_mode` enum in pointer-message.schema.json.
 * Wire-format is the lowercase string (`full_snapshot` / `delta` / `append`).
 */
enum IngestMode(val wire: String):
  case FULL_SNAPSHOT extends IngestMode("full_snapshot")
  case DELTA         extends IngestMode("delta")
  case APPEND        extends IngestMode("append")

object IngestMode:

  /** Parse a wire value (case-insensitive); throws on an unknown token, like the Java `fromWire`. */
  def fromWire(value: String): IngestMode =
    if value == null then throw new IllegalArgumentException("ingest_mode is null")
    val normalized = value.toLowerCase(Locale.ROOT).trim
    IngestMode.values
      .find(_.wire == normalized)
      .getOrElse(throw new IllegalArgumentException(s"Unknown ingest_mode: $value"))

  /** Lenient parse used by JSON reads. */
  def fromWireOpt(value: String): Option[IngestMode] =
    Option(value).flatMap(v => IngestMode.values.find(_.wire == v.toLowerCase(Locale.ROOT).trim))

  /** Serialize to / read from the lowercase wire string. */
  given Format[IngestMode] = new Format[IngestMode]:
    def writes(m: IngestMode): JsValue = JsString(m.wire)
    def reads(json: JsValue): JsResult[IngestMode] = json match
      case JsString(s) =>
        fromWireOpt(s) match
          case Some(m) => JsSuccess(m)
          case None    => JsError(s"Unknown ingest_mode: $s")
      case _ => JsError("ingest_mode must be a string")

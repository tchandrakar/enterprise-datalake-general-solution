package com.hilabs.producer.web

import com.hilabs.audit.AuditService
import com.hilabs.producer.model.IngestMode
import com.hilabs.producer.service.{EventPublisher, PointerMessageBuilder, SchemaValidator}
import org.slf4j.LoggerFactory
import play.api.libs.json.{JsValue, Json}
import play.api.mvc.*

import java.util.UUID
import javax.inject.{Inject, Singleton}
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal

/**
 * Backfill / replay endpoint. The control plane uses this to re-emit a pointer envelope for
 * an object already present in S3 (e.g. operator wants to re-run bronze for a specific
 * snapshot without re-uploading the source file).
 *
 * The body lets the caller override the ingest_mode (e.g. force a `delta` replay of a
 * snapshot file). dataset_version + format + primary_file_in_zip are inferred from the
 * filename in the supplied `s3_path` when not overridden.
 */
@Singleton
final class ReplayController @Inject() (
    cc: ControllerComponents,
    builder: PointerMessageBuilder,
    validator: SchemaValidator,
    publisher: EventPublisher,
    audit: AuditService
)(using ec: ExecutionContext)
    extends AbstractController(cc):

  private val ServiceName = "producer-svc"
  private val log = LoggerFactory.getLogger(classOf[ReplayController])

  def replay(): Action[JsValue] = Action.async(parse.json) { request =>
    request.body.validate[ReplayRequest].fold(
      errors => {
        val detail = errors
          .flatMap { case (path, msgs) => msgs.map(m => s"${path.toString}: ${m.message}") }
          .mkString("; ")
        Future.successful(badRequest("validation_failed", detail))
      },
      req => doReplay(req)
    )
  }

  private def doReplay(req: ReplayRequest): Future[Result] = Future {
    val fileName = lastSegment(req.s3Path)
    val baseMapping = builder
      .matchFile(fileName)
      .getOrElse(
        PointerMessageBuilder.MappingMatch(
          req.datasetId,
          req.format.getOrElse("csv"),
          IngestMode.FULL_SNAPSHOT,
          req.primaryFileInZip
        )
      )

    // Caller may override the dataset id explicitly — trust them; useful when the filename was
    // renamed before being put in S3.
    val mapping = PointerMessageBuilder.MappingMatch(
      req.datasetId,
      req.format.getOrElse(baseMapping.format),
      req.ingestMode.getOrElse(baseMapping.ingestMode),
      req.primaryFileInZip.orElse(baseMapping.primaryFileInZip)
    )

    val envelope = builder.build(
      fileName,
      mapping,
      req.s3Path,
      // No caller-supplied md5 -> empty string fails the schema's ^[a-f0-9]{32}$ check and is
      // rejected as a pointer_schema_violation (mirrors the Java null-then-schema-reject path).
      req.checksumMd5.getOrElse(""),
      req.rowCountHint,
      req.schemaHintUri,
      req.ingestMode
    )

    validator.validateOrThrow(envelope)

    val ingestModeWire = envelope.ingestMode.wire
    try
      // Block until the broker acks; this runs on a Future-managed thread, not the watch loop.
      val _ = scala.concurrent.Await.result(publisher.publish(envelope), scala.concurrent.duration.Duration.Inf)
      log.info(
        "Replay published dataset={} event_id={} s3={}",
        envelope.datasetId,
        envelope.eventId,
        envelope.s3Path
      )
      // EventPublisher already emits the POINTER_PUBLISHED audit_event; record the replay-specific
      // row so the control plane can attribute the re-emit to this endpoint.
      audit.logReplay(
        Some(envelope.datasetId),
        Some(envelope.s3Path),
        Some(ingestModeWire),
        parseUuid(envelope.eventId),
        Some(ServiceName),
        Some("PUBLISHED")
      )
      Accepted(replayJson(envelope.eventId, envelope.datasetId, envelope.s3Path, ingestModeWire, "PUBLISHED"))
    catch
      case NonFatal(e) =>
        log.error("Replay publish failed dataset={} event_id={}", envelope.datasetId, envelope.eventId, e)
        audit.logReplay(
          Some(envelope.datasetId),
          Some(envelope.s3Path),
          Some(ingestModeWire),
          parseUuid(envelope.eventId),
          Some(ServiceName),
          Some("ERROR: " + e.getMessage)
        )
        InternalServerError(
          replayJson(envelope.eventId, envelope.datasetId, envelope.s3Path, ingestModeWire, "ERROR: " + e.getMessage)
        )
  }

  private def replayJson(
      eventId: String,
      datasetId: String,
      s3Path: String,
      ingestMode: String,
      status: String
  ): JsValue =
    Json.obj(
      "eventId" -> eventId,
      "datasetId" -> datasetId,
      "s3Path" -> s3Path,
      "ingestMode" -> ingestMode,
      "status" -> status
    )

  private def badRequest(code: String, detail: String): Result =
    BadRequest(
      Json.obj(
        "ts" -> java.time.OffsetDateTime.now(java.time.ZoneOffset.UTC).toString,
        "status" -> 400,
        "code" -> code,
        "detail" -> detail
      )
    )

  private def lastSegment(s3Path: String): String =
    val slash = s3Path.lastIndexOf('/')
    if slash >= 0 then s3Path.substring(slash + 1) else s3Path

  private def parseUuid(s: String): Option[UUID] =
    if s == null || s.isBlank then None
    else
      try Some(UUID.fromString(s))
      catch case _: IllegalArgumentException => None

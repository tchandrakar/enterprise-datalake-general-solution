package com.hilabs.lakehouse.control.service

import com.hilabs.audit.AuditService
import com.hilabs.lakehouse.control.config.{IngestionProps, LandingProps, ProducerProps}
import com.hilabs.lakehouse.control.exception.{BadRequestException, UpstreamException}
import com.hilabs.lakehouse.control.models.{PendingFile, ReplayRequest}
import com.hilabs.lakehouse.control.models.JsonFormats.given
import jakarta.inject.{Inject, Singleton}
import org.slf4j.LoggerFactory
import play.api.libs.json.*
import play.api.libs.ws.{WSClient, WSResponse}
import play.api.libs.ws.JsonBodyWritables.*

import java.nio.file.{Files, Paths}
import java.util.UUID
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters.*
import scala.util.Try

/** Ingestion replay + pending-file listing (was Java `IngestionService`). */
trait IngestionService:
  def replay(req: ReplayRequest): Future[JsValue]
  def retryBatch(eventIds: List[String], reason: Option[String], requestedBy: Option[String]): Future[JsValue]
  def pending(): Future[List[PendingFile]]
  /** Genericity seam: filename -> datasetId via config rules (was hardcoded). */
  def inferDatasetId(filename: String): Option[String]

object IngestionService:
  val ServiceName = "control-plane-api"

@Singleton
class IngestionServiceImpl @Inject() (
    ws: WSClient,
    producerProps: ProducerProps,
    landingProps: LandingProps,
    ingestionProps: IngestionProps,
    audit: AuditService
)(using ec: ExecutionContext) extends IngestionService:
  import IngestionService.ServiceName

  private val log = LoggerFactory.getLogger(classOf[IngestionServiceImpl])
  private val timeout = producerProps.timeoutMs.millis

  private def producerUrl(path: String): String = producerProps.baseUrl + path

  override def replay(req: ReplayRequest): Future[JsValue] =
    if req == null || req.datasetId == null || req.datasetId.isBlank then
      Future.failed(new BadRequestException("datasetId is required"))
    else if req.eventId.forall(_.isBlank) && req.s3Path.forall(_.isBlank) then
      Future.failed(new BadRequestException("either eventId or s3Path is required"))
    else
      ws.url(producerUrl(producerProps.replayPath)).withRequestTimeout(timeout)
        .addHttpHeaders("Content-Type" -> "application/json")
        .post(Json.toJson(req))
        .map { r =>
          ensureOk(r, "replay")
          val node = Json.parse(r.body)
          recordReplay(req, node)
          node
        }
        .recover(mapUpstream("replay"))

  override def retryBatch(eventIds: List[String], reason: Option[String],
                          requestedBy: Option[String]): Future[JsValue] =
    if eventIds == null || eventIds.isEmpty then
      Future.failed(new BadRequestException("eventIds is required"))
    else
      val body = Json.obj(
        "eventIds" -> eventIds,
        "reason" -> reason.getOrElse(""),
        "requestedBy" -> requestedBy.getOrElse("control-plane-api"))
      ws.url(producerUrl(producerProps.replayPath + "/batch")).withRequestTimeout(timeout)
        .addHttpHeaders("Content-Type" -> "application/json")
        .post(body)
        .map { r => ensureOk(r, "retry-batch"); Json.parse(r.body) }
        .recover(mapUpstream("retry-batch"))

  override def pending(): Future[List[PendingFile]] =
    ws.url(producerUrl(producerProps.pendingPath)).withRequestTimeout(timeout)
      .addHttpHeaders("Accept" -> "application/json")
      .get()
      .map { r =>
        if r.status >= 400 then throw new RuntimeException(s"producer-svc /pending -> ${r.status}")
        Json.parse(r.body).as[List[PendingFile]]
      }
      .recover { case e =>
        log.debug("producer-svc /pending unavailable ({}); falling back to FS scan", e.toString)
        scanLanding()
      }

  private def scanLanding(): List[PendingFile] =
    val root = Paths.get(landingProps.incomingDir)
    if !Files.isDirectory(root) then
      log.debug("landing incoming dir does not exist: {}", root)
      List.empty
    else
      val stream = Files.newDirectoryStream(root)
      try
        stream.iterator().asScala.toList.collect {
          case p if Files.isRegularFile(p) =>
            PendingFile(
              p.toAbsolutePath.toString,
              p.getFileName.toString,
              Some(Files.size(p)),
              Some(Files.getLastModifiedTime(p).toInstant),
              "PENDING",
              inferDatasetId(p.getFileName.toString),
              None)
        }
      catch case e: java.io.IOException =>
        throw new UpstreamException("landing", "scan failed: " + e.getMessage, e)
      finally stream.close()

  /**
   * Genericity: filename → datasetId resolved from `ingestion.dataset-inference`
   * config rules (first match wins), replacing the hardcoded NPPES/DAC/OpenPayments
   * `if`-ladder in the Java service. Seeded config reproduces the original mapping.
   */
  override def inferDatasetId(filename: String): Option[String] =
    if filename == null then None
    else
      val low = filename.toLowerCase
      ingestionProps.datasetInference.collectFirst {
        case r if matches(low, r.pattern.toLowerCase, r.`match`) => r.datasetId
      }

  private def matches(low: String, pattern: String, mode: String): Boolean =
    mode.toLowerCase match
      case "contains" => low.contains(pattern)
      case _          => low.startsWith(pattern) // "prefix" (default)

  private def recordReplay(req: ReplayRequest, response: JsValue): Unit =
    val newEventId = Option(response).flatMap(r => (r \ "eventId").asOpt[String])
    val eventId = parseUuid(newEventId.orElse(req.eventId).orNull)
    val s3Path = req.s3Path.orElse(Option(response).flatMap(r => (r \ "s3Path").asOpt[String]))
    val status = Option(response).flatMap(r => (r \ "status").asOpt[String]).getOrElse("REQUESTED")
    val actor = req.requestedBy.getOrElse(ServiceName)
    val outcome = req.reason.filter(_.trim.nonEmpty).map(reason => s"$status ($reason)").getOrElse(status)
    audit.logReplay(Some(req.datasetId), s3Path, req.ingestMode, eventId, Some(actor), Some(outcome))

  private def parseUuid(s: String): Option[UUID] =
    if s == null || s.isBlank then None else Try(UUID.fromString(s)).toOption

  private def ensureOk(r: WSResponse, op: String): Unit =
    if r.status >= 400 then
      throw new UpstreamException("producer-svc", s"$op failed: ${r.status} ${r.body}")

  private def mapUpstream(op: String): PartialFunction[Throwable, JsValue] =
    case e: UpstreamException => throw e
    case e: BadRequestException => throw e
    case e => throw new UpstreamException("producer-svc", s"$op failed: ${e.toString}", e)

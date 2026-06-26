package com.hilabs.producer.web

import com.hilabs.producer.service.SchemaValidator
import org.slf4j.LoggerFactory
import play.api.http.HttpErrorHandler
import play.api.libs.json.Json
import play.api.mvc.Results.*
import play.api.mvc.{RequestHeader, Result}

import java.time.{OffsetDateTime, ZoneOffset}
import java.util.NoSuchElementException
import javax.inject.Singleton
import scala.concurrent.Future

/**
 * Translates service-layer exceptions into RFC-ish JSON error bodies (mirrors the Java
 * `GlobalExceptionHandler`). Keeps stack traces out of the response — operators see them in
 * the JSON logs instead.
 *
 * Wired via `play.http.errorHandler` in application.conf.
 */
@Singleton
final class ErrorHandler extends HttpErrorHandler:

  private val log = LoggerFactory.getLogger(classOf[ErrorHandler])

  override def onClientError(request: RequestHeader, statusCode: Int, message: String): Future[Result] =
    val code = statusCode match
      case 400 => "bad_request"
      case 404 => "not_found"
      case _   => "client_error"
    Future.successful(Status(statusCode)(body(statusCode, code, message)))

  override def onServerError(request: RequestHeader, exception: Throwable): Future[Result] =
    exception match
      case e: SchemaValidator.PointerSchemaException =>
        Future.successful(BadRequest(body(400, "pointer_schema_violation", e.getMessage)))
      case e: NoSuchElementException =>
        Future.successful(BadRequest(body(400, "mapping_not_found", e.getMessage)))
      case e: IllegalArgumentException =>
        Future.successful(BadRequest(body(400, "bad_request", e.getMessage)))
      case e =>
        log.error("Unhandled exception", e)
        Future.successful(InternalServerError(body(500, "internal_error", e.getMessage)))

  private def body(status: Int, code: String, detail: String) =
    Json.obj(
      "ts" -> OffsetDateTime.now(ZoneOffset.UTC).toString,
      "status" -> status,
      "code" -> code,
      "detail" -> Option(detail).getOrElse("")
    )

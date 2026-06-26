package com.hilabs.lakehouse.control.exception

import com.hilabs.lakehouse.control.models.ApiError
import com.hilabs.lakehouse.control.models.JsonFormats.given
import jakarta.inject.{Inject, Singleton}
import org.apache.iceberg.exceptions.{AlreadyExistsException, NoSuchNamespaceException, NoSuchTableException}
import org.slf4j.LoggerFactory
import play.api.http.HttpErrorHandler
import play.api.libs.json.{JsValue, Json}
import play.api.mvc.{RequestHeader, Result, Results}

import java.sql.SQLException
import java.time.Instant
import scala.concurrent.Future

/**
 * Play [[HttpErrorHandler]] replacing the Spring `GlobalExceptionHandler`. It
 * produces the SAME `ApiError` JSON `{ts, status, error, code, message, path,
 * details}` with the SAME status-code mapping:
 *
 *   NotFound                              -> 404 NOT_FOUND
 *   Iceberg NoSuchTable/NoSuchNamespace   -> 404 ICEBERG_NOT_FOUND
 *   Iceberg AlreadyExists                 -> 409 ALREADY_EXISTS
 *   BadRequest / IllegalArgument          -> 400 BAD_REQUEST / ILLEGAL_ARGUMENT
 *   QueryException                        -> 400 QUERY_FAILED
 *   SQLException                          -> 400 SQL_ERROR (+ sqlState/errorCode)
 *   UpstreamException                     -> 502 UPSTREAM_ERROR (+ upstream)
 *   else                                  -> 500 INTERNAL
 *
 * Client errors (4xx the framework raises before reaching a controller, e.g.
 * unparseable JSON body / bad path-bound type) map to 400 BAD_REQUEST.
 */
@Singleton
class JsonHttpErrorHandler @Inject() () extends HttpErrorHandler:

  private val log = LoggerFactory.getLogger(classOf[JsonHttpErrorHandler])

  override def onClientError(request: RequestHeader, statusCode: Int, message: String): Future[Result] =
    val code = statusCode match
      case 404 => "NOT_FOUND"
      case 400 => "BAD_REQUEST"
      case _   => "CLIENT_ERROR"
    Future.successful(build(statusCode, code, if message == null || message.isEmpty then reason(statusCode) else message,
      request, None))

  override def onServerError(request: RequestHeader, ex: Throwable): Future[Result] =
    Future.successful(map(unwrap(ex), request))

  /** Some Play paths wrap the real cause; unwrap one level of the usual suspects. */
  private def unwrap(ex: Throwable): Throwable = ex match
    case e: play.api.UnexpectedException if e.cause != null => e.cause
    case e: java.util.concurrent.CompletionException if e.getCause != null => e.getCause
    case e: java.util.concurrent.ExecutionException if e.getCause != null => e.getCause
    case e => e

  private def map(ex: Throwable, request: RequestHeader): Result = ex match
    case e: NotFoundException =>
      build(404, "NOT_FOUND", e.getMessage, request, None)
    case e @ (_: NoSuchTableException | _: NoSuchNamespaceException) =>
      build(404, "ICEBERG_NOT_FOUND", e.getMessage, request, None)
    case e: AlreadyExistsException =>
      build(409, "ALREADY_EXISTS", e.getMessage, request, None)
    case e: BadRequestException =>
      build(400, "BAD_REQUEST", e.getMessage, request, None)
    case e: QueryException =>
      build(400, "QUERY_FAILED", e.getMessage, request, None)
    case e: SQLException =>
      log.warn("SQLException at {}: {}", request.path, e.toString)
      val details = Json.obj("sqlState" -> e.getSQLState, "errorCode" -> e.getErrorCode)
      build(400, "SQL_ERROR", e.getMessage, request, Some(details))
    case e: UpstreamException =>
      log.warn("Upstream '{}' failed: {}", e.upstream, e.getMessage)
      build(502, "UPSTREAM_ERROR", e.getMessage, request, Some(Json.obj("upstream" -> e.upstream)))
    case e: IllegalArgumentException =>
      build(400, "ILLEGAL_ARGUMENT", e.getMessage, request, None)
    case e =>
      log.error(s"Unhandled error at ${request.path}: ${e.toString}", e)
      val msg = if e.getMessage == null then e.getClass.getSimpleName else e.getMessage
      build(500, "INTERNAL", msg, request, None)

  private def build(status: Int, code: String, msg: String, request: RequestHeader,
                    details: Option[JsValue]): Result =
    val body = ApiError(
      ts = Instant.now(),
      status = status,
      error = reason(status),
      code = code,
      message = if msg == null then "" else msg,
      path = Some(request.path),
      details = details.map(d => d.as[Map[String, JsValue]])
    )
    Results.Status(status)(Json.toJson(body)).as("application/json")

  private def reason(status: Int): String = status match
    case 400 => "Bad Request"
    case 404 => "Not Found"
    case 409 => "Conflict"
    case 422 => "Unprocessable Entity"
    case 502 => "Bad Gateway"
    case 500 => "Internal Server Error"
    case _   => "Error"

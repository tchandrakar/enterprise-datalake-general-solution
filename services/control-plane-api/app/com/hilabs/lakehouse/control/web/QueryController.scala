package com.hilabs.lakehouse.control.web

import com.hilabs.lakehouse.control.exception.BadRequestException
import com.hilabs.lakehouse.control.models.QueryRequest
import com.hilabs.lakehouse.control.models.JsonFormats.given
import com.hilabs.lakehouse.control.service.TrinoService
import jakarta.inject.{Inject, Singleton}
import play.api.libs.json.Json
import play.api.mvc.{AbstractController, ControllerComponents}

import scala.concurrent.{ExecutionContext, Future}

/** Trino query endpoints (was Java `QueryController`). The JDBC execute blocks,
 *  so it runs off the request thread via `Future`. */
@Singleton
class QueryController @Inject() (cc: ControllerComponents, trino: TrinoService)(using ec: ExecutionContext)
    extends AbstractController(cc):

  private def readBody(req: play.api.mvc.Request[play.api.libs.json.JsValue]): QueryRequest =
    req.body.asOpt[QueryRequest].getOrElse(throw new BadRequestException("invalid query request body"))

  /** Synchronous (from the caller's perspective) Trino query. */
  def execute = Action.async(parse.json) { req =>
    val q = readBody(req)
    Future(trino.execute(q)).map(r => Ok(Json.toJson(r)))
  }

  /** Iceberg time-travel — wraps TrinoService#buildTimeTravelSql. */
  def timeTravel = Action.async(parse.json) { req =>
    val q = readBody(req)
    val travelSql = trino.buildTimeTravelSql(q.sql, q.asOfSnapshotId, q.asOfTimestamp)
    val wrapped = q.copy(sql = travelSql)
    Future(trino.execute(wrapped)).map(r => Ok(Json.toJson(r)))
  }

  def status(id: String) = Action.async {
    Future(trino.status(id)).map(r => Ok(Json.toJson(r)))
  }

  def cancel(id: String) = Action.async {
    Future(trino.cancel(id)).map(cancelled => Ok(Json.obj("queryId" -> id, "cancelled" -> cancelled)))
  }

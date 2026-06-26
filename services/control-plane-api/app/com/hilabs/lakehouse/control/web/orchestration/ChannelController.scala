package com.hilabs.lakehouse.control.web.orchestration

import com.hilabs.lakehouse.control.exception.BadRequestException
import com.hilabs.lakehouse.control.orchestration.models.Channel
import com.hilabs.lakehouse.control.orchestration.models.OrchestrationJsonFormats.given
import com.hilabs.lakehouse.control.orchestration.service.ChannelService
import jakarta.inject.{Inject, Singleton}
import play.api.libs.json.{JsValue, Json}
import play.api.mvc.{AbstractController, ControllerComponents, Request}

import scala.concurrent.{ExecutionContext, Future}

/** CRUD for typed channels — Kafka topics + Iceberg tables (docs/04 §6). */
@Singleton
class ChannelController @Inject() (
    cc: ControllerComponents,
    service: ChannelService
)(using ec: ExecutionContext) extends AbstractController(cc):

  private def readBody(req: Request[JsValue]): Channel =
    req.body.asOpt[Channel].getOrElse(throw new BadRequestException("request body is required"))

  def list(`type`: Option[String]) = Action.async { Future(service.list(`type`)).map(xs => Ok(Json.toJson(xs))) }
  def create = Action.async(parse.json) { req => Future(service.create(readBody(req))).map(x => Created(Json.toJson(x))) }
  def update(id: String) = Action.async(parse.json) { req => Future(service.update(id, readBody(req))).map(x => Ok(Json.toJson(x))) }
  def delete(id: String) = Action.async { Future(service.delete(id)).map(_ => NoContent) }

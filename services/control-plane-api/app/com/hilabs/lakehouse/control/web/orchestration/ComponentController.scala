package com.hilabs.lakehouse.control.web.orchestration

import com.hilabs.lakehouse.control.exception.BadRequestException
import com.hilabs.lakehouse.control.orchestration.models.ComponentDescriptor
import com.hilabs.lakehouse.control.orchestration.models.OrchestrationJsonFormats.given
import com.hilabs.lakehouse.control.orchestration.service.ComponentService
import jakarta.inject.{Inject, Singleton}
import play.api.libs.json.{JsValue, Json}
import play.api.mvc.{AbstractController, ControllerComponents, Request}

import scala.concurrent.{ExecutionContext, Future}

/** CRUD for component instances (docs/04 §6). Create/update validate R1–R7/R12. */
@Singleton
class ComponentController @Inject() (
    cc: ControllerComponents,
    service: ComponentService
)(using ec: ExecutionContext) extends AbstractController(cc):

  private def readBody(req: Request[JsValue]): ComponentDescriptor =
    req.body.asOpt[ComponentDescriptor].getOrElse(throw new BadRequestException("request body is required"))

  def list(kind: Option[String]) = Action.async { Future(service.list(kind)).map(xs => Ok(Json.toJson(xs))) }
  def get(id: String) = Action.async { Future(service.get(id)).map(x => Ok(Json.toJson(x))) }
  def create = Action.async(parse.json) { req => Future(service.create(readBody(req))).map(x => Created(Json.toJson(x))) }
  def update(id: String) = Action.async(parse.json) { req => Future(service.update(id, readBody(req))).map(x => Ok(Json.toJson(x))) }
  def delete(id: String) = Action.async { Future(service.delete(id)).map(_ => NoContent) }

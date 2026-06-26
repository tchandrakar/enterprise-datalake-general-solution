package com.hilabs.lakehouse.control.web

import com.hilabs.lakehouse.control.exception.BadRequestException
import com.hilabs.lakehouse.control.models.TransformDefinition
import com.hilabs.lakehouse.control.models.JsonFormats.given
import com.hilabs.lakehouse.control.service.TransformDefinitionService
import jakarta.inject.{Inject, Singleton}
import play.api.libs.json.Json
import play.api.mvc.{AbstractController, ControllerComponents}

import scala.concurrent.{ExecutionContext, Future}

/** CRUD for no-code silver/gold transform definitions (was Java
 *  `TransformDefinitionController`). */
@Singleton
class TransformDefinitionController @Inject() (
    cc: ControllerComponents,
    service: TransformDefinitionService
)(using ec: ExecutionContext) extends AbstractController(cc):

  private def readBody(req: play.api.mvc.Request[play.api.libs.json.JsValue]): TransformDefinition =
    req.body.asOpt[TransformDefinition].getOrElse(throw new BadRequestException("request body is required"))

  def list(layer: Option[String]) = Action.async {
    Future(service.list(layer)).map(list => Ok(Json.toJson(list)))
  }

  def get(id: String) = Action.async {
    Future(service.get(id)).map(d => Ok(Json.toJson(d)))
  }

  def create = Action.async(parse.json) { req =>
    Future(service.create(readBody(req))).map(d => Created(Json.toJson(d)))
  }

  def update(id: String) = Action.async(parse.json) { req =>
    Future(service.update(id, readBody(req))).map(d => Ok(Json.toJson(d)))
  }

  def delete(id: String) = Action.async {
    Future(service.delete(id)).map(_ => NoContent)
  }

  /** Internal: enabled-only definitions for the Spark engine. */
  def listEnabled(layer: Option[String]) = Action.async {
    Future(service.listEnabled(layer)).map(list => Ok(Json.toJson(list)))
  }

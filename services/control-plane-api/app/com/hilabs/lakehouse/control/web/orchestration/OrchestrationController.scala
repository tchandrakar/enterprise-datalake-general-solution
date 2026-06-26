package com.hilabs.lakehouse.control.web.orchestration

import com.hilabs.lakehouse.control.exception.BadRequestException
import com.hilabs.lakehouse.control.orchestration.models.OrchestrationDefinition
import com.hilabs.lakehouse.control.orchestration.models.OrchestrationJsonFormats.given
import com.hilabs.lakehouse.control.orchestration.service.OrchestrationService
import jakarta.inject.{Inject, Singleton}
import play.api.libs.json.{JsValue, Json}
import play.api.mvc.{AbstractController, ControllerComponents, Request}

import scala.concurrent.{ExecutionContext, Future}

/**
 * CRUD + validate/run/stop/runs for named, versioned orchestrations (docs/04
 * §6). `create`/`update` full-validate → 400 on BLOCK; `validate` returns a
 * pre-check `{violations[]}`; `run`/`stop` derive+validate then dispatch via the
 * runner registry.
 */
@Singleton
class OrchestrationController @Inject() (
    cc: ControllerComponents,
    service: OrchestrationService
)(using ec: ExecutionContext) extends AbstractController(cc):

  private def readBody(req: Request[JsValue]): OrchestrationDefinition =
    req.body.asOpt[OrchestrationDefinition].getOrElse(throw new BadRequestException("request body is required"))

  def list(enabled: Option[Boolean]) = Action.async {
    Future(service.list(enabled)).map(xs => Ok(Json.toJson(xs)))
  }
  def get(id: String) = Action.async { Future(service.get(id)).map(x => Ok(Json.toJson(x))) }
  def create = Action.async(parse.json) { req => Future(service.create(readBody(req))).map(x => Created(Json.toJson(x))) }
  def update(id: String) = Action.async(parse.json) { req => Future(service.update(id, readBody(req))).map(x => Ok(Json.toJson(x))) }
  def delete(id: String) = Action.async { Future(service.delete(id)).map(_ => NoContent) }

  /** Pre-check: returns {violations:[...]} (200 even with WARN/BLOCK so the UI can render them). */
  def validate(id: String) = Action.async {
    Future(service.validate(id)).map(vs => Ok(Json.obj("violations" -> Json.toJson(vs))))
  }

  def run(id: String) = Action.async { req =>
    service.run(id, actor(req)).map(r => Ok(Json.toJson(r)))
  }

  def stop(id: String) = Action.async { req =>
    service.stop(id, actor(req)).map(r => Ok(Json.toJson(r)))
  }

  def runs(id: String, limit: Int) = Action.async {
    Future(service.runs(id, limit)).map(rs => Ok(Json.toJson(rs)))
  }

  /** Internal: enabled-only orchestrations (mirror of /internal/transform-definitions). */
  def listEnabled = Action.async {
    Future(service.listEnabled()).map(xs => Ok(Json.toJson(xs)))
  }

  private def actor(req: Request[?]): Option[String] =
    req.getQueryString("by").filter(_.trim.nonEmpty).orElse(req.headers.get("X-User"))

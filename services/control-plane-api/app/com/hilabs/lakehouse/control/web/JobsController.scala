package com.hilabs.lakehouse.control.web

import com.hilabs.lakehouse.control.models.JobAction
import com.hilabs.lakehouse.control.models.JsonFormats.given
import com.hilabs.lakehouse.control.service.JobService
import jakarta.inject.{Inject, Singleton}
import play.api.libs.json.Json
import play.api.mvc.{AbstractController, AnyContent, ControllerComponents, Request}

import scala.concurrent.ExecutionContext

/** Job control endpoints (was Java `JobsController`). */
@Singleton
class JobsController @Inject() (cc: ControllerComponents, jobs: JobService)(using ec: ExecutionContext)
    extends AbstractController(cc):

  def list = Action.async {
    jobs.listJobs().map(list => Ok(Json.toJson(list)))
  }

  def get(id: String) = Action.async {
    jobs.getJob(id).map(j => Ok(Json.toJson(j)))
  }

  def start(id: String) = act(id, "start")
  def stop(id: String) = act(id, "stop")
  def pause(id: String) = act(id, "pause")
  def restart(id: String) = act(id, "restart")

  def resetCheckpoint(id: String) = Action.async { req =>
    jobs.checkpointReset(id, withDefault(provided(req), "checkpoint-reset"))
      .map(a => Ok(Json.toJson(a)))
  }

  private def act(id: String, action: String) = Action.async { req =>
    jobs.act(id, withDefault(provided(req), action)).map(a => Ok(Json.toJson(a)))
  }

  /** Parse an optional JobAction body (POSTs may carry no/empty body). */
  private def provided(req: Request[AnyContent]): Option[JobAction] =
    req.body.asJson.flatMap(_.asOpt[JobAction])

  /** Mirror the Java JobsController#withDefault: fill in the action name if absent. */
  private def withDefault(provided: Option[JobAction], action: String): JobAction =
    provided match
      case Some(p) if p.action != null && p.action.nonEmpty => p
      case Some(p) => JobAction(action, p.reason, p.submittedBy, p.args.orElse(Some(Map.empty)), None, None, None, None)
      case None => JobAction(action, None, None, Some(Map.empty), None, None, None, None)

package com.hilabs.lakehouse.control.web

import com.hilabs.lakehouse.control.models.JsonFormats.given
import com.hilabs.lakehouse.control.service.ContainerLogService
import jakarta.inject.{Inject, Singleton}
import play.api.libs.json.Json
import play.api.mvc.{AbstractController, ControllerComponents}

import scala.concurrent.{ExecutionContext, Future}

/**
 * Live job-log tail for a pipeline node (was Java `LogsController`). The
 * docker-logs read is blocking, so it runs off the request thread via
 * `Future`.
 */
@Singleton
class LogsController @Inject() (cc: ControllerComponents, logs: ContainerLogService)(using ec: ExecutionContext)
    extends AbstractController(cc):

  def nodeLogs(nodeId: String, tail: Int) = Action.async {
    Future(logs.tail(nodeId, tail)).map(l => Ok(Json.toJson(l)))
  }

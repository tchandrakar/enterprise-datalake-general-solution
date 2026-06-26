package com.hilabs.lakehouse.control.web

import com.hilabs.lakehouse.control.exception.BadRequestException
import com.hilabs.lakehouse.control.models.JsonFormats.given
import com.hilabs.lakehouse.control.service.{MetricsService, StatusService}
import jakarta.inject.{Inject, Singleton}
import play.api.libs.json.Json
import play.api.mvc.{AbstractController, ControllerComponents}

import java.time.Instant
import java.time.format.DateTimeParseException
import scala.concurrent.ExecutionContext

/** Pipeline live-status endpoints (was Java `StatusController`). */
@Singleton
class StatusController @Inject() (
    cc: ControllerComponents,
    statusService: StatusService,
    metricsService: MetricsService
)(using ec: ExecutionContext) extends AbstractController(cc):

  /** Per-node live overlay aligned with the topology — hit on every poll. */
  def status = Action.async {
    statusService.allNodeStatuses().map(list => Ok(Json.toJson(list)))
  }

  def nodeStatus(nodeId: String) = Action.async {
    statusService.nodeStatus(nodeId).map(s => Ok(Json.toJson(s)))
  }

  def batches(nodeId: String, limit: Int) = Action {
    Ok(Json.toJson(metricsService.recentBatches(nodeId, limit)))
  }

  def errors(nodeId: String, since: Option[String]) = Action {
    val from = since.filter(_.trim.nonEmpty).map { s =>
      try Instant.parse(s)
      catch case _: DateTimeParseException =>
        throw new BadRequestException("Invalid 'since' (ISO-8601 expected): " + s)
    }
    Ok(Json.toJson(metricsService.recentErrors(nodeId, from)))
  }

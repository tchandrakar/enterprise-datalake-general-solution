package com.hilabs.lakehouse.control.web

import com.hilabs.lakehouse.control.exception.BadRequestException
import com.hilabs.lakehouse.control.models.JsonFormats.given
import com.hilabs.lakehouse.control.service.MetricsService
import jakarta.inject.{Inject, Singleton}
import play.api.libs.json.Json
import play.api.mvc.{AbstractController, ControllerComponents}

import java.time.Instant
import java.time.format.DateTimeParseException
import scala.concurrent.ExecutionContext

/** Metrics time-series read endpoint (was Java `MetricsController`). */
@Singleton
class MetricsController @Inject() (cc: ControllerComponents, metrics: MetricsService)(using ExecutionContext)
    extends AbstractController(cc):

  def series(node: String, metric: String, from: Option[String], to: Option[String]) = Action {
    val fromI = parse("from", from)
    val toI = parse("to", to)
    Ok(Json.toJson(metrics.series(node, metric, fromI, toI)))
  }

  private def parse(field: String, value: Option[String]): Option[Instant] =
    value.filter(_.trim.nonEmpty).map { v =>
      try Instant.parse(v)
      catch case _: DateTimeParseException =>
        throw new BadRequestException(s"Invalid '$field' (ISO-8601): $v")
    }

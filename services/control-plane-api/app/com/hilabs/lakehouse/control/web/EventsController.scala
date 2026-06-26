package com.hilabs.lakehouse.control.web

import com.hilabs.lakehouse.control.exception.BadRequestException
import com.hilabs.lakehouse.control.models.JsonFormats.given
import com.hilabs.lakehouse.control.service.EventsService
import jakarta.inject.{Inject, Singleton}
import play.api.libs.json.Json
import play.api.mvc.{AbstractController, ControllerComponents}

import java.time.Instant
import java.time.format.DateTimeParseException
import scala.concurrent.{ExecutionContext, Future}

/** Unified activity feed (was Java `EventsController`). The audit JDBC reads are
 *  blocking, so the work is dispatched off the request thread via `Future`. */
@Singleton
class EventsController @Inject() (cc: ControllerComponents, events: EventsService)(using ec: ExecutionContext)
    extends AbstractController(cc):

  def listEvents(since: Option[String], types: Option[String], limit: Int) = Action.async {
    val from = parseSince(since)
    val typeList = parseTypes(types)
    Future(events.recentEvents(from, typeList, limit)).map(list => Ok(Json.toJson(list)))
  }

  def summary(since: Option[String], types: Option[String]) = Action.async {
    val from = parseSince(since)
    val typeList = parseTypes(types)
    Future(events.summarize(from, typeList)).map(s => Ok(Json.toJson(s)))
  }

  private def parseSince(since: Option[String]): Option[Instant] =
    since.filter(_.trim.nonEmpty).map { s =>
      try Instant.parse(s)
      catch case _: DateTimeParseException =>
        throw new BadRequestException("Invalid 'since' (ISO-8601 expected): " + s)
    }

  private def parseTypes(types: Option[String]): Option[List[String]] =
    types.filter(_.trim.nonEmpty).map(_.split(",").map(_.trim).filter(_.nonEmpty).toList)

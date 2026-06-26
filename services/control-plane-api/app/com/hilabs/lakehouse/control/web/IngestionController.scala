package com.hilabs.lakehouse.control.web

import com.hilabs.lakehouse.control.exception.BadRequestException
import com.hilabs.lakehouse.control.models.ReplayRequest
import com.hilabs.lakehouse.control.models.JsonFormats.given
import com.hilabs.lakehouse.control.service.IngestionService
import jakarta.inject.{Inject, Singleton}
import play.api.libs.json.{JsArray, Json}
import play.api.mvc.{AbstractController, ControllerComponents}

import scala.concurrent.ExecutionContext

/** Ingestion replay + pending-file endpoints (was Java `IngestionController`). */
@Singleton
class IngestionController @Inject() (cc: ControllerComponents, ingestion: IngestionService)(using ec: ExecutionContext)
    extends AbstractController(cc):

  def replay = Action.async(parse.json) { req =>
    val r = req.body.asOpt[ReplayRequest].getOrElse(throw new BadRequestException("invalid replay request body"))
    ingestion.replay(r).map(node => Ok(node))
  }

  def pending = Action.async {
    ingestion.pending().map(list => Ok(Json.toJson(list)))
  }

  def retryBatch = Action.async(parse.json) { req =>
    val body = req.body
    val eventIds = (body \ "eventIds").asOpt[JsArray]
      .map(_.value.toList.flatMap(_.asOpt[String])).getOrElse(List.empty)
    val reason = (body \ "reason").asOpt[String]
    val requestedBy = (body \ "requestedBy").asOpt[String]
    ingestion.retryBatch(eventIds, reason, requestedBy).map(node => Ok(node))
  }

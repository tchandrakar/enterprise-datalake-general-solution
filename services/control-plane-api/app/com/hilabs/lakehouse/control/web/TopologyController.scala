package com.hilabs.lakehouse.control.web

import com.hilabs.lakehouse.control.models.JsonFormats.given
import com.hilabs.lakehouse.control.service.{TopologyCustomizationService, TopologyService}
import com.hilabs.lakehouse.control.models.TopologyOverlay
import jakarta.inject.{Inject, Singleton}
import play.api.libs.json.Json
import play.api.mvc.{AbstractController, AnyContent, ControllerComponents, Request}

import scala.concurrent.ExecutionContext

/** Static DAG topology endpoints (was Java `TopologyController`). */
@Singleton
class TopologyController @Inject() (cc: ControllerComponents, topology: TopologyService)(using ExecutionContext)
    extends AbstractController(cc):

  /** Full DAG (nodes + edges). */
  def getTopology = Action {
    Ok(Json.toJson(topology.getTopology))
  }

  /** Single topology node by id (no live overlay — use /status for that). */
  def node(nodeId: String) = Action {
    Ok(Json.toJson(topology.requireNode(nodeId)))
  }

/** "Customize DAG" overlay endpoints (was Java `TopologyCustomizationController`). */
@Singleton
class TopologyCustomizationController @Inject() (
    cc: ControllerComponents,
    customization: TopologyCustomizationService
)(using ExecutionContext) extends AbstractController(cc):

  def get = Action {
    Ok(Json.toJson(customization.get()))
  }

  /** Upsert; returns the stored overlay stamped with its save time. */
  def put = Action { (req: Request[AnyContent]) =>
    val overlay = req.body.asJson
      .flatMap(_.asOpt[TopologyOverlay])
      .getOrElse(TopologyOverlay.empty)
    Ok(Json.toJson(customization.save(overlay)))
  }

  /** Clear the overlay, reverting to the static base topology. */
  def delete = Action {
    customization.reset()
    NoContent
  }

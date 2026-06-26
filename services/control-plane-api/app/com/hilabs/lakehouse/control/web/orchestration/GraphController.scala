package com.hilabs.lakehouse.control.web.orchestration

import com.hilabs.lakehouse.control.orchestration.models.OrchestrationJsonFormats.given
import com.hilabs.lakehouse.control.orchestration.service.OrchestrationService
import jakarta.inject.{Inject, Singleton}
import play.api.libs.json.Json
import play.api.mvc.{AbstractController, ControllerComponents}

import scala.concurrent.{ExecutionContext, Future}

/**
 * The derived graph endpoint (docs/04 §6) — the GENERIC replacement for the
 * static topology. Returns the SAME envelope as GET /api/v1/pipeline/topology
 * (version/name/description/layers/nodes/edges) PLUS a `violations[]` array, so
 * the existing UI status overlay keeps working by node id. `edges` are DERIVED,
 * never authored.
 */
@Singleton
class GraphController @Inject() (
    cc: ControllerComponents,
    service: OrchestrationService
)(using ec: ExecutionContext) extends AbstractController(cc):

  def graph(orchestrationId: Option[String]) = Action.async {
    Future(service.graph(orchestrationId)).map(g => Ok(Json.toJson(g)))
  }

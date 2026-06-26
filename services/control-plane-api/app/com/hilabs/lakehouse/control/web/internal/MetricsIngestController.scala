package com.hilabs.lakehouse.control.web.internal

import com.hilabs.lakehouse.control.models.StreamingProgressEvent
import com.hilabs.lakehouse.control.models.JsonFormats.given
import com.hilabs.lakehouse.control.service.MetricsService
import jakarta.inject.{Inject, Singleton}
import play.api.libs.json.{Json, JsValue}
import play.api.mvc.{AbstractController, ControllerComponents, Request}

import scala.concurrent.ExecutionContext

/**
 * Internal-only ingest endpoint: Spark Structured Streaming apps POST a
 * [[StreamingProgressEvent]] after every micro-batch (and on errors). The UI
 * never calls this — it polls /pipeline/status + /metrics/series which read off
 * the in-memory ring buffer this feeds. Lives under /internal/ on purpose.
 */
@Singleton
class MetricsIngestController @Inject() (cc: ControllerComponents, metrics: MetricsService)(using ExecutionContext)
    extends AbstractController(cc):

  def ingest = Action(parse.json) { (req: Request[JsValue]) =>
    metrics.ingest(req.body.as[StreamingProgressEvent])
    NoContent
  }

  def ingestBatch = Action(parse.json) { (req: Request[JsValue]) =>
    req.body.asOpt[List[StreamingProgressEvent]].foreach(_.foreach(metrics.ingest))
    NoContent
  }

  /** Trivial liveness check (so the spark drivers can sanity-check the URL). */
  def heartbeat = Action {
    Ok(Json.obj("ok" -> true))
  }

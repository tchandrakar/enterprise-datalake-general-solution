package com.hilabs.producer.web

import com.hilabs.producer.service.{EventPublisher, WatcherService}
import play.api.libs.json.{JsValue, Json}
import play.api.mvc.*

import javax.inject.{Inject, Singleton}

/**
 * Lightweight status surface the control-plane-api / UI polls.
 *
 * In addition to the binary `/actuator/health` probe, the UI's "Producer" tile needs richer
 * info (watcher loop state, last-N events) that a health probe can't express.
 */
@Singleton
final class StatusController @Inject() (
    cc: ControllerComponents,
    watcher: WatcherService,
    publisher: EventPublisher
) extends AbstractController(cc):

  def status(): Action[AnyContent] = Action {
    val recentJson: Seq[JsValue] = publisher.recent().map { r =>
      Json.obj(
        "event_id" -> r.message.eventId,
        "dataset_id" -> r.message.datasetId,
        "dataset_version" -> r.message.datasetVersion,
        "s3_path" -> r.message.s3Path,
        "topic" -> r.topic,
        "event_ts" -> r.message.eventTs.toString,
        "ingest_mode" -> r.message.ingestMode.wire,
        "success" -> r.success,
        "error" -> r.error.getOrElse("")
      )
    }

    val body = Json.obj(
      "service" -> "producer-svc",
      "watcher" -> Json.obj(
        "status" -> watcher.status.toString,
        "root" -> watcher.rootPath.map(_.toString).getOrElse("null"),
        "processed_count" -> watcher.processedCount,
        "failed_count" -> watcher.failedCount
      ),
      "recent_events" -> recentJson
    )
    Ok(body)
  }

  /**
   * Pending drops the control-plane-api may query. The drop-watcher processes files
   * synchronously and keeps no queue of un-processed drops, so this is an empty list — the
   * route exists for control-plane GET parity. (Recent activity is on `/api/v1/status`.)
   */
  def pending(): Action[AnyContent] = Action {
    Ok(Json.obj("service" -> "producer-svc", "pending" -> Json.arr()))
  }

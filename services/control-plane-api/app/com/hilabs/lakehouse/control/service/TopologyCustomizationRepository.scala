package com.hilabs.lakehouse.control.service

import com.hilabs.lakehouse.control.config.ControlPlaneDbProps
import com.hilabs.lakehouse.control.models.TopologyOverlay
import com.hilabs.lakehouse.control.models.JsonFormats.given
import jakarta.inject.{Inject, Singleton}
import org.slf4j.LoggerFactory
import play.api.db.slick.DatabaseConfigProvider
import play.api.libs.json.Json
import slick.jdbc.{GetResult, JdbcProfile}

import java.sql.Timestamp
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.util.{Failure, Success, Try}

/**
 * Slick single-row store for the "Customize DAG" overlay, keyed `'default'` in
 * `control_plane.topology_customization`. Degrades gracefully to an in-process
 * [[AtomicReference]] when the control_plane DB is unavailable — a 1:1 port of
 * the Java `TopologyCustomizationRepository`.
 */
@Singleton
class TopologyCustomizationRepository @Inject() (
    dbConfigProvider: DatabaseConfigProvider,
    dbProps: ControlPlaneDbProps
):
  private val log = LoggerFactory.getLogger(classOf[TopologyCustomizationRepository])
  private val dbConfig = dbConfigProvider.get[JdbcProfile]
  import dbConfig.profile.api.*

  private val RowId = "default"
  private val OpTimeout = 15.seconds
  private val memory = new AtomicReference[TopologyOverlay]()
  @volatile private var dbUsable: Boolean = dbProps.url.isDefined

  private given GetResult[(String, Option[Timestamp])] =
    GetResult(r => (r.nextString(), r.nextTimestampOption()))

  def load(): TopologyOverlay =
    if dbUsable then
      run(sql"SELECT overlay, updated_at FROM topology_customization WHERE id = $RowId"
        .as[(String, Option[Timestamp])], "load") match
        case Success(rows) =>
          rows.headOption match
            case Some((json, ts)) => deserialize(json).withUpdatedAt(ts.map(_.getTime))
            case None => TopologyOverlay.empty
        case Failure(e) => degrade("load", e); fromMemory()
    else fromMemory()

  def save(overlay: TopologyOverlay): TopologyOverlay =
    val now = System.currentTimeMillis()
    val stamped = overlay.withUpdatedAt(Some(now))
    if dbUsable then
      val json = Json.stringify(Json.toJson(overlay.withUpdatedAt(None)))
      val ts = new Timestamp(now)
      val action =
        sqlu"""INSERT INTO topology_customization (id, overlay, updated_at)
               VALUES ($RowId, $json::jsonb, $ts)
               ON CONFLICT (id) DO UPDATE SET overlay = EXCLUDED.overlay, updated_at = EXCLUDED.updated_at"""
      run(action, "save") match
        case Success(_) => return stamped
        case Failure(e) => degrade("save", e)
    memory.set(stamped)
    stamped

  def clear(): Unit =
    if dbUsable then
      run(sqlu"DELETE FROM topology_customization WHERE id = $RowId", "clear") match
        case Success(_) => ()
        case Failure(e) => degrade("clear", e)
    memory.set(null)

  // ---- helpers --------------------------------------------------------------

  private def fromMemory(): TopologyOverlay =
    Option(memory.get()).getOrElse(TopologyOverlay.empty)

  private def deserialize(json: String): TopologyOverlay =
    if json == null || json.isBlank then TopologyOverlay.empty
    else
      Try(Json.parse(json).as[TopologyOverlay]) match
        case Success(o) => o
        case Failure(e) =>
          log.warn("topology overlay: stored JSON is unreadable, treating as empty: {}", e.toString)
          TopologyOverlay.empty

  private def run[A](action: DBIO[A], op: String): Try[A] =
    Try(Await.result(dbConfig.db.run(action), OpTimeout))

  private def degrade(op: String, e: Throwable): Unit =
    if dbUsable then
      log.warn("topology overlay: control-plane DB {} failed ({}); " +
        "falling back to in-memory store for this process", op, e.toString)
      dbUsable = false

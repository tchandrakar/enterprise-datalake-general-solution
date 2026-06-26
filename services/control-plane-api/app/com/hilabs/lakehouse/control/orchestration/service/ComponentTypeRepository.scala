package com.hilabs.lakehouse.control.orchestration.service

import com.hilabs.lakehouse.control.config.ControlPlaneDbProps
import com.hilabs.lakehouse.control.orchestration.models.ComponentType
import com.hilabs.lakehouse.control.orchestration.models.OrchestrationJsonFormats.given
import jakarta.inject.{Inject, Singleton}
import org.slf4j.LoggerFactory
import play.api.db.slick.DatabaseConfigProvider
import play.api.libs.json.Json
import slick.jdbc.{GetResult, JdbcProfile}

import java.sql.Timestamp
import java.util.concurrent.ConcurrentHashMap
import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Success, Try}

/**
 * Slick 3.5 store for the pluggable component-type catalog
 * (`control_plane.component_type`). Cloned 1:1 from
 * [[com.hilabs.lakehouse.control.service.TransformDefinitionRepository]]:
 * authoritative `descriptor` JSONB + denormalized filter columns,
 * `ON CONFLICT DO UPDATE`, best-effort `ensureSchema()`, graceful degrade to an
 * in-process [[ConcurrentHashMap]] when the control_plane DB is down.
 */
@Singleton
class ComponentTypeRepository @Inject() (
    dbConfigProvider: DatabaseConfigProvider,
    dbProps: ControlPlaneDbProps
):
  private val log = LoggerFactory.getLogger(classOf[ComponentTypeRepository])
  private val dbConfig = dbConfigProvider.get[JdbcProfile]
  import dbConfig.profile.api.*

  private val OpTimeout = 15.seconds
  private val memory = new ConcurrentHashMap[String, ComponentType]()
  @volatile private var dbUsable: Boolean = dbProps.url.isDefined

  private given GetResult[(String, Option[Timestamp])] =
    GetResult(r => (r.nextString(), r.nextTimestampOption()))

  ensureSchema()

  private def ensureSchema(): Unit =
    if dbUsable then
      run(
        sqlu"""CREATE TABLE IF NOT EXISTS component_type (
                 id            TEXT PRIMARY KEY,
                 kind          TEXT NOT NULL,
                 default_layer TEXT,
                 descriptor    JSONB NOT NULL,
                 enabled       BOOLEAN NOT NULL DEFAULT TRUE,
                 created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
                 updated_at    TIMESTAMPTZ NOT NULL DEFAULT now())""".andThen(
          sqlu"""CREATE INDEX IF NOT EXISTS ix_component_type_kind ON component_type(kind)"""
        ),
        "ensureSchema"
      ) match
        case Success(_) => log.info("component_type: schema ready")
        case Failure(e) => degrade("ensureSchema", e)

  // ---- public API -----------------------------------------------------------

  def list(): List[ComponentType] =
    if dbUsable then
      run(sql"SELECT descriptor, updated_at FROM component_type ORDER BY id"
        .as[(String, Option[Timestamp])], "list") match
        case Success(rows) => rows.toList.flatMap((j, ts) => rowTo(j, ts))
        case Failure(e)    => degrade("list", e); fromMemory()
    else fromMemory()

  def get(id: String): Option[ComponentType] =
    if dbUsable then
      run(sql"SELECT descriptor, updated_at FROM component_type WHERE id = $id"
        .as[(String, Option[Timestamp])], "get") match
        case Success(rows) => rows.headOption.flatMap((j, ts) => rowTo(j, ts))
        case Failure(e)    => degrade("get", e); Option(memory.get(id))
    else Option(memory.get(id))

  def isEmpty: Boolean =
    if dbUsable then
      run(sql"SELECT count(*) FROM component_type".as[Int], "count") match
        case Success(rows) => rows.headOption.forall(_ == 0)
        case Failure(e)    => degrade("count", e); memory.isEmpty
    else memory.isEmpty

  def upsert(t: ComponentType): ComponentType =
    val now = System.currentTimeMillis()
    val stamped = t.withUpdatedAt(Some(now))
    if dbUsable then
      val json = Json.stringify(Json.toJson(t.withUpdatedAt(None)))
      val enabled = t.enabled.getOrElse(true)
      val ts = new Timestamp(now)
      val action =
        sqlu"""INSERT INTO component_type (id, kind, default_layer, descriptor, enabled, updated_at)
               VALUES (${t.id}, ${t.kind}, ${t.defaultLayer.orNull}, $json::jsonb, $enabled, $ts)
               ON CONFLICT (id) DO UPDATE SET
                 kind = EXCLUDED.kind,
                 default_layer = EXCLUDED.default_layer,
                 descriptor = EXCLUDED.descriptor,
                 enabled = EXCLUDED.enabled,
                 updated_at = now()"""
      run(action, "upsert") match
        case Success(_) => return stamped
        case Failure(e) => degrade("upsert", e)
    memory.put(t.id, stamped)
    stamped

  def delete(id: String): Unit =
    if dbUsable then
      run(sqlu"DELETE FROM component_type WHERE id = $id", "delete") match
        case Success(_) => ()
        case Failure(e) => degrade("delete", e)
    memory.remove(id): Unit

  // ---- helpers --------------------------------------------------------------

  private def rowTo(json: String, ts: Option[Timestamp]): Option[ComponentType] =
    deserialize(json).map(_.withUpdatedAt(ts.map(_.getTime)))

  private def deserialize(json: String): Option[ComponentType] =
    if json == null || json.isBlank then None
    else
      Try(Json.parse(json).as[ComponentType]) match
        case Success(d) => Some(d)
        case Failure(e) =>
          log.warn("component_type: stored JSON is unreadable, skipping: {}", e.toString); None

  private def fromMemory(): List[ComponentType] =
    memory.values().asScala.toList.sortBy(_.id)

  private def run[A](action: DBIO[A], op: String): Try[A] =
    Try(Await.result(dbConfig.db.run(action), OpTimeout))

  private def degrade(op: String, e: Throwable): Unit =
    if dbUsable then
      log.warn("component_type: control-plane DB {} failed ({}); falling back to in-memory store", op, e.toString)
      dbUsable = false

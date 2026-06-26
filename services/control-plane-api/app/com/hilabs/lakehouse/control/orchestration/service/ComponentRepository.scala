package com.hilabs.lakehouse.control.orchestration.service

import com.hilabs.lakehouse.control.config.ControlPlaneDbProps
import com.hilabs.lakehouse.control.orchestration.models.ComponentDescriptor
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
 * Slick 3.5 store for component instances (`control_plane.component`). Cloned
 * from [[com.hilabs.lakehouse.control.service.TransformDefinitionRepository]]:
 * authoritative `descriptor` JSONB (full [[ComponentDescriptor]]) +
 * denormalized kind/layer columns, `ON CONFLICT DO UPDATE`, graceful in-memory
 * degrade.
 */
@Singleton
class ComponentRepository @Inject() (
    dbConfigProvider: DatabaseConfigProvider,
    dbProps: ControlPlaneDbProps
):
  private val log = LoggerFactory.getLogger(classOf[ComponentRepository])
  private val dbConfig = dbConfigProvider.get[JdbcProfile]
  import dbConfig.profile.api.*

  private val OpTimeout = 15.seconds
  private val memory = new ConcurrentHashMap[String, ComponentDescriptor]()
  @volatile private var dbUsable: Boolean = dbProps.url.isDefined

  private given GetResult[(String, Option[Timestamp])] =
    GetResult(r => (r.nextString(), r.nextTimestampOption()))

  ensureSchema()

  private def ensureSchema(): Unit =
    if dbUsable then
      run(
        sqlu"""CREATE TABLE IF NOT EXISTS component (
                 id                TEXT PRIMARY KEY,
                 type_id           TEXT NOT NULL,
                 kind              TEXT NOT NULL,
                 layer             TEXT,
                 label             TEXT,
                 capability        JSONB NOT NULL,
                 capability_mode   TEXT NOT NULL DEFAULT 'static',
                 capability_source TEXT,
                 job_id            TEXT,
                 container_name    TEXT,
                 spark_ui_url      TEXT,
                 descriptor        JSONB NOT NULL,
                 meta              JSONB NOT NULL DEFAULT '{}'::jsonb,
                 enabled           BOOLEAN NOT NULL DEFAULT TRUE,
                 created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
                 updated_at        TIMESTAMPTZ NOT NULL DEFAULT now())""".andThen(
          sqlu"""CREATE INDEX IF NOT EXISTS ix_component_kind ON component(kind)""".andThen(
            sqlu"""CREATE INDEX IF NOT EXISTS ix_component_layer ON component(layer)"""
          )
        ),
        "ensureSchema"
      ) match
        case Success(_) => log.info("component: schema ready")
        case Failure(e) => degrade("ensureSchema", e)

  // ---- public API -----------------------------------------------------------

  def list(kindOrNull: Option[String]): List[ComponentDescriptor] =
    if dbUsable then
      val base = "SELECT descriptor, updated_at FROM component WHERE 1 = 1"
      val kindClause = kindOrNull.filter(_.trim.nonEmpty)
      val action = kindClause match
        case Some(k) => sql"#$base AND kind = $k ORDER BY id"
        case None    => sql"#$base ORDER BY id"
      run(action.as[(String, Option[Timestamp])], "list") match
        case Success(rows) => rows.toList.flatMap((j, ts) => rowTo(j, ts))
        case Failure(e)    => degrade("list", e); fromMemory(kindOrNull)
    else fromMemory(kindOrNull)

  def listAll(): List[ComponentDescriptor] = list(None)

  def get(id: String): Option[ComponentDescriptor] =
    if dbUsable then
      run(sql"SELECT descriptor, updated_at FROM component WHERE id = $id"
        .as[(String, Option[Timestamp])], "get") match
        case Success(rows) => rows.headOption.flatMap((j, ts) => rowTo(j, ts))
        case Failure(e)    => degrade("get", e); Option(memory.get(id))
    else Option(memory.get(id))

  def isEmpty: Boolean =
    if dbUsable then
      run(sql"SELECT count(*) FROM component".as[Int], "count") match
        case Success(rows) => rows.headOption.forall(_ == 0)
        case Failure(e)    => degrade("count", e); memory.isEmpty
    else memory.isEmpty

  def upsert(c: ComponentDescriptor): ComponentDescriptor =
    val now = System.currentTimeMillis()
    val stamped = c.withUpdatedAt(Some(now))
    if dbUsable then
      val descriptorJson = Json.stringify(Json.toJson(c.withUpdatedAt(None)))
      val capabilityJson = Json.stringify(Json.toJson(c.capability))
      val metaJson = Json.stringify(Json.toJson(c.meta.getOrElse(Map.empty)))
      val enabled = c.enabled.getOrElse(true)
      val ts = new Timestamp(now)
      val action =
        sqlu"""INSERT INTO component
                 (id, type_id, kind, layer, label, capability, capability_mode, capability_source,
                  job_id, container_name, spark_ui_url, descriptor, meta, enabled, updated_at)
               VALUES (${c.id}, ${c.typeId}, ${c.kind}, ${c.layer.orNull}, ${c.label.orNull},
                  $capabilityJson::jsonb, ${c.mode}, ${c.capabilitySource.orNull},
                  ${c.jobId.orNull}, ${c.containerName.orNull}, ${c.sparkUiUrl.orNull},
                  $descriptorJson::jsonb, $metaJson::jsonb, $enabled, $ts)
               ON CONFLICT (id) DO UPDATE SET
                 type_id = EXCLUDED.type_id,
                 kind = EXCLUDED.kind,
                 layer = EXCLUDED.layer,
                 label = EXCLUDED.label,
                 capability = EXCLUDED.capability,
                 capability_mode = EXCLUDED.capability_mode,
                 capability_source = EXCLUDED.capability_source,
                 job_id = EXCLUDED.job_id,
                 container_name = EXCLUDED.container_name,
                 spark_ui_url = EXCLUDED.spark_ui_url,
                 descriptor = EXCLUDED.descriptor,
                 meta = EXCLUDED.meta,
                 enabled = EXCLUDED.enabled,
                 updated_at = now()"""
      run(action, "upsert") match
        case Success(_) => return stamped
        case Failure(e) => degrade("upsert", e)
    memory.put(c.id, stamped)
    stamped

  def delete(id: String): Unit =
    if dbUsable then
      run(sqlu"DELETE FROM component WHERE id = $id", "delete") match
        case Success(_) => ()
        case Failure(e) => degrade("delete", e)
    memory.remove(id): Unit

  // ---- helpers --------------------------------------------------------------

  private def rowTo(json: String, ts: Option[Timestamp]): Option[ComponentDescriptor] =
    deserialize(json).map(_.withUpdatedAt(ts.map(_.getTime)))

  private def deserialize(json: String): Option[ComponentDescriptor] =
    if json == null || json.isBlank then None
    else
      Try(Json.parse(json).as[ComponentDescriptor]) match
        case Success(d) => Some(d)
        case Failure(e) =>
          log.warn("component: stored JSON is unreadable, skipping: {}", e.toString); None

  private def fromMemory(kindOrNull: Option[String]): List[ComponentDescriptor] =
    memory.values().asScala.toList
      .filter(c => kindOrNull.forall(k => k.trim.isEmpty || c.kind == k))
      .sortBy(_.id)

  private def run[A](action: DBIO[A], op: String): Try[A] =
    Try(Await.result(dbConfig.db.run(action), OpTimeout))

  private def degrade(op: String, e: Throwable): Unit =
    if dbUsable then
      log.warn("component: control-plane DB {} failed ({}); falling back to in-memory store", op, e.toString)
      dbUsable = false

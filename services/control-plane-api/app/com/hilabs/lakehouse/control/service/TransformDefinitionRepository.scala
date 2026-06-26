package com.hilabs.lakehouse.control.service

import com.hilabs.lakehouse.control.config.ControlPlaneDbProps
import com.hilabs.lakehouse.control.models.TransformDefinition
import com.hilabs.lakehouse.control.models.JsonFormats.given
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
 * Slick 3.5 store for no-code transform definitions in
 * `control_plane.transform_definition`. Each row is keyed by `id`; the full
 * [[TransformDefinition]] is held in the `definition` JSONB column with
 * id/layer/target_table/enabled denormalized for cheap filtering.
 *
 * Degrades gracefully (1:1 with the Java repo): the control_plane DB may be
 * absent (blank URL) or the table may not exist yet. The schema is bootstrapped
 * best-effort on init; on any later DB failure we permanently fall back to an
 * in-process [[ConcurrentHashMap]] (per-process, lost on restart) instead of
 * 500-ing.
 */
@Singleton
class TransformDefinitionRepository @Inject() (
    dbConfigProvider: DatabaseConfigProvider,
    dbProps: ControlPlaneDbProps
):
  private val log = LoggerFactory.getLogger(classOf[TransformDefinitionRepository])
  private val dbConfig = dbConfigProvider.get[JdbcProfile]
  import dbConfig.profile.api.*

  private val OpTimeout = 15.seconds
  private val memory = new ConcurrentHashMap[String, TransformDefinition]()
  // DB is usable only when a control_plane URL is configured.
  @volatile private var dbUsable: Boolean = dbProps.url.isDefined

  private given GetResult[(String, Option[Timestamp])] =
    GetResult(r => (r.nextString(), r.nextTimestampOption()))

  ensureSchema()

  private def ensureSchema(): Unit =
    if dbUsable then
      run(
        sqlu"""CREATE TABLE IF NOT EXISTS transform_definition (
                 id           TEXT PRIMARY KEY,
                 layer        TEXT NOT NULL,
                 target_table TEXT NOT NULL,
                 definition   JSONB NOT NULL,
                 enabled      BOOLEAN NOT NULL DEFAULT TRUE,
                 created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
                 updated_at   TIMESTAMPTZ NOT NULL DEFAULT now())""".andThen(
          sqlu"""CREATE INDEX IF NOT EXISTS ix_transform_def_layer ON transform_definition(layer)"""
        ),
        "ensureSchema"
      ) match
        case Success(_) => log.info("transform_definition: schema ready")
        case Failure(e) => degrade("ensureSchema", e)

  // ---- public API -----------------------------------------------------------

  def list(layerOrNull: Option[String]): List[TransformDefinition] = query(layerOrNull, enabledOnly = false)
  def listEnabled(layerOrNull: Option[String]): List[TransformDefinition] = query(layerOrNull, enabledOnly = true)

  private def query(layerOrNull: Option[String], enabledOnly: Boolean): List[TransformDefinition] =
    if dbUsable then
      val base = "SELECT definition, updated_at FROM transform_definition WHERE 1 = 1"
      val layerClause = layerOrNull.filter(_.trim.nonEmpty)
      val action = (layerClause, enabledOnly) match
        case (Some(l), true)  => sql"#$base AND layer = $l AND enabled = TRUE ORDER BY id"
        case (Some(l), false) => sql"#$base AND layer = $l ORDER BY id"
        case (None, true)     => sql"#$base AND enabled = TRUE ORDER BY id"
        case (None, false)    => sql"#$base ORDER BY id"
      run(action.as[(String, Option[Timestamp])], "list") match
        case Success(rows) => rows.toList.flatMap((j, ts) => rowToDefinition(j, ts))
        case Failure(e)    => degrade("list", e); fromMemory(layerOrNull, enabledOnly)
    else fromMemory(layerOrNull, enabledOnly)

  def get(id: String): Option[TransformDefinition] =
    if dbUsable then
      run(sql"SELECT definition, updated_at FROM transform_definition WHERE id = $id"
        .as[(String, Option[Timestamp])], "get") match
        case Success(rows) => rows.headOption.flatMap((j, ts) => rowToDefinition(j, ts))
        case Failure(e)    => degrade("get", e); Option(memory.get(id))
    else Option(memory.get(id))

  def upsert(d: TransformDefinition): TransformDefinition =
    val now = System.currentTimeMillis()
    val stamped = d.withUpdatedAt(Some(now))
    if dbUsable then
      val json = Json.stringify(Json.toJson(d.withUpdatedAt(None)))
      val enabled = d.enabled.getOrElse(true)
      val ts = new Timestamp(now)
      val action =
        sqlu"""INSERT INTO transform_definition
                 (id, layer, target_table, definition, enabled, updated_at)
               VALUES (${d.id.orNull}, ${d.layer.orNull}, ${d.targetTable.orNull}, $json::jsonb, $enabled, $ts)
               ON CONFLICT (id) DO UPDATE SET
                 layer = EXCLUDED.layer,
                 target_table = EXCLUDED.target_table,
                 definition = EXCLUDED.definition,
                 enabled = EXCLUDED.enabled,
                 updated_at = now()"""
      run(action, "upsert") match
        case Success(_) => return stamped
        case Failure(e) => degrade("upsert", e)
    memory.put(d.id.getOrElse(""), stamped)
    stamped

  def delete(id: String): Unit =
    if dbUsable then
      run(sqlu"DELETE FROM transform_definition WHERE id = $id", "delete") match
        case Success(_) => ()
        case Failure(e) => degrade("delete", e)
    memory.remove(id): Unit

  // ---- helpers --------------------------------------------------------------

  private def rowToDefinition(json: String, ts: Option[Timestamp]): Option[TransformDefinition] =
    deserialize(json).map(_.withUpdatedAt(ts.map(_.getTime)))

  private def deserialize(json: String): Option[TransformDefinition] =
    if json == null || json.isBlank then None
    else
      Try(Json.parse(json).as[TransformDefinition]) match
        case Success(d) => Some(d)
        case Failure(e) =>
          log.warn("transform_definition: stored JSON is unreadable, skipping: {}", e.toString); None

  private def fromMemory(layerOrNull: Option[String], enabledOnly: Boolean): List[TransformDefinition] =
    memory.values().asScala.toList
      .filter(d => layerOrNull.forall(l => l.trim.isEmpty || d.layer.contains(l)))
      .filter(d => !enabledOnly || d.enabled.getOrElse(true))
      .sortBy(_.id.getOrElse(""))

  private def run[A](action: DBIO[A], op: String): Try[A] =
    Try(Await.result(dbConfig.db.run(action), OpTimeout))

  private def degrade(op: String, e: Throwable): Unit =
    if dbUsable then
      log.warn("transform_definition: control-plane DB {} failed ({}); " +
        "falling back to in-memory store for this process", op, e.toString)
      dbUsable = false

package com.hilabs.lakehouse.control.orchestration.service

import com.hilabs.lakehouse.control.config.ControlPlaneDbProps
import com.hilabs.lakehouse.control.orchestration.models.OrchestrationDefinition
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
 * Slick 3.5 store for named, versioned orchestration compositions
 * (`control_plane.orchestration_definition`) — modeled 1:1 on
 * [[com.hilabs.lakehouse.control.service.TransformDefinitionRepository]]:
 * authoritative `definition` JSONB + denormalized name/version/enabled columns,
 * `ON CONFLICT DO UPDATE`, graceful in-memory degrade.
 */
@Singleton
class OrchestrationDefinitionRepository @Inject() (
    dbConfigProvider: DatabaseConfigProvider,
    dbProps: ControlPlaneDbProps
):
  private val log = LoggerFactory.getLogger(classOf[OrchestrationDefinitionRepository])
  private val dbConfig = dbConfigProvider.get[JdbcProfile]
  import dbConfig.profile.api.*

  private val OpTimeout = 15.seconds
  private val memory = new ConcurrentHashMap[String, OrchestrationDefinition]()
  @volatile private var dbUsable: Boolean = dbProps.url.isDefined

  private given GetResult[(String, Option[Timestamp])] =
    GetResult(r => (r.nextString(), r.nextTimestampOption()))

  ensureSchema()

  private def ensureSchema(): Unit =
    if dbUsable then
      run(
        sqlu"""CREATE TABLE IF NOT EXISTS orchestration_definition (
                 id         TEXT PRIMARY KEY,
                 name       TEXT NOT NULL,
                 version    INT NOT NULL DEFAULT 1,
                 definition JSONB NOT NULL,
                 enabled    BOOLEAN NOT NULL DEFAULT FALSE,
                 created_by TEXT,
                 created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                 updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                 UNIQUE (name, version))""".andThen(
          sqlu"""CREATE INDEX IF NOT EXISTS ix_orch_def_enabled ON orchestration_definition(enabled)"""
        ),
        "ensureSchema"
      ) match
        case Success(_) => log.info("orchestration_definition: schema ready")
        case Failure(e) => degrade("ensureSchema", e)

  // ---- public API -----------------------------------------------------------

  def list(enabledOnly: Option[Boolean]): List[OrchestrationDefinition] =
    if dbUsable then
      val base = "SELECT definition, updated_at FROM orchestration_definition WHERE 1 = 1"
      val action = enabledOnly match
        case Some(true)  => sql"#$base AND enabled = TRUE ORDER BY id"
        case Some(false) => sql"#$base AND enabled = FALSE ORDER BY id"
        case None        => sql"#$base ORDER BY id"
      run(action.as[(String, Option[Timestamp])], "list") match
        case Success(rows) => rows.toList.flatMap((j, ts) => rowTo(j, ts))
        case Failure(e)    => degrade("list", e); fromMemory(enabledOnly)
    else fromMemory(enabledOnly)

  def listEnabled(): List[OrchestrationDefinition] = list(Some(true))

  def get(id: String): Option[OrchestrationDefinition] =
    if dbUsable then
      run(sql"SELECT definition, updated_at FROM orchestration_definition WHERE id = $id"
        .as[(String, Option[Timestamp])], "get") match
        case Success(rows) => rows.headOption.flatMap((j, ts) => rowTo(j, ts))
        case Failure(e)    => degrade("get", e); Option(memory.get(id))
    else Option(memory.get(id))

  def upsert(d: OrchestrationDefinition): OrchestrationDefinition =
    val now = System.currentTimeMillis()
    val stamped = d.withUpdatedAt(Some(now))
    if dbUsable then
      val json = Json.stringify(Json.toJson(d.withUpdatedAt(None)))
      val enabled = d.enabled.getOrElse(false)
      val ts = new Timestamp(now)
      val action =
        sqlu"""INSERT INTO orchestration_definition
                 (id, name, version, definition, enabled, created_by, updated_at)
               VALUES (${d.id.orNull}, ${d.name.orNull}, ${d.versionOrDefault}, $json::jsonb,
                  $enabled, ${d.createdBy.orNull}, $ts)
               ON CONFLICT (id) DO UPDATE SET
                 name = EXCLUDED.name,
                 version = EXCLUDED.version,
                 definition = EXCLUDED.definition,
                 enabled = EXCLUDED.enabled,
                 created_by = EXCLUDED.created_by,
                 updated_at = now()"""
      run(action, "upsert") match
        case Success(_) => return stamped
        case Failure(e) => degrade("upsert", e)
    memory.put(d.id.getOrElse(""), stamped)
    stamped

  def delete(id: String): Unit =
    if dbUsable then
      run(sqlu"DELETE FROM orchestration_definition WHERE id = $id", "delete") match
        case Success(_) => ()
        case Failure(e) => degrade("delete", e)
    memory.remove(id): Unit

  // ---- helpers --------------------------------------------------------------

  private def rowTo(json: String, ts: Option[Timestamp]): Option[OrchestrationDefinition] =
    deserialize(json).map(_.withUpdatedAt(ts.map(_.getTime)))

  private def deserialize(json: String): Option[OrchestrationDefinition] =
    if json == null || json.isBlank then None
    else
      Try(Json.parse(json).as[OrchestrationDefinition]) match
        case Success(d) => Some(d)
        case Failure(e) =>
          log.warn("orchestration_definition: stored JSON is unreadable, skipping: {}", e.toString); None

  private def fromMemory(enabledOnly: Option[Boolean]): List[OrchestrationDefinition] =
    memory.values().asScala.toList
      .filter(d => enabledOnly.forall(want => d.enabled.getOrElse(false) == want))
      .sortBy(_.id.getOrElse(""))

  private def run[A](action: DBIO[A], op: String): Try[A] =
    Try(Await.result(dbConfig.db.run(action), OpTimeout))

  private def degrade(op: String, e: Throwable): Unit =
    if dbUsable then
      log.warn("orchestration_definition: control-plane DB {} failed ({}); falling back to in-memory store",
        op, e.toString)
      dbUsable = false

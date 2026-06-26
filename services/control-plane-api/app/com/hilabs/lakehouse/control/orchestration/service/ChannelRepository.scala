package com.hilabs.lakehouse.control.orchestration.service

import com.hilabs.lakehouse.control.config.ControlPlaneDbProps
import com.hilabs.lakehouse.control.orchestration.models.Channel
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
 * Slick 3.5 store for typed channels (`control_plane.channel`). Cloned from
 * [[com.hilabs.lakehouse.control.service.TransformDefinitionRepository]]:
 * authoritative `descriptor` JSONB (full [[Channel]]) + denormalized
 * channel_type/topic_name/namespace/table_name columns, `ON CONFLICT DO
 * UPDATE`, graceful in-memory degrade.
 */
@Singleton
class ChannelRepository @Inject() (
    dbConfigProvider: DatabaseConfigProvider,
    dbProps: ControlPlaneDbProps
):
  private val log = LoggerFactory.getLogger(classOf[ChannelRepository])
  private val dbConfig = dbConfigProvider.get[JdbcProfile]
  import dbConfig.profile.api.*

  private val OpTimeout = 15.seconds
  private val memory = new ConcurrentHashMap[String, Channel]()
  @volatile private var dbUsable: Boolean = dbProps.url.isDefined

  private given GetResult[(String, Option[Timestamp])] =
    GetResult(r => (r.nextString(), r.nextTimestampOption()))

  ensureSchema()

  private def ensureSchema(): Unit =
    if dbUsable then
      run(
        sqlu"""CREATE TABLE IF NOT EXISTS channel (
                 id           TEXT PRIMARY KEY,
                 channel_type TEXT NOT NULL CHECK (channel_type IN ('KAFKA_TOPIC','ICEBERG_TABLE')),
                 topic_name   TEXT,
                 namespace    TEXT,
                 table_name   TEXT,
                 descriptor   JSONB NOT NULL,
                 meta         JSONB NOT NULL DEFAULT '{}'::jsonb,
                 enabled      BOOLEAN NOT NULL DEFAULT TRUE,
                 created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
                 updated_at   TIMESTAMPTZ NOT NULL DEFAULT now())""".andThen(
          sqlu"""CREATE INDEX IF NOT EXISTS ix_channel_type ON channel(channel_type)"""
        ),
        "ensureSchema"
      ) match
        case Success(_) => log.info("channel: schema ready")
        case Failure(e) => degrade("ensureSchema", e)

  // ---- public API -----------------------------------------------------------

  def list(typeOrNull: Option[String]): List[Channel] =
    if dbUsable then
      val base = "SELECT descriptor, updated_at FROM channel WHERE 1 = 1"
      val typeClause = typeOrNull.filter(_.trim.nonEmpty)
      val action = typeClause match
        case Some(t) => sql"#$base AND channel_type = $t ORDER BY id"
        case None    => sql"#$base ORDER BY id"
      run(action.as[(String, Option[Timestamp])], "list") match
        case Success(rows) => rows.toList.flatMap((j, ts) => rowTo(j, ts))
        case Failure(e)    => degrade("list", e); fromMemory(typeOrNull)
    else fromMemory(typeOrNull)

  def listAll(): List[Channel] = list(None)

  def get(id: String): Option[Channel] =
    if dbUsable then
      run(sql"SELECT descriptor, updated_at FROM channel WHERE id = $id"
        .as[(String, Option[Timestamp])], "get") match
        case Success(rows) => rows.headOption.flatMap((j, ts) => rowTo(j, ts))
        case Failure(e)    => degrade("get", e); Option(memory.get(id))
    else Option(memory.get(id))

  def isEmpty: Boolean =
    if dbUsable then
      run(sql"SELECT count(*) FROM channel".as[Int], "count") match
        case Success(rows) => rows.headOption.forall(_ == 0)
        case Failure(e)    => degrade("count", e); memory.isEmpty
    else memory.isEmpty

  def upsert(ch: Channel): Channel =
    val now = System.currentTimeMillis()
    val stamped = ch.withUpdatedAt(Some(now))
    if dbUsable then
      val descriptorJson = Json.stringify(Json.toJson(ch.withUpdatedAt(None)))
      val metaJson = Json.stringify(Json.toJson(ch.meta.getOrElse(Map.empty)))
      val enabled = ch.enabled.getOrElse(true)
      val ts = new Timestamp(now)
      val ns = ch.table.map(_.namespace).orNull
      val tbl = ch.table.map(_.name).orNull
      val action =
        sqlu"""INSERT INTO channel
                 (id, channel_type, topic_name, namespace, table_name, descriptor, meta, enabled, updated_at)
               VALUES (${ch.id}, ${ch.channelType}, ${ch.topicName.orNull}, $ns, $tbl,
                  $descriptorJson::jsonb, $metaJson::jsonb, $enabled, $ts)
               ON CONFLICT (id) DO UPDATE SET
                 channel_type = EXCLUDED.channel_type,
                 topic_name = EXCLUDED.topic_name,
                 namespace = EXCLUDED.namespace,
                 table_name = EXCLUDED.table_name,
                 descriptor = EXCLUDED.descriptor,
                 meta = EXCLUDED.meta,
                 enabled = EXCLUDED.enabled,
                 updated_at = now()"""
      run(action, "upsert") match
        case Success(_) => return stamped
        case Failure(e) => degrade("upsert", e)
    memory.put(ch.id, stamped)
    stamped

  def delete(id: String): Unit =
    if dbUsable then
      run(sqlu"DELETE FROM channel WHERE id = $id", "delete") match
        case Success(_) => ()
        case Failure(e) => degrade("delete", e)
    memory.remove(id): Unit

  // ---- helpers --------------------------------------------------------------

  private def rowTo(json: String, ts: Option[Timestamp]): Option[Channel] =
    deserialize(json).map(_.withUpdatedAt(ts.map(_.getTime)))

  private def deserialize(json: String): Option[Channel] =
    if json == null || json.isBlank then None
    else
      Try(Json.parse(json).as[Channel]) match
        case Success(d) => Some(d)
        case Failure(e) =>
          log.warn("channel: stored JSON is unreadable, skipping: {}", e.toString); None

  private def fromMemory(typeOrNull: Option[String]): List[Channel] =
    memory.values().asScala.toList
      .filter(ch => typeOrNull.forall(t => t.trim.isEmpty || ch.channelType == t))
      .sortBy(_.id)

  private def run[A](action: DBIO[A], op: String): Try[A] =
    Try(Await.result(dbConfig.db.run(action), OpTimeout))

  private def degrade(op: String, e: Throwable): Unit =
    if dbUsable then
      log.warn("channel: control-plane DB {} failed ({}); falling back to in-memory store", op, e.toString)
      dbUsable = false

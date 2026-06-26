package com.hilabs.lakehouse.control.orchestration.service

import com.hilabs.lakehouse.control.exception.{BadRequestException, NotFoundException}
import com.hilabs.lakehouse.control.orchestration.models.{Channel, ChannelType}
import jakarta.inject.{Inject, Singleton}
import org.slf4j.LoggerFactory

/** CRUD business layer for typed channels — Kafka topics + Iceberg tables (docs/04 §3). */
trait ChannelService:
  def list(channelType: Option[String]): List[Channel]
  def get(id: String): Channel
  def create(ch: Channel): Channel
  def update(id: String, ch: Channel): Channel
  def delete(id: String): Unit

@Singleton
class ChannelServiceImpl @Inject() (repo: ChannelRepository) extends ChannelService:
  private val log = LoggerFactory.getLogger(classOf[ChannelServiceImpl])

  override def list(channelType: Option[String]): List[Channel] = repo.list(channelType)

  override def get(id: String): Channel =
    repo.get(id).getOrElse(throw new NotFoundException(s"no channel with id '$id'"))

  override def create(ch: Channel): Channel = save(ch)

  override def update(id: String, ch: Channel): Channel =
    if ch == null then throw new BadRequestException("request body is required")
    save(ch.withId(id))

  override def delete(id: String): Unit =
    repo.delete(id)
    log.info("channel deleted: id={}", id)

  private def save(chRaw: Channel): Channel =
    if chRaw == null then throw new BadRequestException("request body is required")
    if chRaw.id == null || chRaw.id.isBlank then throw new BadRequestException("id is required")
    val ch = chRaw.copy(enabled = chRaw.enabled.orElse(Some(true)), updatedAt = None)
    ch.channelType match
      case ChannelType.KafkaTopic =>
        if ch.topicName.forall(_.isBlank) then
          throw new BadRequestException("KAFKA_TOPIC channel requires topicName")
      case ChannelType.IcebergTable =>
        if ch.table.isEmpty || ch.table.exists(t => t.namespace.isBlank || t.name.isBlank) then
          throw new BadRequestException("ICEBERG_TABLE channel requires table {namespace, name}")
      case other =>
        throw new BadRequestException(s"channelType must be KAFKA_TOPIC or ICEBERG_TABLE (got '$other')")
    val saved = repo.upsert(ch)
    log.info("channel saved: id={} type={} identity={}", saved.id, saved.channelType, saved.identity.getOrElse(""))
    saved

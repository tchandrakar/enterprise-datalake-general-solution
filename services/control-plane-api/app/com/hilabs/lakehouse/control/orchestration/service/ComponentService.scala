package com.hilabs.lakehouse.control.orchestration.service

import com.hilabs.lakehouse.control.config.JobsProps
import com.hilabs.lakehouse.control.exception.{BadRequestException, NotFoundException}
import com.hilabs.lakehouse.control.orchestration.models.{ChannelType, ComponentDescriptor}
import jakarta.inject.{Inject, Singleton}
import org.slf4j.LoggerFactory

/**
 * CRUD business layer for component instances (docs/04 §2.2). On write it runs
 * the per-component subset of R1–R7 + R12 (referential integrity against
 * registered channels/types, table-read/write match is structural, spark jobId
 * must resolve) so a hand-POSTed descriptor cannot persist an unconstructable
 * wiring. Full graph-level rules (R8/R11/R14...) run at orchestration validate.
 */
trait ComponentService:
  def list(kind: Option[String]): List[ComponentDescriptor]
  def get(id: String): ComponentDescriptor
  def create(c: ComponentDescriptor): ComponentDescriptor
  def update(id: String, c: ComponentDescriptor): ComponentDescriptor
  def delete(id: String): Unit

@Singleton
class ComponentServiceImpl @Inject() (
    repo: ComponentRepository,
    channels: ChannelRepository,
    componentTypes: ComponentTypeRepository,
    jobsProps: JobsProps
) extends ComponentService:

  private val log = LoggerFactory.getLogger(classOf[ComponentServiceImpl])
  private val jobIds: Set[String] = jobsProps.registry.map(_.id).toSet

  override def list(kind: Option[String]): List[ComponentDescriptor] = repo.list(kind)

  override def get(id: String): ComponentDescriptor =
    repo.get(id).getOrElse(throw new NotFoundException(s"no component with id '$id'"))

  override def create(c: ComponentDescriptor): ComponentDescriptor = save(c)

  override def update(id: String, c: ComponentDescriptor): ComponentDescriptor =
    if c == null then throw new BadRequestException("request body is required")
    save(c.withId(id))

  override def delete(id: String): Unit =
    repo.delete(id)
    log.info("component deleted: id={}", id)

  private def save(cRaw: ComponentDescriptor): ComponentDescriptor =
    if cRaw == null then throw new BadRequestException("request body is required")
    if cRaw.id == null || cRaw.id.isBlank then throw new BadRequestException("id is required")
    if cRaw.typeId == null || cRaw.typeId.isBlank then throw new BadRequestException("typeId is required")
    if cRaw.kind == null || cRaw.kind.isBlank then throw new BadRequestException("kind is required")
    val c = cRaw.copy(
      capabilityMode = cRaw.capabilityMode.filter(_.trim.nonEmpty).orElse(Some("static")),
      enabled = cRaw.enabled.orElse(Some(true)),
      updatedAt = None
    )
    validate(c)
    val saved = repo.upsert(c)
    log.info("component saved: id={} typeId={} kind={} emits={} writes={} reads={}",
      saved.id, saved.typeId, saved.kind, saved.capability.emitsTopics.size,
      saved.capability.writesTables.size, saved.capability.readsTables.size)
    saved

  /** Per-component R1 (referential), R12 (spark jobId), kind-vs-channel sanity. */
  private def validate(c: ComponentDescriptor): Unit =
    // R1: typeId resolves (only enforced when types are registered).
    val typeIds = componentTypes.list().map(_.id).toSet
    if typeIds.nonEmpty && !typeIds.contains(c.typeId) then
      throw new BadRequestException(s"[R1] typeId '${c.typeId}' does not resolve to a component_type")

    // For dynamic components the capability is resolved at derive time (R13) — skip identity checks.
    if c.mode != "dynamic" then
      val topicChannels = channels.listAll().collect {
        case ch if ch.channelType == ChannelType.KafkaTopic => ch.topicName.filter(_.trim.nonEmpty)
      }.flatten.toSet
      val tableChannels = channels.listAll().collect {
        case ch if ch.channelType == ChannelType.IcebergTable => ch.identity
      }.flatten.toSet

      c.capability.emitsTopics.filter(_.trim.nonEmpty).foreach { t =>
        if !topicChannels.contains(t) then
          throw new BadRequestException(s"[R1] emitsTopics '$t' has no registered KAFKA_TOPIC channel")
      }
      c.capability.consumesTopics.literal.filter(_.trim.nonEmpty).foreach { t =>
        if !topicChannels.contains(t) then
          throw new BadRequestException(s"[R1] consumesTopics literal '$t' has no registered KAFKA_TOPIC channel")
      }
      c.capability.readsTables.foreach { t =>
        val id = s"${t.namespace}.${t.name}"
        if !tableChannels.contains(id) then
          throw new BadRequestException(s"[R1/R6] readsTables '$id' has no registered ICEBERG_TABLE channel")
      }
      c.capability.writesTables.foreach { t =>
        val id = s"${t.namespace}.${t.name}"
        if !tableChannels.contains(id) then
          throw new BadRequestException(s"[R1/R7] writesTables '$id' has no registered ICEBERG_TABLE channel")
      }

    // R12: spark_* components must have a jobId in jobs.registry[].
    if c.kind == "spark_streaming" || c.kind == "spark_batch" then
      c.jobId.filter(_.trim.nonEmpty) match
        case Some(jobId) if !jobIds.contains(jobId) =>
          throw new BadRequestException(s"[R12] jobId '$jobId' is not in jobs.registry[]")
        case None =>
          throw new BadRequestException("[R12] spark components require a jobId for job control")
        case _ => ()

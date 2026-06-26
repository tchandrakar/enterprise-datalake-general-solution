package com.hilabs.lakehouse.control.orchestration.service

import com.hilabs.lakehouse.control.exception.{BadRequestException, NotFoundException}
import com.hilabs.lakehouse.control.orchestration.models.ComponentType
import jakarta.inject.{Inject, Singleton}
import org.slf4j.LoggerFactory

/** CRUD business layer for the pluggable component-type catalog (docs/04 §2.4). */
trait ComponentTypeService:
  def list(): List[ComponentType]
  def get(id: String): ComponentType
  def create(t: ComponentType): ComponentType
  def update(id: String, t: ComponentType): ComponentType
  def delete(id: String): Unit

@Singleton
class ComponentTypeServiceImpl @Inject() (repo: ComponentTypeRepository) extends ComponentTypeService:
  private val log = LoggerFactory.getLogger(classOf[ComponentTypeServiceImpl])

  override def list(): List[ComponentType] = repo.list()

  override def get(id: String): ComponentType =
    repo.get(id).getOrElse(throw new NotFoundException(s"no component_type with id '$id'"))

  override def create(t: ComponentType): ComponentType = save(t)

  override def update(id: String, t: ComponentType): ComponentType =
    if t == null then throw new BadRequestException("request body is required")
    save(t.withId(id))

  override def delete(id: String): Unit =
    repo.delete(id)
    log.info("component_type deleted: id={}", id)

  private def save(tRaw: ComponentType): ComponentType =
    if tRaw == null then throw new BadRequestException("request body is required")
    if tRaw.id == null || tRaw.id.isBlank then throw new BadRequestException("id is required")
    if tRaw.kind == null || tRaw.kind.isBlank then throw new BadRequestException("kind is required")
    val t = tRaw.copy(enabled = tRaw.enabled.orElse(Some(true)), updatedAt = None)
    val saved = repo.upsert(t)
    log.info("component_type saved: id={} kind={}", saved.id, saved.kind)
    saved

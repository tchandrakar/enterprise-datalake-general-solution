package com.hilabs.lakehouse.control.service

import com.hilabs.lakehouse.control.exception.BadRequestException
import com.hilabs.lakehouse.control.models.TopologyOverlay
import jakarta.inject.{Inject, Singleton}
import org.slf4j.LoggerFactory

/** Business layer for the "Customize DAG" overlay (was Java `TopologyCustomizationService`). */
trait TopologyCustomizationService:
  def get(): TopologyOverlay
  def save(overlay: TopologyOverlay): TopologyOverlay
  def reset(): Unit

@Singleton
class TopologyCustomizationServiceImpl @Inject() (repository: TopologyCustomizationRepository)
    extends TopologyCustomizationService:

  private val log = LoggerFactory.getLogger(classOf[TopologyCustomizationServiceImpl])

  override def get(): TopologyOverlay = repository.load()

  override def save(overlay: TopologyOverlay): TopologyOverlay =
    val normalized = normalize(overlay)
    validate(normalized)
    val saved = repository.save(normalized)
    log.info("topology overlay saved: addedNodes={} removedNodes={} renamed={} addedEdges={} removedEdges={}",
      saved.addedNodes.size, saved.removedNodeIds.size, saved.renamed.size,
      saved.addedEdges.size, saved.removedEdgeIds.size)
    saved

  override def reset(): Unit =
    repository.clear()
    log.info("topology overlay reset to default")

  // normalize is implicit (the model already uses non-null collections) — strip updatedAt.
  private def normalize(o: TopologyOverlay): TopologyOverlay =
    if o == null then TopologyOverlay.empty else o.withUpdatedAt(None)

  private def validate(o: TopologyOverlay): Unit =
    o.addedNodes.foreach { n =>
      if n == null || isBlank(n.id) then
        throw new BadRequestException("each added node requires a non-blank id")
    }
    o.addedEdges.foreach { e =>
      if e == null || isBlank(e.id) || isBlank(e.source) || isBlank(e.target) then
        throw new BadRequestException("each added edge requires id, source and target")
    }

  private def isBlank(s: String): Boolean = s == null || s.isBlank

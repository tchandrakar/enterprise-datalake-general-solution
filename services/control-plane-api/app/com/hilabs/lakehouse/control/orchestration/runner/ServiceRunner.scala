package com.hilabs.lakehouse.control.orchestration.runner

import com.hilabs.lakehouse.control.models.ReplayRequest
import com.hilabs.lakehouse.control.orchestration.models.ComponentDescriptor
import com.hilabs.lakehouse.control.service.IngestionService
import jakarta.inject.{Inject, Singleton}
import org.slf4j.LoggerFactory

import scala.concurrent.{ExecutionContext, Future}

/**
 * Runner for long-running / external `service`, `source` and `query` components
 * (producer-svc, the landing source, Trino). These are not Spark submissions and
 * have no Spark REST lifecycle; in the deployed runtime they are always-on
 * containers (docs/04 §6 note). "Start" is therefore a logical enable that is
 * recorded on the run step.
 *
 * The replay seam ([[IngestionService.replay]]) is held here as the documented
 * way a `service` component re-emits a dataset: a component whose `meta` carries
 * a `replayDatasetId` triggers a producer replay on start (claim-check trigger,
 * carrying an id, not data — docs/04 §1.1).
 */
@Singleton
class ServiceRunner @Inject() (ingestion: IngestionService)(using ec: ExecutionContext) extends ComponentRunner:

  private val log = LoggerFactory.getLogger(classOf[ServiceRunner])

  override def kinds: Set[String] = Set("service", "source", "query")

  override def start(component: ComponentDescriptor): Future[RunResult] =
    replayDatasetId(component) match
      case Some(datasetId) =>
        ingestion.replay(ReplayRequest(datasetId, None, None, None, None,
            Some("orchestration"), Some("orchestration")))
          .map(_ => RunResult(ok = true, None, s"replay triggered for $datasetId"))
          .recover { case e =>
            log.warn("ServiceRunner: replay for {} failed: {}", component.id, e.toString)
            RunResult(ok = false, None, s"replay failed: ${e.toString}")
          }
      case None =>
        log.info("ServiceRunner: {} ({}) enabled (always-on service, no submission)", component.id, component.kind)
        Future.successful(RunResult(ok = true, None, s"${component.kind} enabled"))

  override def stop(component: ComponentDescriptor): Future[RunResult] =
    log.info("ServiceRunner: {} ({}) stop is a no-op (always-on service)", component.id, component.kind)
    Future.successful(RunResult(ok = true, None, s"${component.kind} stop (no-op)"))

  private def replayDatasetId(component: ComponentDescriptor): Option[String] =
    component.meta.flatMap(_.get("replayDatasetId")).flatMap(_.asOpt[String]).filter(_.trim.nonEmpty)

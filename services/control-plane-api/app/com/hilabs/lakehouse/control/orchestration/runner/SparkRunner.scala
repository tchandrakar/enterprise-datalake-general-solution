package com.hilabs.lakehouse.control.orchestration.runner

import com.hilabs.lakehouse.control.models.JobAction
import com.hilabs.lakehouse.control.orchestration.models.ComponentDescriptor
import com.hilabs.lakehouse.control.service.JobService
import jakarta.inject.{Inject, Singleton}
import org.slf4j.LoggerFactory

import scala.concurrent.{ExecutionContext, Future}

/**
 * Runner for `spark_streaming` / `spark_batch` components. Delegates to the
 * existing, proven trigger seam: [[JobService.act]] ("start"/"stop") →
 * `SparkMasterClient` REST submit. This is the `JobService.doStart` `SPARK_*`
 * branch surfaced behind one runner (docs/04 §8.5), leaving `JobService`
 * itself untouched. The component's `jobId` must resolve in `jobs.registry[]`
 * (validated as R12 before dispatch).
 */
@Singleton
class SparkRunner @Inject() (jobService: JobService)(using ec: ExecutionContext) extends ComponentRunner:

  private val log = LoggerFactory.getLogger(classOf[SparkRunner])

  override def kinds: Set[String] = Set("spark_streaming", "spark_batch")

  override def start(component: ComponentDescriptor): Future[RunResult] =
    withJobId(component) { jobId =>
      jobService.act(jobId, JobAction.of("start", submittedBy = Some("orchestration")))
        .map(toResult)
        .recover { case e => RunResult(ok = false, None, s"start failed: ${e.toString}") }
    }

  override def stop(component: ComponentDescriptor): Future[RunResult] =
    withJobId(component) { jobId =>
      jobService.act(jobId, JobAction.of("stop", submittedBy = Some("orchestration")))
        .map(toResult)
        .recover { case e => RunResult(ok = false, None, s"stop failed: ${e.toString}") }
    }

  private def withJobId(component: ComponentDescriptor)(f: String => Future[RunResult]): Future[RunResult] =
    component.jobId.filter(_.trim.nonEmpty) match
      case Some(jobId) => f(jobId)
      case None =>
        log.warn("SparkRunner: component {} has no jobId; skipping", component.id)
        Future.successful(RunResult(ok = false, None, s"component ${component.id} has no jobId"))

  private def toResult(a: JobAction): RunResult =
    val status = a.resultStatus.getOrElse("UNKNOWN")
    // SUBMITTED / KILLED / PAUSED / NOT_RUNNING are non-failures; FAILED / UNSUPPORTED are.
    val ok = status != "FAILED" && status != "UNSUPPORTED"
    RunResult(ok, a.submissionId, a.message.getOrElse(status))

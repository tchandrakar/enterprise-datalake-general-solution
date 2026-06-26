package com.hilabs.lakehouse.control.orchestration.runner

import com.hilabs.lakehouse.control.orchestration.models.ComponentDescriptor

import scala.concurrent.Future

/**
 * The uniform-interface dispatch seam (docs/04 §6, generalizing hipr-api's
 * `DataLoaderFactory`). A runner knows how to start / stop ONE family of
 * components, keyed by component `kind`. Runners self-register into the Guice
 * multibinding `Map[String, ComponentRunner]` (see `Module.scala`), so adding a
 * new execution backend is one binding, never an edit to a central `switch`.
 */
trait ComponentRunner:

  /** The component kinds this runner handles (e.g. "spark_streaming", "service"). */
  def kinds: Set[String]

  /**
   * Start the component. Returns an optional submission/handle id (Spark REST
   * submissionId for spark_* kinds) to record on the run step + job_runs.
   */
  def start(component: ComponentDescriptor): Future[RunResult]

  /** Stop the component (best-effort; NOT_RUNNING is a success, not an error). */
  def stop(component: ComponentDescriptor): Future[RunResult]

/** Outcome of a runner dispatch — `ok` drives DONE vs FAILED on the run step. */
final case class RunResult(ok: Boolean, submissionId: Option[String], message: String)

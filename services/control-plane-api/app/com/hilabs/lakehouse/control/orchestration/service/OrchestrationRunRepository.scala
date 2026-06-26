package com.hilabs.lakehouse.control.orchestration.service

import com.hilabs.lakehouse.control.config.ControlPlaneDbProps
import com.hilabs.lakehouse.control.orchestration.models.{OrchestrationRun, OrchestrationRunStep, RunState, StepState}
import jakarta.inject.{Inject, Singleton}
import org.slf4j.LoggerFactory
import play.api.db.slick.DatabaseConfigProvider
import slick.jdbc.{GetResult, JdbcProfile}

import java.sql.Timestamp
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Success, Try}

/**
 * Slick 3.5 store for the run + run-step status plane
 * (`control_plane.orchestration_run` + `_step`). Same `ensureSchema/run/degrade`
 * shape as the other repos; the BIGSERIAL ids are read back via
 * `RETURNING id`, and the in-memory degrade mints monotonic ids from an
 * [[AtomicLong]] so callers always get a usable run/step id even with no DB.
 */
@Singleton
class OrchestrationRunRepository @Inject() (
    dbConfigProvider: DatabaseConfigProvider,
    dbProps: ControlPlaneDbProps
):
  private val log = LoggerFactory.getLogger(classOf[OrchestrationRunRepository])
  private val dbConfig = dbConfigProvider.get[JdbcProfile]
  import dbConfig.profile.api.*

  private val OpTimeout = 15.seconds
  @volatile private var dbUsable: Boolean = dbProps.url.isDefined

  // In-memory fallback (per-process).
  private val memRuns = new ConcurrentHashMap[Long, OrchestrationRun]()
  private val idSeq = new AtomicLong(0L)

  private given GetResult[Long] = GetResult(_.nextLong())

  ensureSchema()

  private def ensureSchema(): Unit =
    if dbUsable then
      run(
        sqlu"""CREATE TABLE IF NOT EXISTS orchestration_run (
                 id               BIGSERIAL PRIMARY KEY,
                 orchestration_id TEXT NOT NULL,
                 version          INT NOT NULL,
                 state            TEXT NOT NULL,
                 started_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
                 finished_at      TIMESTAMPTZ,
                 triggered_by     TEXT,
                 error            TEXT)""".andThen(
          sqlu"""CREATE INDEX IF NOT EXISTS ix_orch_run_orch
                   ON orchestration_run(orchestration_id, started_at DESC)""".andThen(
            sqlu"""CREATE TABLE IF NOT EXISTS orchestration_run_step (
                     id            BIGSERIAL PRIMARY KEY,
                     run_id        BIGINT NOT NULL REFERENCES orchestration_run(id),
                     component_id  TEXT NOT NULL,
                     ordinal       INT NOT NULL,
                     state         TEXT NOT NULL,
                     attempt       INT NOT NULL DEFAULT 1,
                     submission_id TEXT,
                     started_at    TIMESTAMPTZ,
                     finished_at   TIMESTAMPTZ,
                     error         TEXT)""".andThen(
              sqlu"""CREATE INDEX IF NOT EXISTS ix_orch_run_step_run
                       ON orchestration_run_step(run_id, ordinal)"""
            )
          )
        ),
        "ensureSchema"
      ) match
        case Success(_) => log.info("orchestration_run: schema ready")
        case Failure(e) => degrade("ensureSchema", e)

  // ---- public API -----------------------------------------------------------

  /** Open a run row; returns the generated run id. */
  def createRun(orchestrationId: String, version: Int, triggeredBy: Option[String]): Long =
    if dbUsable then
      val action =
        sql"""INSERT INTO orchestration_run (orchestration_id, version, state, triggered_by)
              VALUES ($orchestrationId, $version, ${RunState.Pending}, ${triggeredBy.orNull})
              RETURNING id""".as[Long]
      run(action, "createRun") match
        case Success(rows) if rows.nonEmpty => return rows.head
        case Success(_)                     => degrade("createRun", new RuntimeException("no id returned"))
        case Failure(e)                     => degrade("createRun", e)
    val id = idSeq.incrementAndGet()
    memRuns.put(id, OrchestrationRun(Some(id), orchestrationId, version, RunState.Pending,
      Some(Instant.now()), None, triggeredBy, None, List.empty))
    id

  /** Open a per-component step row; returns the generated step id. */
  def createStep(runId: Long, componentId: String, ordinal: Int): Long =
    if dbUsable then
      val action =
        sql"""INSERT INTO orchestration_run_step (run_id, component_id, ordinal, state, attempt)
              VALUES ($runId, $componentId, $ordinal, ${StepState.Pending}, 1)
              RETURNING id""".as[Long]
      run(action, "createStep") match
        case Success(rows) if rows.nonEmpty => return rows.head
        case Success(_)                     => degrade("createStep", new RuntimeException("no id returned"))
        case Failure(e)                     => degrade("createStep", e)
    val id = idSeq.incrementAndGet()
    memUpdateRun(runId)(r => r.copy(steps = r.steps :+
      OrchestrationRunStep(Some(id), Some(runId), componentId, ordinal, StepState.Pending, Some(1),
        None, None, None, None)))
    id

  def updateRunState(runId: Long, state: String, error: Option[String]): Unit =
    val terminal = state == RunState.Completed || state == RunState.Failed || state == RunState.Cancelled
    if dbUsable then
      val action =
        sqlu"""UPDATE orchestration_run SET state = $state, error = ${error.orNull},
                 finished_at = CASE WHEN $terminal THEN now() ELSE finished_at END
               WHERE id = $runId"""
      run(action, "updateRunState") match
        case Success(_) => return
        case Failure(e) => degrade("updateRunState", e)
    memUpdateRun(runId)(r => r.copy(state = state, error = error.orElse(r.error),
      finishedAt = if terminal then Some(Instant.now()) else r.finishedAt))

  def updateStepState(stepId: Long, state: String, submissionId: Option[String], error: Option[String]): Unit =
    val started = state == StepState.Started
    val terminal = state == StepState.Done || state == StepState.Failed || state == StepState.Skipped
    if dbUsable then
      val action =
        sqlu"""UPDATE orchestration_run_step
               SET state = $state,
                   submission_id = COALESCE(${submissionId.orNull}, submission_id),
                   error = COALESCE(${error.orNull}, error),
                   started_at = CASE WHEN $started THEN now() ELSE started_at END,
                   finished_at = CASE WHEN $terminal THEN now() ELSE finished_at END
               WHERE id = $stepId"""
      run(action, "updateStepState") match
        case Success(_) => return
        case Failure(e) => degrade("updateStepState", e)
    memUpdateStep(stepId)(s => s.copy(state = state,
      submissionId = submissionId.orElse(s.submissionId),
      error = error.orElse(s.error),
      startedAt = if started then Some(Instant.now()) else s.startedAt,
      finishedAt = if terminal then Some(Instant.now()) else s.finishedAt))

  /** Recent runs (newest first) for an orchestration, each with its steps. */
  def listRuns(orchestrationId: String, limit: Int): List[OrchestrationRun] =
    if dbUsable then
      val runAction =
        sql"""SELECT id, version, state, started_at, finished_at, triggered_by, error
              FROM orchestration_run WHERE orchestration_id = $orchestrationId
              ORDER BY started_at DESC LIMIT $limit"""
          .as[(Long, Int, String, Option[Timestamp], Option[Timestamp], Option[String], Option[String])]
      run(runAction, "listRuns") match
        case Success(rows) =>
          rows.toList.map { (id, version, state, started, finished, by, err) =>
            OrchestrationRun(Some(id), orchestrationId, version, state,
              started.map(_.toInstant), finished.map(_.toInstant), by, err, listSteps(id))
          }
        case Failure(e) => degrade("listRuns", e); fromMemory(orchestrationId, limit)
    else fromMemory(orchestrationId, limit)

  private def listSteps(runId: Long): List[OrchestrationRunStep] =
    val action =
      sql"""SELECT id, component_id, ordinal, state, attempt, submission_id, started_at, finished_at, error
            FROM orchestration_run_step WHERE run_id = $runId ORDER BY ordinal"""
        .as[(Long, String, Int, String, Int, Option[String], Option[Timestamp], Option[Timestamp], Option[String])]
    run(action, "listSteps") match
      case Success(rows) =>
        rows.toList.map { (id, comp, ord, state, attempt, sub, started, finished, err) =>
          OrchestrationRunStep(Some(id), Some(runId), comp, ord, state, Some(attempt), sub,
            started.map(_.toInstant), finished.map(_.toInstant), err)
        }
      case Failure(_) => List.empty

  // ---- in-memory helpers ----------------------------------------------------

  private def memUpdateRun(runId: Long)(f: OrchestrationRun => OrchestrationRun): Unit =
    Option(memRuns.get(runId)).foreach(r => memRuns.put(runId, f(r)))

  private def memUpdateStep(stepId: Long)(f: OrchestrationRunStep => OrchestrationRunStep): Unit =
    memRuns.values().asScala.find(_.steps.exists(_.id.contains(stepId))).foreach { r =>
      val updated = r.steps.map(s => if s.id.contains(stepId) then f(s) else s)
      memRuns.put(r.id.getOrElse(0L), r.copy(steps = updated))
    }

  private def fromMemory(orchestrationId: String, limit: Int): List[OrchestrationRun] =
    memRuns.values().asScala.toList
      .filter(_.orchestrationId == orchestrationId)
      .sortBy(r => -r.startedAt.map(_.toEpochMilli).getOrElse(0L))
      .take(limit)

  private def run[A](action: DBIO[A], op: String): Try[A] =
    Try(Await.result(dbConfig.db.run(action), OpTimeout))

  private def degrade(op: String, e: Throwable): Unit =
    if dbUsable then
      log.warn("orchestration_run: control-plane DB {} failed ({}); falling back to in-memory store", op, e.toString)
      dbUsable = false

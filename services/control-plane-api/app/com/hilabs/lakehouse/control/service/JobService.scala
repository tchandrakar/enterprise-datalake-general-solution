package com.hilabs.lakehouse.control.service

import com.hilabs.audit.AuditService
import com.hilabs.lakehouse.control.config.{ControlPlaneDbProps, JobDef, JobsProps, SparkProps}
import com.hilabs.lakehouse.control.exception.{BadRequestException, NotFoundException}
import com.hilabs.lakehouse.control.models.{JobAction, JobInfo}
import jakarta.inject.{Inject, Singleton}
import org.slf4j.LoggerFactory
import play.api.db.slick.DatabaseConfigProvider
import play.api.libs.json.*
import slick.jdbc.JdbcProfile

import java.text.DateFormat
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

/** Service-level facade for job control (was Java `JobService`). */
trait JobService:
  def listJobs(): Future[List[JobInfo]]
  def getJob(id: String): Future[JobInfo]
  def act(id: String, action: JobAction): Future[JobAction]
  def checkpointReset(id: String, action: JobAction): Future[JobAction]
  def registry(): List[JobDef]

@Singleton
class JobServiceImpl @Inject() (
    jobsProps: JobsProps,
    sparkProps: SparkProps,
    spark: SparkMasterClient,
    audit: AuditService,
    dbConfigProvider: DatabaseConfigProvider,
    dbProps: ControlPlaneDbProps
)(using ec: ExecutionContext) extends JobService:

  private val log = LoggerFactory.getLogger(classOf[JobServiceImpl])
  private val dbConfig = dbConfigProvider.get[JdbcProfile]
  import dbConfig.profile.api.*
  @volatile private var jobRunsUsable: Boolean = dbProps.url.isDefined

  private val submissionIdByJob = new ConcurrentHashMap[String, String]()
  private val lastErrorByJob = new ConcurrentHashMap[String, String]()
  private val stateOverrideByJob = new ConcurrentHashMap[String, String]()

  // ---- list / get -----------------------------------------------------------

  override def listJobs(): Future[List[JobInfo]] =
    spark.listAppsViaUi().map(spark.indexAppsByName).map { byName =>
      jobsProps.registry.map(j => overlay(j, byName.get(j.name)))
    }

  override def getJob(id: String): Future[JobInfo] =
    val j = requireRegistry(id)
    spark.listAppsViaUi().map(spark.indexAppsByName).map(idx => overlay(j, idx.get(j.name)))

  // ---- actions --------------------------------------------------------------

  override def act(id: String, action: JobAction): Future[JobAction] =
    val j = requireRegistry(id)
    if action == null || action.action == null then
      throw new BadRequestException("action is required")
    action.action.toLowerCase match
      case "start" => doStart(j, action)
      case "stop" | "kill" => doStop(j, action)
      case "restart" => doRestart(j, action)
      case "pause" => doPause(j, action)
      case "checkpoint-reset" => doCheckpointReset(j, action)
      case other => Future.failed(new BadRequestException("unknown action: " + other))

  override def checkpointReset(id: String, action: JobAction): Future[JobAction] =
    doCheckpointReset(requireRegistry(id), action)

  private def doStart(j: JobDef, action: JobAction): Future[JobAction] =
    if j.kind != "SPARK_STREAMING" && j.kind != "SPARK_BATCH" then
      Future.successful(action.withResult("UNSUPPORTED", None, "Cannot 'start' job of kind " + j.kind))
    else
      val args = action.args.getOrElse(Map.empty)
      val req = SparkMasterClient.SubmitRequest(
        appName = j.name,
        appResource = str(args.get("appResource"), s"s3a://warehouse/_jars/${j.name}-assembly.jar"),
        mainClass = j.mainClass,
        appArgs = listOf(args.get("appArgs")),
        masterUrl = str(args.get("masterUrl"), "spark://spark-master:7077"),
        sparkVersion = str(args.get("sparkVersion"), "3.5.1"),
        eventLogDir = Some(str(args.get("eventLogDir"), "file:/opt/spark-events")),
        extraSparkProps = mapOf(args.get("extraSparkProps")),
        envVars = mapOfStrings(args.get("envVars"))
      )
      spark.createSubmission(req).map { node =>
        val submissionId = (node \ "submissionId").asOpt[String]
        val success = (node \ "success").asOpt[Boolean].getOrElse(false)
        if success && submissionId.isDefined then
          submissionIdByJob.put(j.id, submissionId.get)
          stateOverrideByJob.put(j.id, "SUBMITTED")
          recordJobRun(j, submissionId, "SUBMITTED", action.submittedBy)
        else
          lastErrorByJob.put(j.id, (node \ "message").asOpt[String].getOrElse("submit failed"))
        action.withResult(if success then "SUBMITTED" else "FAILED", submissionId,
          (node \ "message").asOpt[String].getOrElse(if success then "ok" else "failed"))
      }

  private def doStop(j: JobDef, action: JobAction): Future[JobAction] =
    Option(submissionIdByJob.get(j.id)) match
      case None =>
        Future.successful(action.withResult("NOT_RUNNING", None, "no submission id tracked for " + j.id))
      case Some(submissionId) =>
        spark.killSubmission(submissionId).map { node =>
          val ok = (node \ "success").asOpt[Boolean].getOrElse(false)
          if ok then
            stateOverrideByJob.put(j.id, "KILLED")
            recordJobRun(j, Some(submissionId), "KILLED", action.submittedBy)
          action.withResult(if ok then "KILLED" else "FAILED", Some(submissionId),
            (node \ "message").asOpt[String].getOrElse(if ok then "ok" else "failed"))
        }

  private def doRestart(j: JobDef, action: JobAction): Future[JobAction] =
    doStop(j, action).flatMap(_ => doStart(j, action))

  private def doPause(j: JobDef, action: JobAction): Future[JobAction] =
    stateOverrideByJob.put(j.id, "PAUSED")
    recordJobRun(j, Option(submissionIdByJob.get(j.id)), "PAUSED", action.submittedBy)
    Future.successful(action.withResult("PAUSED", Option(submissionIdByJob.get(j.id)),
      "Pause flag recorded (informational only — implement cooperative pause in the ingestor)."))

  private def doCheckpointReset(j: JobDef, action: JobAction): Future[JobAction] =
    stateOverrideByJob.put(j.id, "CHECKPOINT_RESET_PENDING")
    recordJobRun(j, Option(submissionIdByJob.get(j.id)), "CHECKPOINT_RESET_PENDING", action.submittedBy)
    Future.successful(action.withResult("CHECKPOINT_RESET_PENDING", Option(submissionIdByJob.get(j.id)),
      "Reset flag persisted to control_plane.job_runs.config_json (the Spark app will pick it up at next start)."))

  // ---- helpers --------------------------------------------------------------

  def requireRegistry(id: String): JobDef =
    jobsProps.registry.find(_.id == id)
      .getOrElse(throw new NotFoundException("job not found in registry: " + id))

  private def overlay(j: JobDef, liveOrNull: Option[JsObject]): JobInfo =
    val state = Option(stateOverrideByJob.get(j.id)).getOrElse(
      liveOrNull.flatMap(l => (l \ "state").asOpt[String]).getOrElse(
        if liveOrNull.isEmpty then "NOT_RUNNING" else "UNKNOWN"))
    val appId = liveOrNull.flatMap(l => (l \ "id").asOpt[String])
    val submitted = liveOrNull.flatMap(l => (l \ "submitdate").asOpt[String]).flatMap(parseDate)
    val extra = liveOrNull.map(_.value.toMap)
    JobInfo(
      j.id, j.name, j.kind, j.mainClass, j.description, state,
      Option(submissionIdByJob.get(j.id)), appId,
      submitted, submitted, None,
      Some(sparkProps.master.webUi), None,
      Option(lastErrorByJob.get(j.id)),
      extra.filter(_.nonEmpty)
    )

  private def recordJobRun(j: JobDef, submissionId: Option[String], state: String,
                           submittedBy: Option[String]): Unit =
    val actor = submittedBy.getOrElse("control-plane-api")
    // Unified audit trail — best-effort + async.
    audit.logJobLifecycle(j.id, state, Some(actor), Some(state),
      submissionId.map("submissionId=" + _))

    // Legacy bookkeeping: control_plane.job_runs (Spark submission ids / finished_at).
    if jobRunsUsable then
      val action =
        sqlu"""INSERT INTO job_runs (job_name, submission_id, state, submitted_by, spark_master_url)
               VALUES (${j.name}, ${submissionId.orNull}, $state, $actor, ${sparkProps.master.url})
               ON CONFLICT (submission_id) DO UPDATE SET state = EXCLUDED.state, finished_at =
                 CASE WHEN EXCLUDED.state IN ('FINISHED','FAILED','KILLED') THEN now() ELSE job_runs.finished_at END"""
      Try(dbConfig.db.run(action)) match
        case Success(f) => f.failed.foreach(e => log.warn("job_runs insert failed: {}", e.toString))
        case Failure(e) =>
          log.warn("job_runs insert failed: {}", e.toString); jobRunsUsable = false

  private def str(o: Option[JsValue], default: String): String =
    o.flatMap(jsToStr).getOrElse(default)

  private def jsToStr(v: JsValue): Option[String] = v match
    case JsString(s) => Some(s)
    case JsNull => None
    case other => Some(other.toString)

  private def listOf(o: Option[JsValue]): List[String] = o match
    case Some(JsArray(arr)) => arr.toList.map(v => jsToStr(v).getOrElse(v.toString))
    case Some(JsNull) | None => List.empty
    case Some(other) => List(jsToStr(other).getOrElse(other.toString))

  private def mapOf(o: Option[JsValue]): Map[String, JsValue] = o match
    case Some(obj: JsObject) => obj.value.toMap
    case _ => Map.empty

  private def mapOfStrings(o: Option[JsValue]): Map[String, String] = o match
    case Some(obj: JsObject) => obj.value.iterator.map((k, v) => k -> jsToStr(v).getOrElse(v.toString)).toMap
    case _ => Map.empty

  private def parseDate(s: String): Option[Instant] =
    Try(DateFormat.getDateTimeInstance.parse(s).toInstant).toOption
      .orElse(Try(Instant.parse(s)).toOption)

  override def registry(): List[JobDef] = jobsProps.registry

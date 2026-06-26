package com.hilabs.lakehouse.control.orchestration.service

import com.hilabs.audit.AuditService
import com.hilabs.lakehouse.control.config.JobsProps
import com.hilabs.lakehouse.control.exception.{BadRequestException, NotFoundException}
import com.hilabs.lakehouse.control.models.Topology
import com.hilabs.lakehouse.control.orchestration.models.*
import com.hilabs.lakehouse.control.orchestration.runner.RunnerRegistry
import com.hilabs.lakehouse.control.service.TransformDefinitionRepository
import jakarta.inject.{Inject, Singleton}
import org.slf4j.LoggerFactory

import scala.concurrent.{ExecutionContext, Future}

/**
 * The orchestration business layer (docs/04 §4.2, §6). It:
 *   - resolves dynamic capabilities + derives the bipartite graph via [[GraphDeriver]];
 *   - validates R1–R15 via the pure [[OrchestrationValidator]] (BLOCK ⇒
 *     [[BadRequestException]] → 400; WARN ⇒ returned in `violations[]`);
 *   - serves the derived graph in the [[Topology]] envelope shape + `violations[]`;
 *   - runs/stops an orchestration in topological order, dispatching through the
 *     runner registry and recording the run/step lifecycle to
 *     orchestration_run(_step) + audit + job_runs.
 */
trait OrchestrationService:
  // CRUD
  def list(enabled: Option[Boolean]): List[OrchestrationDefinition]
  def listEnabled(): List[OrchestrationDefinition]
  def get(id: String): OrchestrationDefinition
  def create(d: OrchestrationDefinition): OrchestrationDefinition
  def update(id: String, d: OrchestrationDefinition): OrchestrationDefinition
  def delete(id: String): Unit
  // derive / validate / graph
  def graph(orchestrationId: Option[String]): GraphView
  def validate(orchestrationId: String): List[Violation]
  // run / stop / runs
  def run(id: String, triggeredBy: Option[String]): Future[OrchestrationRun]
  def stop(id: String, triggeredBy: Option[String]): Future[OrchestrationRun]
  def runs(id: String, limit: Int): List[OrchestrationRun]

@Singleton
class OrchestrationServiceImpl @Inject() (
    definitions: OrchestrationDefinitionRepository,
    components: ComponentRepository,
    channels: ChannelRepository,
    componentTypes: ComponentTypeRepository,
    transforms: TransformDefinitionRepository,
    runRepo: OrchestrationRunRepository,
    runners: RunnerRegistry,
    jobsProps: JobsProps,
    audit: AuditService
)(using ec: ExecutionContext) extends OrchestrationService:

  private val log = LoggerFactory.getLogger(classOf[OrchestrationServiceImpl])
  private val jobIds: Set[String] = jobsProps.registry.map(_.id).toSet

  // ===========================================================================
  //  CRUD
  // ===========================================================================

  override def list(enabled: Option[Boolean]): List[OrchestrationDefinition] = definitions.list(enabled)
  override def listEnabled(): List[OrchestrationDefinition] = definitions.listEnabled()

  override def get(id: String): OrchestrationDefinition =
    definitions.get(id).getOrElse(throw new NotFoundException(s"no orchestration with id '$id'"))

  override def create(d: OrchestrationDefinition): OrchestrationDefinition = save(d)

  override def update(id: String, d: OrchestrationDefinition): OrchestrationDefinition =
    if d == null then throw new BadRequestException("request body is required")
    save(d.withId(id))

  override def delete(id: String): Unit =
    definitions.delete(id)
    log.info("orchestration deleted: id={}", id)

  private def save(dRaw: OrchestrationDefinition): OrchestrationDefinition =
    if dRaw == null then throw new BadRequestException("request body is required")
    val d = dRaw.copy(
      enabled = dRaw.enabled.orElse(Some(false)),
      version = dRaw.version.orElse(Some(1)),
      updatedAt = None
    )
    if d.id.forall(_.isBlank) then throw new BadRequestException("id is required")
    if d.name.forall(_.isBlank) then throw new BadRequestException("name is required")
    if d.componentIds.isEmpty then throw new BadRequestException("at least one componentId is required")
    val violations = validateComposition(d)
    val blocks = violations.filter(_.level == ViolationLevel.Block)
    if blocks.nonEmpty then throw new BadRequestException(formatBlocks(blocks))
    val saved = definitions.upsert(d)
    log.info("orchestration saved: id={} name={} components={} enabled={} warnings={}",
      saved.id.getOrElse(""), saved.name.getOrElse(""), saved.componentIds.size,
      saved.isEnabled, violations.count(_.level == ViolationLevel.Warn))
    saved

  // ===========================================================================
  //  Derivation + graph (§4.1, §6)
  // ===========================================================================

  /** Resolve dynamic capabilities, then derive over the selected component set. */
  private def deriveFor(componentSet: List[ComponentDescriptor]): GraphDeriver.Derivation =
    val enabledDefs = transforms.listEnabled(None)
    val resolved = componentSet.map(c => GraphDeriver.resolveDynamic(c, enabledDefs))
    GraphDeriver.derive(resolved, channels.listAll())

  /** Components selected by an orchestration id (or ALL when None). */
  private def selectComponents(orchestrationId: Option[String]): List[ComponentDescriptor] =
    orchestrationId.filter(_.trim.nonEmpty) match
      case Some(id) =>
        val byId = components.listAll().map(c => c.id -> c).toMap
        get(id).componentIds.flatMap(byId.get)
      case None => components.listAll()

  private def validatorContext(orch: Option[OrchestrationDefinition]): OrchestrationValidator.Context =
    OrchestrationValidator.Context(componentTypes.list().map(_.id).toSet, jobIds, orch)

  override def graph(orchestrationId: Option[String]): GraphView =
    val orch = orchestrationId.flatMap(definitions.get)
    val derivation = deriveFor(selectComponents(orchestrationId))
    val violations = OrchestrationValidator.validate(derivation, validatorContext(orch))

    val componentNodes = derivation.components.map(componentToNode)
    val channelNodes = derivation.channels.map(channelToNode)
    val edgeViews = derivation.edges.zipWithIndex.map { (e, i) =>
      Topology.TopologyEdge(Some(s"e.${e.sourceId}.${e.targetId}.$i"), e.sourceId, e.targetId, None)
    }

    GraphView(
      version = Some("derived"),
      name = orch.flatMap(_.name).orElse(Some("derived-graph")),
      description = Some("Derived bipartite graph (components + channels); edges computed from capabilities."),
      layers = derivation.components.flatMap(_.layer).distinct,
      nodes = componentNodes ++ channelNodes,
      edges = edgeViews,
      violations = violations
    )

  // ===========================================================================
  //  Validation — R1..R15 (§4.2, delegated to the pure OrchestrationValidator)
  // ===========================================================================

  override def validate(orchestrationId: String): List[Violation] =
    validateComposition(get(orchestrationId))

  private def validateComposition(d: OrchestrationDefinition): List[Violation] =
    val byId = components.listAll().map(c => c.id -> c).toMap
    val refViolations = d.componentIds.filterNot(byId.contains).map(id =>
      Violation("R1", ViolationLevel.Block, s"componentId '$id' does not resolve to a component", Some(id), None))
    val derivation = deriveFor(d.componentIds.flatMap(byId.get))
    refViolations ++ OrchestrationValidator.validate(derivation, validatorContext(Some(d)))

  // ===========================================================================
  //  Run / stop / runs (§6 trigger)
  // ===========================================================================

  override def run(id: String, triggeredBy: Option[String]): Future[OrchestrationRun] =
    val d = get(id)
    val derivation = deriveFor(selectComponents(Some(id)))
    assertNoBlocks(d, derivation)

    val ordered = OrchestrationValidator.topoSort(derivation.components.map(_.id), derivation.componentEdges)
      .flatMap(cid => derivation.components.find(_.id == cid))
    val runId = openRun(id, d, triggeredBy, "RUN")
    dispatchSequential(runId, id, ordered, triggeredBy, start = true)
      .map(allOk => closeRun(id, d, runId, triggeredBy, "RUN",
        if allOk then RunState.Completed else RunState.Failed,
        if allOk then None else Some("one or more steps failed")))

  override def stop(id: String, triggeredBy: Option[String]): Future[OrchestrationRun] =
    val d = get(id)
    val derivation = deriveFor(selectComponents(Some(id)))
    // Stop in reverse dependency order (consumers before producers).
    val ordered = OrchestrationValidator.topoSort(derivation.components.map(_.id), derivation.componentEdges)
      .reverse.flatMap(cid => derivation.components.find(_.id == cid))
    val runId = openRun(id, d, triggeredBy, "STOP")
    dispatchSequential(runId, id, ordered, triggeredBy, start = false)
      .map(allOk => closeRun(id, d, runId, triggeredBy, "STOP",
        if allOk then RunState.Cancelled else RunState.Failed, None))

  override def runs(id: String, limit: Int): List[OrchestrationRun] =
    get(id) // 404 if unknown
    runRepo.listRuns(id, if limit <= 0 then 50 else limit)

  private def assertNoBlocks(d: OrchestrationDefinition, derivation: GraphDeriver.Derivation): Unit =
    val blocks = OrchestrationValidator.validate(derivation, validatorContext(Some(d)))
      .filter(_.level == ViolationLevel.Block)
    if blocks.nonEmpty then throw new BadRequestException(formatBlocks(blocks))

  private def openRun(id: String, d: OrchestrationDefinition, by: Option[String], action: String): Long =
    val runId = runRepo.createRun(id, d.versionOrDefault, by)
    runRepo.updateRunState(runId, RunState.Running, None)
    audit.logJobLifecycle(s"orchestration:$id", action, by, Some(RunState.Running), Some(s"runId=$runId"))
    runId

  private def closeRun(id: String, d: OrchestrationDefinition, runId: Long, by: Option[String],
                       action: String, finalState: String, error: Option[String]): OrchestrationRun =
    runRepo.updateRunState(runId, finalState, error)
    audit.logJobLifecycle(s"orchestration:$id", action, by, Some(finalState), Some(s"runId=$runId"))
    runRepo.listRuns(id, 50).find(_.id.contains(runId))
      .getOrElse(OrchestrationRun(Some(runId), id, d.versionOrDefault, finalState, None, None, by, error, Nil))

  /**
   * Dispatch components one at a time in dependency order, opening + closing a
   * run step per component and recording lifecycle to orchestration_run_step +
   * audit (and, inside SparkRunner→JobService, to job_runs). Returns whether
   * every dispatched step succeeded; a missing runner is SKIPPED, not a failure.
   */
  private def dispatchSequential(runId: Long, orchId: String, ordered: List[ComponentDescriptor],
                                 triggeredBy: Option[String], start: Boolean): Future[Boolean] =
    ordered.zipWithIndex.foldLeft(Future.successful(true)) { case (accF, (component, ordinal)) =>
      accF.flatMap { okSoFar =>
        val stepId = runRepo.createStep(runId, component.id, ordinal)
        runRepo.updateStepState(stepId, StepState.Started, None, None)
        runners.forKind(component.kind) match
          case None =>
            val msg = s"no runner registered for kind '${component.kind}'"
            runRepo.updateStepState(stepId, StepState.Skipped, None, Some(msg))
            log.warn("orchestration {} step {}: {}", orchId, component.id, msg)
            Future.successful(okSoFar)
          case Some(runner) =>
            val dispatch = if start then runner.start(component) else runner.stop(component)
            dispatch.map { result =>
              val stepState = if result.ok then StepState.Done else StepState.Failed
              runRepo.updateStepState(stepId, stepState, result.submissionId,
                if result.ok then None else Some(result.message))
              audit.logJobLifecycle(s"orchestration:$orchId:${component.id}",
                if start then "START" else "STOP", triggeredBy, Some(stepState), Some(result.message))
              okSoFar && result.ok
            }.recover { case e =>
              runRepo.updateStepState(stepId, StepState.Failed, None, Some(e.toString))
              log.warn("orchestration {} step {} dispatch failed: {}", orchId, component.id, e.toString)
              false
            }
      }
    }

  // ===========================================================================
  //  Graph node projection (channels + components → TopologyNode envelope)
  // ===========================================================================

  private def componentToNode(c: ComponentDescriptor): Topology.TopologyNode =
    Topology.TopologyNode(
      id = c.id, label = c.label, kind = Some(c.kind), layer = c.layer, icon = c.icon,
      jobId = c.jobId, `type` = Some(c.typeId), containerName = c.containerName,
      sparkUiUrl = c.sparkUiUrl, topic = None, table = None, datasets = None, meta = c.meta)

  private def channelToNode(ch: Channel): Topology.TopologyNode =
    val (kind, layer, icon) = ch.channelType match
      case ChannelType.KafkaTopic   => ("topic", "kafka", "kafka")
      case ChannelType.IcebergTable => ("table", ch.table.map(_.namespace).getOrElse("table"), "iceberg")
      case _                        => ("channel", "channel", "channel")
    Topology.TopologyNode(
      id = ch.id, label = ch.identity, kind = Some(kind), layer = Some(layer), icon = Some(icon),
      jobId = None, `type` = Some(ch.channelType), containerName = None, sparkUiUrl = None,
      topic = ch.topicName, table = ch.table, datasets = None, meta = ch.meta)

  private def formatBlocks(blocks: List[Violation]): String =
    "orchestration validation failed: " + blocks.map(b => s"[${b.rule}] ${b.message}").mkString("; ")

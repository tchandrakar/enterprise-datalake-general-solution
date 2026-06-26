package com.hilabs.lakehouse.control.orchestration.models

import com.hilabs.lakehouse.control.models.Topology
import play.api.libs.json.JsValue

import java.time.Instant

/**
 * Shared vocabulary for the generic, pluggable orchestration model (docs/04
 * §2–§5). These case classes are the single definition the REST API, the
 * `GraphDeriver`/validator, and any future execution engine all depend on —
 * mirroring how `dr-common` factored `ReportType`/`Kafka*Payload` out of
 * hipr-api.
 *
 * Conventions match `models.scala`: camelCase field names are the wire contract;
 * `Option` fields are `@JsonInclude(NON_NULL)` (omitted from JSON when `None`,
 * pruned by the formats in [[OrchestrationJsonFormats]]). `TableRef` is reused
 * from [[Topology.TableRef]] so capability/channel table identities serialize
 * identically to the static topology.
 */

// ===========================================================================
//  §2.1 — the capability quad
// ===========================================================================

/** A literal topic list plus an optional Kafka subscribe-pattern (e.g. "ingest.events.*"). */
final case class ConsumeSpec(
    literal: List[String],
    pattern: Option[String]
):
  def isEmpty: Boolean = literal.isEmpty && pattern.isEmpty

object ConsumeSpec:
  val empty: ConsumeSpec = ConsumeSpec(List.empty, None)

/**
 * What a component emits / consumes / reads / writes — the AUTHORITATIVE source
 * of truth from which ports and edges are derived (§2.3, §4.1). An empty
 * `emitsTopics` ⇒ zero KAFKA-OUT ports (the structural Kafka invariant, R3).
 */
final case class Capability(
    emitsTopics: List[String],
    consumesTopics: ConsumeSpec,
    readsTables: List[Topology.TableRef],
    writesTables: List[Topology.TableRef]
)

object Capability:
  val empty: Capability = Capability(List.empty, ConsumeSpec.empty, List.empty, List.empty)

// ===========================================================================
//  §2.3 — ports (the derived, typed connection points)
// ===========================================================================

/** Port direction. */
enum PortDirection:
  case IN, OUT

/** The transport a port speaks; an OUT may only connect to an IN of the same kind (R5). */
enum PortDataKind:
  case KAFKA, TABLE

/**
 * A typed connection point derived from one capability field (§2.3).
 * `identity` is the topic name (KAFKA) or "ns.name" (TABLE); `pattern=true`
 * marks a KAFKA-IN port synthesized from `consumesTopics.pattern`.
 */
final case class Port(
    ownerId: String,
    direction: PortDirection,
    dataKind: PortDataKind,
    identity: String,
    pattern: Boolean
)

// ===========================================================================
//  §2.4 — component-type catalog (the pluggable palette)
// ===========================================================================

/** Which quad fields a type may declare — the validator's slot rules read this. */
final case class CapabilitySlots(
    canEmit: Boolean,
    canConsume: Boolean,
    canRead: Boolean,
    canWrite: Boolean
)

object CapabilitySlots:
  val all: CapabilitySlots = CapabilitySlots(true, true, true, true)

/** One settings-form field (reuses the UI FIELD.TEXT/NUMBER/SELECT vocabulary). */
final case class FieldDescriptor(
    name: String,
    label: Option[String],
    `type`: String, // TEXT | NUMBER | SELECT | ...
    required: Option[Boolean],
    options: Option[List[String]],
    default: Option[JsValue]
)

/**
 * A reusable template an enterprise registers once (§2.4) — the runtime
 * replacement for the three lockstep UI files (NODE_PALETTE / NODE_TYPE_CONFIG /
 * nodeTypes). The palette, validator slot-rules, settings form and drilldown
 * tabs all read from this.
 */
final case class ComponentType(
    id: String,
    kind: String,
    defaultLayer: Option[String],
    label: Option[String],
    icon: Option[String],
    capabilitySlots: CapabilitySlots,
    settingsSchema: List[FieldDescriptor],
    drilldownTabs: List[String],
    enabled: Option[Boolean],
    updatedAt: Option[Long]
):
  def withUpdatedAt(ts: Option[Long]): ComponentType = copy(updatedAt = ts)
  def withId(newId: String): ComponentType = copy(id = newId)

// ===========================================================================
//  §2.2 — the full component descriptor (an instance of a type)
// ===========================================================================

/**
 * A component instance (§2.2). It declares a typed [[Capability]] and nothing
 * else about wiring — its ports, legal edges, and place in the DAG are derived.
 */
final case class ComponentDescriptor(
    id: String,
    typeId: String,
    kind: String,
    layer: Option[String],
    label: Option[String],
    icon: Option[String],
    capability: Capability,
    /** "static" (declared) | "dynamic" (resolved at derive time). */
    capabilityMode: Option[String],
    /** e.g. "transform_definition" for config-transformer. */
    capabilitySource: Option[String],
    jobId: Option[String],
    containerName: Option[String],
    sparkUiUrl: Option[String],
    meta: Option[Map[String, JsValue]],
    enabled: Option[Boolean],
    updatedAt: Option[Long]
):
  def withUpdatedAt(ts: Option[Long]): ComponentDescriptor = copy(updatedAt = ts)
  def withId(newId: String): ComponentDescriptor = copy(id = newId)
  def mode: String = capabilityMode.filter(_.trim.nonEmpty).getOrElse("static")
  def isEnabled: Boolean = enabled.getOrElse(true)

// ===========================================================================
//  §3 — channels (Kafka topics + Iceberg tables as typed channels)
// ===========================================================================

/** Channel transport family. */
object ChannelType:
  val KafkaTopic = "KAFKA_TOPIC"
  val IcebergTable = "ICEBERG_TABLE"

/**
 * A first-class channel vertex (§3): the bipartite graph routes a component to
 * another component ONLY through a channel. It is the referential anchor for
 * capability validation (R1).
 */
final case class Channel(
    id: String,
    /** KAFKA_TOPIC | ICEBERG_TABLE. */
    channelType: String,
    topicName: Option[String],
    table: Option[Topology.TableRef],
    meta: Option[Map[String, JsValue]],
    enabled: Option[Boolean],
    updatedAt: Option[Long]
):
  def withUpdatedAt(ts: Option[Long]): Channel = copy(updatedAt = ts)
  def withId(newId: String): Channel = copy(id = newId)
  def isEnabled: Boolean = enabled.getOrElse(true)

  /** Identity used for port matching: topic name, or "ns.name". */
  def identity: Option[String] = channelType match
    case ChannelType.KafkaTopic   => topicName.filter(_.trim.nonEmpty)
    case ChannelType.IcebergTable => table.map(t => s"${t.namespace}.${t.name}")
    case _                        => None

// ===========================================================================
//  §5 (D) — named, versioned orchestration compositions
// ===========================================================================

/**
 * A named, versioned composition over a set of components (§5 D) — modeled 1:1
 * on `transform_definition`. `enabled` toggles deploy/undeploy in place.
 */
final case class OrchestrationDefinition(
    id: Option[String],
    name: Option[String],
    version: Option[Int],
    componentIds: List[String],
    /** Optional ordered lanes for the (toggleable) R10 layer-order rule. */
    layerOrder: List[String],
    schedule: Option[String],
    enabled: Option[Boolean],
    createdBy: Option[String],
    updatedAt: Option[Long]
):
  def withUpdatedAt(ts: Option[Long]): OrchestrationDefinition = copy(updatedAt = ts)
  def withId(newId: String): OrchestrationDefinition = copy(id = Some(newId))
  def versionOrDefault: Int = version.getOrElse(1)
  def isEnabled: Boolean = enabled.getOrElse(false)

// ===========================================================================
//  §4.2 — validation violations (returned in the graph + validate envelopes)
// ===========================================================================

/** Violation severity. BLOCK ⇒ 400 / disable Save; WARN ⇒ surface but allow. */
object ViolationLevel:
  val Block = "BLOCK"
  val Warn = "WARN"

/** One structured rule violation (§4.2). `nodeId`/`detail` locate the offence. */
final case class Violation(
    rule: String, // R1 .. R15
    level: String, // BLOCK | WARN
    message: String,
    nodeId: Option[String],
    detail: Option[String]
)

// ===========================================================================
//  Derived-graph envelope (§6 — same shape as GET /api/v1/pipeline/topology + violations[])
// ===========================================================================

/** The derived graph returned by GET /api/v1/orchestration/graph (§6). */
final case class GraphView(
    version: Option[String],
    name: Option[String],
    description: Option[String],
    layers: List[String],
    nodes: List[Topology.TopologyNode],
    edges: List[Topology.TopologyEdge],
    violations: List[Violation]
)

// ===========================================================================
//  §5 (E)+(F) — run + run-step status plane
// ===========================================================================

/** Lifecycle states (kept as String constants to match the DB CHECK-free columns). */
object RunState:
  val Pending = "PENDING"
  val Running = "RUNNING"
  val Completed = "COMPLETED"
  val Failed = "FAILED"
  val Cancelled = "CANCELLED"

object StepState:
  val Pending = "PENDING"
  val Started = "STARTED"
  val Done = "DONE"
  val Failed = "FAILED"
  val Skipped = "SKIPPED"

/** One per-component execution row (§5 F). */
final case class OrchestrationRunStep(
    id: Option[Long],
    runId: Option[Long],
    componentId: String,
    ordinal: Int,
    state: String,
    attempt: Option[Int],
    submissionId: Option[String],
    startedAt: Option[Instant],
    finishedAt: Option[Instant],
    error: Option[String]
)

/** One orchestration execution (§5 E) + its steps. */
final case class OrchestrationRun(
    id: Option[Long],
    orchestrationId: String,
    version: Int,
    state: String,
    startedAt: Option[Instant],
    finishedAt: Option[Instant],
    triggeredBy: Option[String],
    error: Option[String],
    steps: List[OrchestrationRunStep]
)

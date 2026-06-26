package com.hilabs.lakehouse.control.orchestration.service

import com.hilabs.lakehouse.control.models.{TransformDefinition, Topology}
import com.hilabs.lakehouse.control.orchestration.models.*

/**
 * The pure derivation core (docs/04 §4.1). It compiles capabilities → typed
 * ports → derived edges as a function of declared capabilities and registered
 * channels. NO edge is ever stored: an edge exists IFF a capability relation
 * holds, so the stored model cannot encode an invalid wiring.
 *
 * The structural Kafka invariant (R3/R4) lives here by CONSTRUCTION: a component
 * with empty `emitsTopics` produces zero KAFKA-OUT ports (`compileToPorts`), so
 * an edge feeding a topic from a non-emitter is unconstructable — it simply
 * never appears in `derive`.
 */
object GraphDeriver:

  /** One bipartite leg: a component port and the channel it bridges to. */
  final case class DerivedEdge(sourceId: String, channelId: String, targetId: String, dataKind: PortDataKind)

  /** A node-projection edge c1 ⤳ c2 (component-to-component, used by R8/R10/R14). */
  final case class ComponentEdge(source: String, target: String, via: String)

  /** Result of a full derivation over (components, channels). */
  final case class Derivation(
      components: List[ComponentDescriptor],
      channels: List[Channel],
      ports: List[Port],
      edges: List[DerivedEdge],
      componentEdges: List[ComponentEdge]
  )

  // ---- §2.3 port compilation ------------------------------------------------

  /** Compile a component's resolved capability quad to typed ports (§2.3). */
  def compileToPorts(c: ComponentDescriptor): List[Port] =
    val cap = c.capability
    val emits = cap.emitsTopics.filter(_.trim.nonEmpty)
      .map(t => Port(c.id, PortDirection.OUT, PortDataKind.KAFKA, t, pattern = false))
    val writes = cap.writesTables
      .map(t => Port(c.id, PortDirection.OUT, PortDataKind.TABLE, tableId(t), pattern = false))
    val consumesLiteral = cap.consumesTopics.literal.filter(_.trim.nonEmpty)
      .map(t => Port(c.id, PortDirection.IN, PortDataKind.KAFKA, t, pattern = false))
    val consumesPattern = cap.consumesTopics.pattern.filter(_.trim.nonEmpty).toList
      .map(p => Port(c.id, PortDirection.IN, PortDataKind.KAFKA, p, pattern = true))
    val reads = cap.readsTables
      .map(t => Port(c.id, PortDirection.IN, PortDataKind.TABLE, tableId(t), pattern = false))
    emits ++ writes ++ consumesLiteral ++ consumesPattern ++ reads

  def tableId(t: Topology.TableRef): String = s"${t.namespace}.${t.name}"

  /** True iff `topicName` matches the consume port (literal equality, or pattern via `*` suffix). */
  def topicMatches(port: Port, topicName: String): Boolean =
    if !port.pattern then port.identity == topicName
    else
      val p = port.identity
      if p.endsWith(".*") then topicName.startsWith(p.dropRight(1)) // "ingest.events.*" -> prefix "ingest.events."
      else if p.endsWith("*") then topicName.startsWith(p.dropRight(1))
      else p == topicName

  // ---- §4.1 derivation ------------------------------------------------------

  /**
   * Pure `derive(components, channels)` (§4.1). Components in `capabilityMode ==
   * "dynamic"` are expected to already be resolved by the caller
   * (`resolveDynamic`); pass them through here as static.
   */
  def derive(components: List[ComponentDescriptor], channels: List[Channel]): Derivation =
    val activeComponents = components.filter(_.isEnabled)
    val activeChannels = channels.filter(_.isEnabled)

    val ports = activeComponents.flatMap(compileToPorts)
    val outPorts = ports.filter(_.direction == PortDirection.OUT)
    val inPorts = ports.filter(_.direction == PortDirection.IN)

    // Channels indexed by identity (topic name or "ns.name").
    val channelByIdentity: Map[String, Channel] =
      activeChannels.flatMap(ch => ch.identity.map(_ -> ch)).toMap

    val kafkaChannelByTopic: Map[String, Channel] =
      activeChannels.collect {
        case ch if ch.channelType == ChannelType.KafkaTopic =>
          ch.topicName.filter(_.trim.nonEmpty).map(_ -> ch)
      }.flatten.toMap

    val edges = scala.collection.mutable.ListBuffer.empty[DerivedEdge]

    // Component --emits/writes--> Channel : an OUT port to the channel of matching identity.
    for out <- outPorts do
      channelByIdentity.get(out.identity).foreach { ch =>
        edges += DerivedEdge(out.ownerId, ch.id, ch.id, out.dataKind)
      }

    // Channel --feeds/readBy--> Component : a channel to the IN port that matches it.
    for in <- inPorts do
      in.dataKind match
        case PortDataKind.TABLE =>
          channelByIdentity.get(in.identity)
            .filter(_.channelType == ChannelType.IcebergTable)
            .foreach(ch => edges += DerivedEdge(ch.id, ch.id, in.ownerId, PortDataKind.TABLE))
        case PortDataKind.KAFKA =>
          // literal IN matches its channel directly; pattern IN matches every topic channel it covers.
          if in.pattern then
            kafkaChannelByTopic.foreach { (topic, ch) =>
              if topicMatches(in, topic) then edges += DerivedEdge(ch.id, ch.id, in.ownerId, PortDataKind.KAFKA)
            }
          else
            kafkaChannelByTopic.get(in.identity)
              .foreach(ch => edges += DerivedEdge(ch.id, ch.id, in.ownerId, PortDataKind.KAFKA))

    val derivedEdges = edges.distinct.toList

    // Component-projection (c1 ⤳ c2 when c1 writes/emits a channel that c2 reads/consumes).
    // Group legs by channel: producers (source==channel target) and consumers (target==component).
    val producersOf: Map[String, List[String]] =
      derivedEdges.filter(e => e.sourceId != e.channelId).groupBy(_.channelId)
        .view.mapValues(_.map(_.sourceId).distinct).toMap
    val consumersOf: Map[String, List[String]] =
      derivedEdges.filter(e => e.targetId != e.channelId).groupBy(_.channelId)
        .view.mapValues(_.map(_.targetId).distinct).toMap

    val componentEdges =
      (producersOf.keySet ++ consumersOf.keySet).toList.flatMap { ch =>
        for
          p <- producersOf.getOrElse(ch, Nil)
          c <- consumersOf.getOrElse(ch, Nil)
          if p != c
        yield ComponentEdge(p, c, ch)
      }.distinct

    Derivation(activeComponents, activeChannels, ports, derivedEdges, componentEdges)

  /**
   * Resolve a `capabilityMode == "dynamic"` component (§4.1, R13). For the
   * config-transformer (`capabilitySource == "transform_definition"`) this
   * synthesizes `readsTables`/`writesTables` from each enabled
   * [[TransformDefinition]]'s sources/target, so its derived edges always
   * reflect what the UI author actually wired.
   */
  def resolveDynamic(c: ComponentDescriptor, enabledDefs: List[TransformDefinition]): ComponentDescriptor =
    if c.mode != "dynamic" then c
    else
      val reads = enabledDefs.flatMap(_.sources).flatMap(_.table).flatMap(parseTableRef).distinct
      val writes = enabledDefs.flatMap(_.targetTable).flatMap(parseTableRef).distinct
      c.copy(capability = c.capability.copy(readsTables = reads, writesTables = writes))

  /** "ns.name" -> TableRef (None when not exactly one dot-separated qualifier). */
  def parseTableRef(s: String): Option[Topology.TableRef] =
    val dot = s.indexOf('.')
    if dot <= 0 || dot == s.length - 1 then None
    else Some(Topology.TableRef(s.substring(0, dot), s.substring(dot + 1)))

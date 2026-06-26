package com.hilabs.lakehouse.control.orchestration.service

import com.hilabs.lakehouse.control.orchestration.models.*

/**
 * The pure R1–R15 rule engine (docs/04 §4.2). It takes a finished
 * [[GraphDeriver.Derivation]] plus the registered type-ids / spark job-ids / the
 * optional composition, and returns the structured `violations[]`. Kept pure (no
 * repos, no IO) so `OrchestrationServiceImpl` just loads the data and delegates,
 * and the ScalaTest specs can exercise every rule directly.
 *
 * The hard Kafka invariant is STRUCTURAL: [[GraphDeriver.compileToPorts]] never
 * builds a KAFKA-OUT port for a component with empty `emitsTopics`, so a
 * topic-inbound edge from a non-emitter is unconstructable; R3/R4 below merely
 * re-assert it for hand-POSTed descriptors.
 */
object OrchestrationValidator:

  /** Inputs the rules need beyond the derivation itself. */
  final case class Context(
      registeredTypeIds: Set[String],
      sparkJobIds: Set[String],
      orchestration: Option[OrchestrationDefinition]
  )

  object Context:
    val empty: Context = Context(Set.empty, Set.empty, None)

  def validate(derivation: GraphDeriver.Derivation, ctx: Context): List[Violation] =
    val cs = derivation.components
    val chs = derivation.channels
    val ports = derivation.ports
    val v = scala.collection.mutable.ListBuffer.empty[Violation]

    val channelIdentities: Set[String] = chs.flatMap(_.identity).toSet
    val topicChannels: Set[String] = chs.collect {
      case ch if ch.channelType == ChannelType.KafkaTopic => ch.topicName.filter(_.trim.nonEmpty)
    }.flatten.toSet
    val tableChannels: Set[String] = chs.collect {
      case ch if ch.channelType == ChannelType.IcebergTable => ch.identity
    }.flatten.toSet

    // ---- R1 referential integrity --------------------------------------------
    for c <- cs do
      if ctx.registeredTypeIds.nonEmpty && !ctx.registeredTypeIds.contains(c.typeId) then
        v += Violation("R1", ViolationLevel.Block,
          s"component '${c.id}' typeId '${c.typeId}' does not resolve to a component_type", Some(c.id), None)
      // dynamic capabilities are resolved before this runs (R13) — but identities still must exist.
      c.capability.emitsTopics.filter(_.trim.nonEmpty).foreach { t =>
        if !topicChannels.contains(t) then
          v += Violation("R1", ViolationLevel.Block,
            s"emitsTopics '$t' has no registered KAFKA_TOPIC channel", Some(c.id), Some(t))
      }
      c.capability.consumesTopics.literal.filter(_.trim.nonEmpty).foreach { t =>
        if !topicChannels.contains(t) then
          v += Violation("R1", ViolationLevel.Block,
            s"consumesTopics literal '$t' has no registered KAFKA_TOPIC channel", Some(c.id), Some(t))
      }
      c.capability.readsTables.foreach { t =>
        val id = GraphDeriver.tableId(t)
        if !tableChannels.contains(id) then
          v += Violation("R1", ViolationLevel.Block,
            s"readsTables '$id' has no registered ICEBERG_TABLE channel", Some(c.id), Some(id))
      }
      c.capability.writesTables.foreach { t =>
        val id = GraphDeriver.tableId(t)
        if !tableChannels.contains(id) then
          v += Violation("R1", ViolationLevel.Block,
            s"writesTables '$id' has no registered ICEBERG_TABLE channel", Some(c.id), Some(id))
      }

    // ---- R3 KAFKA-EMIT invariant (assert the structural guarantee) -----------
    val outKafkaByOwner: Map[String, Set[String]] =
      ports.filter(p => p.direction == PortDirection.OUT && p.dataKind == PortDataKind.KAFKA)
        .groupBy(_.ownerId).view.mapValues(_.map(_.identity).toSet).toMap
    for c <- cs do
      c.capability.emitsTopics.filter(_.trim.nonEmpty).foreach { t =>
        if !outKafkaByOwner.getOrElse(c.id, Set.empty).contains(t) then
          v += Violation("R3", ViolationLevel.Block,
            s"component '${c.id}' claims to emit '$t' but has no KAFKA-OUT port (emit invariant)", Some(c.id), Some(t))
      }

    // ---- R4 KAFKA-CONSUME invariant ------------------------------------------
    derivation.edges.filter(_.dataKind == PortDataKind.KAFKA).foreach { e =>
      val target = cs.find(_.id == e.targetId)
      val topic = chs.find(_.id == e.channelId).flatMap(_.topicName)
      (target, topic) match
        case (Some(tc), Some(tn)) =>
          val hasMatch = GraphDeriver.compileToPorts(tc)
            .exists(p => p.direction == PortDirection.IN && p.dataKind == PortDataKind.KAFKA &&
              GraphDeriver.topicMatches(p, tn))
          if !hasMatch then
            v += Violation("R4", ViolationLevel.Block,
              s"topic '$tn' feeds '${tc.id}' which has no matching kafka-consume port", Some(tc.id), Some(tn))
        case _ => ()
    }

    // ---- R8 acyclicity -------------------------------------------------------
    detectCycle(derivation.componentEdges, cs.map(_.id)).foreach { cycle =>
      v += Violation("R8", ViolationLevel.Block,
        s"cycle detected in component projection: ${cycle.mkString(" -> ")}", None, Some(cycle.mkString(" -> ")))
    }

    // ---- R9 single-writer (WARN) ---------------------------------------------
    val writersByTable: Map[String, List[String]] =
      cs.flatMap(c => c.capability.writesTables.map(t => GraphDeriver.tableId(t) -> c.id))
        .groupBy(_._1).view.mapValues(_.map(_._2).distinct).toMap
    writersByTable.foreach { (table, writers) =>
      if writers.size > 1 then
        v += Violation("R9", ViolationLevel.Warn,
          s"table '$table' has ${writers.size} writers (${writers.mkString(", ")}); expected one", None, Some(table))
    }

    // ---- R10 layer ordering (WARN; only when an ordered layerOrder is given) --
    val layerOrder = ctx.orchestration.map(_.layerOrder).getOrElse(Nil).filter(_.trim.nonEmpty)
    if layerOrder.nonEmpty then
      val rank = layerOrder.zipWithIndex.toMap
      val byId = cs.map(c => c.id -> c).toMap
      derivation.componentEdges.foreach { e =>
        val srcRank = byId.get(e.source).flatMap(_.layer).flatMap(rank.get)
        val tgtRank = byId.get(e.target).flatMap(_.layer).flatMap(rank.get)
        (srcRank, tgtRank) match
          case (Some(sr), Some(tr)) if sr > tr =>
            v += Violation("R10", ViolationLevel.Warn,
              s"edge ${e.source} -> ${e.target} runs against layer order", Some(e.source), None)
          case _ => ()
      }

    // ---- R11 dangling capability / unreachable channel (WARN) ----------------
    val emittedTopics: Set[String] = cs.flatMap(_.capability.emitsTopics).toSet
    val writtenTables: Set[String] = cs.flatMap(_.capability.writesTables.map(GraphDeriver.tableId)).toSet
    for c <- cs do
      c.capability.consumesTopics.literal.filter(_.trim.nonEmpty).foreach { t =>
        if channelIdentities.contains(t) && !emittedTopics.contains(t) then
          v += Violation("R11", ViolationLevel.Warn,
            s"'${c.id}' consumes topic '$t' but no component in the orchestration emits it", Some(c.id), Some(t))
      }
      c.capability.readsTables.foreach { t =>
        val id = GraphDeriver.tableId(t)
        if tableChannels.contains(id) && !writtenTables.contains(id) then
          v += Violation("R11", ViolationLevel.Warn,
            s"'${c.id}' reads table '$id' but no component in the orchestration writes it", Some(c.id), Some(id))
      }

    // ---- R12 job-registry consistency (BLOCK for spark_* kinds) --------------
    for c <- cs if c.kind == "spark_streaming" || c.kind == "spark_batch" do
      c.jobId.filter(_.trim.nonEmpty) match
        case Some(jobId) if ctx.sparkJobIds.nonEmpty && !ctx.sparkJobIds.contains(jobId) =>
          v += Violation("R12", ViolationLevel.Block,
            s"spark component '${c.id}' jobId '$jobId' is not in jobs.registry[]", Some(c.id), Some(jobId))
        case None =>
          v += Violation("R12", ViolationLevel.Block,
            s"spark component '${c.id}' has no jobId (required for job control)", Some(c.id), None)
        case _ => ()

    // ---- R14 connected orchestration (BLOCK; only for a real composition) ----
    ctx.orchestration.foreach { _ =>
      if cs.size > 1 && !isWeaklyConnected(cs.map(_.id), derivation.componentEdges) then
        v += Violation("R14", ViolationLevel.Block,
          "orchestration components are not weakly connected through derived channels", None, None)
    }

    v.toList.distinct

  // ---- graph helpers (shared by validate + run ordering) --------------------

  /** Kahn's algorithm; appends any nodes left in a cycle at the end. */
  def topoSort(nodes: List[String], edges: List[GraphDeriver.ComponentEdge]): List[String] =
    val adj: Map[String, List[String]] =
      edges.groupBy(_.source).view.mapValues(_.map(_.target).distinct).toMap
    val indeg = scala.collection.mutable.Map.empty[String, Int]
    nodes.foreach(n => indeg(n) = 0)
    edges.foreach(e => if indeg.contains(e.target) then indeg(e.target) += 1)
    val queue = scala.collection.mutable.Queue.from(nodes.filter(n => indeg(n) == 0).sorted)
    val out = scala.collection.mutable.ListBuffer.empty[String]
    while queue.nonEmpty do
      val n = queue.dequeue()
      out += n
      adj.getOrElse(n, Nil).sorted.foreach { m =>
        if indeg.contains(m) then
          indeg(m) -= 1
          if indeg(m) == 0 then queue.enqueue(m)
      }
    (out.toList ++ nodes.filterNot(out.contains)).distinct

  /** Returns a cycle path if the component projection is not a DAG (R8). */
  def detectCycle(edges: List[GraphDeriver.ComponentEdge], nodes: List[String]): Option[List[String]] =
    val adj: Map[String, List[String]] =
      edges.groupBy(_.source).view.mapValues(_.map(_.target).distinct).toMap
    val visited = scala.collection.mutable.Set.empty[String]
    val onStack = scala.collection.mutable.Set.empty[String]
    var found: Option[List[String]] = None

    def dfs(n: String, path: List[String]): Unit =
      if found.isDefined then ()
      else
        visited += n; onStack += n
        adj.getOrElse(n, Nil).foreach { m =>
          if found.isEmpty then
            if onStack.contains(m) then found = Some((path :+ n :+ m).dropWhile(_ != m))
            else if !visited.contains(m) then dfs(m, path :+ n)
        }
        onStack -= n

    nodes.foreach(n => if found.isEmpty && !visited.contains(n) then dfs(n, Nil))
    found

  /** Weak connectivity over the component projection (edges treated as undirected). */
  def isWeaklyConnected(nodes: List[String], edges: List[GraphDeriver.ComponentEdge]): Boolean =
    if nodes.isEmpty then true
    else
      val undirected = scala.collection.mutable.Map.empty[String, scala.collection.mutable.Set[String]]
      nodes.foreach(n => undirected(n) = scala.collection.mutable.Set.empty)
      edges.foreach { e =>
        if undirected.contains(e.source) && undirected.contains(e.target) then
          undirected(e.source) += e.target
          undirected(e.target) += e.source
      }
      val seen = scala.collection.mutable.Set.empty[String]
      val stack = scala.collection.mutable.Stack(nodes.head)
      while stack.nonEmpty do
        val n = stack.pop()
        if !seen.contains(n) then
          seen += n
          undirected.getOrElse(n, scala.collection.mutable.Set.empty[String])
            .foreach(m => if !seen.contains(m) then stack.push(m))
      seen.size == nodes.size

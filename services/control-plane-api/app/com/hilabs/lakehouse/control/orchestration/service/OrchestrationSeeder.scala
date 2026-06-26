package com.hilabs.lakehouse.control.orchestration.service

import com.hilabs.lakehouse.control.config.{JobsProps, TopologyProps}
import com.hilabs.lakehouse.control.models.Topology
import com.hilabs.lakehouse.control.models.JsonFormats.given
import com.hilabs.lakehouse.control.orchestration.models.*
import jakarta.inject.{Inject, Singleton}
import org.slf4j.LoggerFactory
import play.api.Environment
import play.api.libs.json.Json

import scala.io.Source

/**
 * One-shot seed importer (docs/04 §0, Phase 0). IF the `component` table is
 * empty, it parses `conf/topology.json` (44 nodes / 76 edges) + `jobs.registry[]`
 * into `component_type` + `component` + `channel` rows:
 *
 *   - `kind:"topic"` nodes  → KAFKA_TOPIC channels
 *   - `kind:"table"` nodes  → ICEBERG_TABLE channels
 *   - service / spark / source / query nodes → components, with the capability
 *     quad reconstructed from the topology edges (and meta.consumes as a sanity
 *     reference). `jobId` is taken from the node / matched in jobs.registry[].
 *
 * Analysis corrections baked in (docs/04 §2.1):
 *   - the five named gold-* services stay `spark_streaming` (already in the JSON);
 *   - only config-transformer is `spark_batch` and is seeded `capabilityMode=dynamic`
 *     (capabilitySource=transform_definition) so its edges follow the UI author;
 *   - the producer is the ONLY emitter (emitsTopics from its component→topic edges);
 *   - bronze-ingestor is the ONLY kafka consumer, via the pattern `ingest.events.*`;
 *   - maintenance-job has NO business-data edges and is left OUT of the data DAG
 *     (it is in jobs.registry[] only, exactly as today).
 *
 * Idempotent (skips when `component` is non-empty) and fully degrade-safe: any
 * failure is logged and swallowed so it NEVER blocks startup.
 */
@Singleton
class OrchestrationSeeder @Inject() (
    env: Environment,
    topologyProps: TopologyProps,
    jobsProps: JobsProps,
    componentTypes: ComponentTypeRepository,
    components: ComponentRepository,
    channels: ChannelRepository
):
  private val log = LoggerFactory.getLogger(classOf[OrchestrationSeeder])

  seed()

  private def seed(): Unit =
    try
      if !components.isEmpty then
        log.info("orchestration seed: `component` already populated — skipping import")
      else
        val topology = loadTopology()
        topology match
          case None =>
            log.warn("orchestration seed: topology.json not loadable — skipping import (no DB write)")
          case Some(t) =>
            seedComponentTypes()
            val (channelCount, channelByIdentity) = seedChannels(t)
            val componentCount = seedComponents(t, channelByIdentity)
            log.info("orchestration seed: imported {} channels + {} components from topology.json",
              channelCount, componentCount)
    catch
      case e: Throwable =>
        log.warn("orchestration seed: import failed ({}); continuing startup without seed", e.toString)

  // ---- topology loading -----------------------------------------------------

  private def loadTopology(): Option[Topology] =
    val resourceName = topologyProps.resource.stripPrefix("classpath:")
    env.resourceAsStream(resourceName) match
      case None => None
      case Some(stream) =>
        try
          val text = Source.fromInputStream(stream, "UTF-8").mkString
          Some(Json.parse(text).as[Topology])
        finally stream.close()

  // ---- component types (a minimal palette covering the seeded kinds) --------

  private def seedComponentTypes(): Unit =
    if componentTypes.isEmpty then
      val seeded = Seq(
        ct("source", "source", "source", CapabilitySlots(false, false, false, false), Nil),
        ct("producer", "service", "ingest", CapabilitySlots(true, false, false, false), List("logs")),
        ct("kafka_topic", "topic", "kafka", CapabilitySlots(false, false, false, false), Nil),
        ct("bronze_ingestor", "spark_streaming", "spark_ingest",
          CapabilitySlots(false, true, false, true), List("logs", "sparkUi", "schema")),
        ct("bronze_table", "table", "bronze", CapabilitySlots(false, false, false, false), List("schema")),
        ct("silver_transformer", "spark_streaming", "spark_transform",
          CapabilitySlots(false, false, true, true), List("logs", "sparkUi", "schema")),
        ct("silver_table", "table", "silver", CapabilitySlots(false, false, false, false), List("schema")),
        ct("gold_transformer", "spark_streaming", "spark_aggregate",
          CapabilitySlots(false, false, true, true), List("logs", "sparkUi", "schema")),
        ct("gold_table", "table", "gold", CapabilitySlots(false, false, false, false), List("schema")),
        ct("config_transformer", "spark_batch", "spark_aggregate",
          CapabilitySlots(false, false, true, true), List("logs", "sparkUi", "capabilities")),
        ct("trino", "query", "query", CapabilitySlots(false, false, true, false), Nil)
      )
      seeded.foreach(componentTypes.upsert)
      log.info("orchestration seed: imported {} component_type rows", seeded.size)

  private def ct(id: String, kind: String, layer: String, slots: CapabilitySlots, tabs: List[String]): ComponentType =
    ComponentType(id, kind, Some(layer), Some(id), None, slots, Nil, tabs, Some(true), None)

  // ---- channels (topic + table nodes) ---------------------------------------

  /** Returns (count, identity → channelId) so component capabilities can be linked. */
  private def seedChannels(t: Topology): (Int, Map[String, String]) =
    val identityToId = scala.collection.mutable.Map.empty[String, String]
    var count = 0
    t.nodes.foreach { n =>
      n.kind match
        case Some("topic") =>
          n.topic.filter(_.trim.nonEmpty).foreach { topic =>
            val ch = Channel(n.id, ChannelType.KafkaTopic, Some(topic), None, n.meta, Some(true), None)
            channels.upsert(ch)
            identityToId += (topic -> n.id)
            count += 1
          }
        case Some("table") =>
          n.table.foreach { tref =>
            val ch = Channel(n.id, ChannelType.IcebergTable, None, Some(tref), n.meta, Some(true), None)
            channels.upsert(ch)
            identityToId += (s"${tref.namespace}.${tref.name}" -> n.id)
            count += 1
          }
        case _ => ()
    }
    (count, identityToId.toMap)

  // ---- components (everything that is not a topic/table) --------------------

  private def seedComponents(t: Topology, channelByIdentity: Map[String, String]): Int =
    val nodeById = t.nodes.map(n => n.id -> n).toMap
    // index identity for table channels: nodeId -> "ns.name" / topic name
    val tableIdentityOfNode: Map[String, Topology.TableRef] =
      t.nodes.collect { case n if n.kind.contains("table") => n.table.map(n.id -> _) }.flatten.toMap
    val topicNameOfNode: Map[String, String] =
      t.nodes.collect { case n if n.kind.contains("topic") => n.topic.map(n.id -> _) }.flatten.toMap

    val jobIds = jobsProps.registry.map(_.id).toSet
    var count = 0

    t.nodes.foreach { n =>
      val kind = n.kind.getOrElse("")
      if kind != "topic" && kind != "table" then
        // emitsTopics: this component → topic edges
        val emits = t.edges.filter(_.source == n.id).flatMap(e => topicNameOfNode.get(e.target)).distinct
        // writesTables: this component → table edges
        val writes = t.edges.filter(_.source == n.id).flatMap(e => tableIdentityOfNode.get(e.target)).distinct
        // readsTables: table → this component edges
        val reads = t.edges.filter(_.target == n.id).flatMap(e => tableIdentityOfNode.get(e.source)).distinct
        // consumesTopics: topic → this component edges (only bronze-ingestor today)
        val consumedTopics = t.edges.filter(_.target == n.id).flatMap(e => topicNameOfNode.get(e.source)).distinct

        // CORRECTION: bronze-ingestor consumes via PATTERN ingest.events.* (not 3 literals).
        val consumeSpec =
          if consumedTopics.nonEmpty then
            if isBronzeIngestor(n) then ConsumeSpec(List.empty, Some("ingest.events.*"))
            else ConsumeSpec(consumedTopics, None)
          else ConsumeSpec.empty

        val isDynamic = n.id.contains("config-transformer")
        val capability =
          if isDynamic then Capability.empty // resolved at derive time from transform_definition
          else Capability(emits, consumeSpec, reads, writes)

        val jobId = n.jobId.filter(jid => jobIds.contains(jid)).orElse(n.jobId)
        val descriptor = ComponentDescriptor(
          id = n.id,
          typeId = n.`type`.getOrElse(kind),
          kind = kind,
          layer = n.layer,
          label = n.label,
          icon = n.icon,
          capability = capability,
          capabilityMode = Some(if isDynamic then "dynamic" else "static"),
          capabilitySource = if isDynamic then Some("transform_definition") else None,
          jobId = jobId,
          containerName = n.containerName,
          sparkUiUrl = n.sparkUiUrl,
          meta = n.meta,
          enabled = Some(true),
          updatedAt = None
        )
        components.upsert(descriptor)
        count += 1
    }
    count

  private def isBronzeIngestor(n: Topology.TopologyNode): Boolean =
    n.id.contains("bronze-ingestor") || n.`type`.contains("bronze_ingestor")

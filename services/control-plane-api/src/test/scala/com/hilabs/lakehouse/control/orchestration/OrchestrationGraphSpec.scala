package com.hilabs.lakehouse.control.orchestration

import com.hilabs.lakehouse.control.models.Topology
import com.hilabs.lakehouse.control.orchestration.models.*
import com.hilabs.lakehouse.control.orchestration.service.{GraphDeriver, OrchestrationValidator}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * Pure-logic specs for the generic orchestration derivation + validation
 * (docs/04 §4). They prove the hard invariants WITHOUT standing up the DB/Play:
 *
 *   - R3/R4: a topic feeding a non-kafka-consuming component (e.g.
 *     `topic → silver-transformer`) is UNCONSTRUCTABLE (no derived edge) and,
 *     if a kafka edge is forced into the validator, REJECTED;
 *   - R8: a cycle in the component projection is rejected;
 *   - R11: a `nppes_pracloc`-style dangling input (read table with no writer)
 *     produces a WARN.
 *
 * NOTE: the build's sbt test step is configured to skip tests; this suite
 * compiles and is runnable on demand (`sbt controlPlaneApi/test`).
 */
class OrchestrationGraphSpec extends AnyFunSuite with Matchers:

  // ---- builders -------------------------------------------------------------

  private def tref(ns: String, n: String) = Topology.TableRef(ns, n)

  private def component(
      id: String, kind: String, typeId: String,
      emits: List[String] = Nil,
      consumeLiteral: List[String] = Nil, consumePattern: Option[String] = None,
      reads: List[Topology.TableRef] = Nil, writes: List[Topology.TableRef] = Nil,
      jobId: Option[String] = None, layer: Option[String] = None,
      mode: String = "static"): ComponentDescriptor =
    ComponentDescriptor(id, typeId, kind, layer, Some(id), None,
      Capability(emits, ConsumeSpec(consumeLiteral, consumePattern), reads, writes),
      Some(mode), None, jobId, None, None, None, Some(true), None)

  private def topicChannel(id: String, topic: String) =
    Channel(id, ChannelType.KafkaTopic, Some(topic), None, None, Some(true), None)

  private def tableChannel(id: String, ns: String, n: String) =
    Channel(id, ChannelType.IcebergTable, None, Some(tref(ns, n)), None, Some(true), None)

  private val noCtx = OrchestrationValidator.Context.empty

  // ---- §2.3 port compilation (the structural invariant lives here) ----------

  test("compileToPorts: empty emitsTopics ⇒ ZERO kafka-out ports (R3 by construction)") {
    val silver = component("spark.silver-fhir-location", "spark_streaming", "silver_transformer",
      reads = List(tref("bronze", "nppes_practice_location")),
      writes = List(tref("silver", "fhir_location")))
    val kafkaOut = GraphDeriver.compileToPorts(silver)
      .count(p => p.direction == PortDirection.OUT && p.dataKind == PortDataKind.KAFKA)
    kafkaOut shouldBe 0
  }

  test("compileToPorts: a silver transformer has NO kafka-in port (cannot sit behind a topic)") {
    val silver = component("spark.silver-fhir-location", "spark_streaming", "silver_transformer",
      reads = List(tref("bronze", "nppes_practice_location")))
    val kafkaIn = GraphDeriver.compileToPorts(silver)
      .count(p => p.direction == PortDirection.IN && p.dataKind == PortDataKind.KAFKA)
    kafkaIn shouldBe 0
  }

  // ---- R3/R4 — topic → silver-transformer is UNCONSTRUCTABLE ----------------

  test("derive: a topic does NOT produce an edge to a silver transformer (R4 unconstructable)") {
    val topic = topicChannel("kafka.ingest.events.nppes", "ingest.events.nppes")
    val silver = component("spark.silver-fhir-location", "spark_streaming", "silver_transformer",
      reads = List(tref("bronze", "nppes_practice_location")))
    val tbl = tableChannel("tbl.bronze.nppes_practice_location", "bronze", "nppes_practice_location")
    val d = GraphDeriver.derive(List(silver), List(topic, tbl))
    // The only legal edge is the bronze table → silver (read). NO topic→silver edge exists.
    d.edges.exists(e => e.channelId == topic.id && e.targetId == silver.id) shouldBe false
    d.edges.filter(_.dataKind == PortDataKind.KAFKA) shouldBe empty
  }

  test("validate: a FORCED topic→silver kafka edge is REJECTED (R4 BLOCK)") {
    // Hand-craft a derivation where a kafka edge has been forced from a topic to
    // a component that has no kafka-consume port — the validator must reject it.
    val topic = topicChannel("kafka.ingest.events.nppes", "ingest.events.nppes")
    val silver = component("spark.silver-fhir-location", "spark_streaming", "silver_transformer",
      jobId = Some("silver-fhir-location"))
    val forced = GraphDeriver.Derivation(
      components = List(silver),
      channels = List(topic),
      ports = GraphDeriver.compileToPorts(silver),
      edges = List(GraphDeriver.DerivedEdge(topic.id, topic.id, silver.id, PortDataKind.KAFKA)),
      componentEdges = Nil
    )
    val violations = OrchestrationValidator.validate(forced, noCtx)
    violations.exists(v => v.rule == "R4" && v.level == ViolationLevel.Block) shouldBe true
  }

  test("validate: a non-emitter claiming emitsTopics is REJECTED via R3 (emit invariant)") {
    // Construct a descriptor that names a topic in emitsTopics but whose ports
    // were compiled WITHOUT that out-port (simulating an external/forced descriptor).
    val topic = topicChannel("kafka.ingest.events.nppes", "ingest.events.nppes")
    val liar = component("svc.liar", "service", "producer", emits = List("ingest.events.nppes"))
    val portsWithoutOut = GraphDeriver.compileToPorts(liar)
      .filterNot(p => p.direction == PortDirection.OUT && p.dataKind == PortDataKind.KAFKA)
    val forged = GraphDeriver.Derivation(List(liar), List(topic), portsWithoutOut, Nil, Nil)
    val violations = OrchestrationValidator.validate(forged, noCtx)
    violations.exists(v => v.rule == "R3" && v.level == ViolationLevel.Block) shouldBe true
  }

  // ---- the happy producer → topic → bronze-ingestor legs --------------------

  test("derive: producer→topic and topic→bronze-ingestor (pattern) edges DO exist") {
    val topic = topicChannel("kafka.ingest.events.nppes", "ingest.events.nppes")
    val producer = component("svc.producer-svc", "service", "producer",
      emits = List("ingest.events.nppes"))
    val bronze = component("spark.bronze-ingestor", "spark_streaming", "bronze_ingestor",
      consumePattern = Some("ingest.events.*"),
      writes = List(tref("bronze", "nppes_npi_monthly")), jobId = Some("bronze-ingestor"))
    val tbl = tableChannel("tbl.bronze.nppes_npi_monthly", "bronze", "nppes_npi_monthly")
    val d = GraphDeriver.derive(List(producer, bronze), List(topic, tbl))

    d.edges.exists(e => e.sourceId == producer.id && e.channelId == topic.id) shouldBe true       // producer → topic
    d.edges.exists(e => e.channelId == topic.id && e.targetId == bronze.id) shouldBe true         // topic → bronze
    d.edges.exists(e => e.sourceId == bronze.id && e.channelId == tbl.id) shouldBe true           // bronze → table
    d.componentEdges.exists(e => e.source == producer.id && e.target == bronze.id) shouldBe true  // projection
    OrchestrationValidator.validate(d, OrchestrationValidator.Context(Set.empty, Set("bronze-ingestor"), None))
      .filter(_.level == ViolationLevel.Block) shouldBe empty
  }

  // ---- R8 — cycle rejection -------------------------------------------------

  test("validate: a cycle in the component projection is REJECTED (R8 BLOCK)") {
    // a writes T1, b reads T1 + writes T2, a reads T2 ⇒ a ⤳ b ⤳ a cycle.
    val t1 = tableChannel("tbl.x.t1", "x", "t1")
    val t2 = tableChannel("tbl.x.t2", "x", "t2")
    val a = component("comp.a", "spark_streaming", "silver_transformer",
      reads = List(tref("x", "t2")), writes = List(tref("x", "t1")), jobId = Some("a"))
    val b = component("comp.b", "spark_streaming", "silver_transformer",
      reads = List(tref("x", "t1")), writes = List(tref("x", "t2")), jobId = Some("b"))
    val d = GraphDeriver.derive(List(a, b), List(t1, t2))
    OrchestrationValidator.detectCycle(d.componentEdges, d.components.map(_.id)) should not be empty
    val violations = OrchestrationValidator.validate(d, OrchestrationValidator.Context(Set.empty, Set("a", "b"), None))
    violations.exists(v => v.rule == "R8" && v.level == ViolationLevel.Block) shouldBe true
  }

  // ---- R11 — the nppes_pracloc dangling-input WARN --------------------------

  test("validate: a read table with no writer in the orchestration is a WARN (R11, nppes_pracloc)") {
    // silver-fhir-location reads bronze.nppes_practice_location, but the producer
    // maps the file to `nppes_pracloc` so bronze.nppes_practice_location is never
    // written by any component in the set — an unsatisfied input.
    val pracloc = tableChannel("tbl.bronze.nppes_practice_location", "bronze", "nppes_practice_location")
    val silverOut = tableChannel("tbl.silver.fhir_location", "silver", "fhir_location")
    val silver = component("spark.silver-fhir-location", "spark_streaming", "silver_transformer",
      reads = List(tref("bronze", "nppes_practice_location")),
      writes = List(tref("silver", "fhir_location")), jobId = Some("silver-fhir-location"))
    val d = GraphDeriver.derive(List(silver), List(pracloc, silverOut))
    val violations = OrchestrationValidator.validate(d,
      OrchestrationValidator.Context(Set.empty, Set("silver-fhir-location"), None))
    val r11 = violations.filter(_.rule == "R11")
    r11 should not be empty
    r11.forall(_.level == ViolationLevel.Warn) shouldBe true
    r11.exists(_.detail.contains("bronze.nppes_practice_location")) shouldBe true
  }

  // ---- R9 — single-writer WARN ----------------------------------------------

  test("validate: two writers to one table is a WARN (R9)") {
    val out = tableChannel("tbl.silver.fhir_location", "silver", "fhir_location")
    val a = component("comp.a", "spark_streaming", "silver_transformer",
      writes = List(tref("silver", "fhir_location")), jobId = Some("a"))
    val b = component("comp.b", "spark_streaming", "silver_transformer",
      writes = List(tref("silver", "fhir_location")), jobId = Some("b"))
    val d = GraphDeriver.derive(List(a, b), List(out))
    OrchestrationValidator.validate(d, OrchestrationValidator.Context(Set.empty, Set("a", "b"), None))
      .exists(v => v.rule == "R9" && v.level == ViolationLevel.Warn) shouldBe true
  }

  // ---- R12 — spark jobId must be in the registry ----------------------------

  test("validate: a spark component with an unknown jobId is REJECTED (R12 BLOCK)") {
    val out = tableChannel("tbl.silver.fhir_location", "silver", "fhir_location")
    val c = component("spark.ghost", "spark_streaming", "silver_transformer",
      writes = List(tref("silver", "fhir_location")), jobId = Some("not-in-registry"))
    val d = GraphDeriver.derive(List(c), List(out))
    OrchestrationValidator.validate(d, OrchestrationValidator.Context(Set.empty, Set("real-job"), None))
      .exists(v => v.rule == "R12" && v.level == ViolationLevel.Block) shouldBe true
  }

  // ---- topological sort drives run order ------------------------------------

  test("topoSort: producer precedes bronze-ingestor in dependency order") {
    val topic = topicChannel("kafka.ingest.events.nppes", "ingest.events.nppes")
    val producer = component("svc.producer-svc", "service", "producer", emits = List("ingest.events.nppes"))
    val bronze = component("spark.bronze-ingestor", "spark_streaming", "bronze_ingestor",
      consumePattern = Some("ingest.events.*"), jobId = Some("bronze-ingestor"))
    val d = GraphDeriver.derive(List(bronze, producer), List(topic))
    val order = OrchestrationValidator.topoSort(d.components.map(_.id), d.componentEdges)
    order.indexOf(producer.id) should be < order.indexOf(bronze.id)
  }

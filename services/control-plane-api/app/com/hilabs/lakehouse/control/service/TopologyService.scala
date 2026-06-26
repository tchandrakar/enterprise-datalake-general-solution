package com.hilabs.lakehouse.control.service

import com.hilabs.lakehouse.control.config.TopologyProps
import com.hilabs.lakehouse.control.exception.NotFoundException
import com.hilabs.lakehouse.control.models.Topology
import com.hilabs.lakehouse.control.models.JsonFormats.given
import jakarta.inject.{Inject, Singleton}
import org.slf4j.LoggerFactory
import play.api.Environment
import play.api.libs.json.Json

import java.util.concurrent.atomic.AtomicReference
import scala.io.Source

/** Contract for the static DAG topology lookup (was Java `TopologyService`). */
trait TopologyService:
  def reload(): Unit
  def getTopology: Topology
  def requireNode(id: String): Topology.TopologyNode
  def findNode(id: String): Option[Topology.TopologyNode]
  /** nodeId -> node, in declaration order (used by status/metrics endpoints). */
  def nodeIndex: Map[String, Topology.TopologyNode]

/**
 * Loads `topology.json` from the classpath (conf/) at startup and exposes
 * lookup helpers. The file is effectively static for the POC.
 */
@Singleton
class TopologyServiceImpl @Inject() (props: TopologyProps, env: Environment) extends TopologyService:
  private val log = LoggerFactory.getLogger(classOf[TopologyServiceImpl])

  private val cached = new AtomicReference[Topology]()
  private val index = new AtomicReference[Map[String, Topology.TopologyNode]]()

  reload()

  override def reload(): Unit = synchronized {
    val resourceName = props.resource.stripPrefix("classpath:")
    val stream = env.resourceAsStream(resourceName)
      .getOrElse(throw new IllegalStateException("topology.resource not found: " + props.resource))
    try
      val text = Source.fromInputStream(stream, "UTF-8").mkString
      val t = Json.parse(text).as[Topology]
      cached.set(t)
      val idx = scala.collection.immutable.ListMap.from(t.nodes.map(n => n.id -> n))
      index.set(idx)
      log.info("Loaded topology v={} nodes={} edges={}",
        t.version.getOrElse(""), t.nodes.size, t.edges.size)
    catch
      case e: IllegalStateException => throw e
      case e: Exception =>
        throw new IllegalStateException("Failed to parse topology.json: " + e.getMessage, e)
    finally stream.close()
  }

  override def getTopology: Topology =
    val t = cached.get()
    if t == null then throw new IllegalStateException("Topology not initialised") else t

  override def requireNode(id: String): Topology.TopologyNode =
    index.get().getOrElse(id, throw new NotFoundException("topology node not found: " + id))

  override def findNode(id: String): Option[Topology.TopologyNode] = index.get().get(id)

  override def nodeIndex: Map[String, Topology.TopologyNode] = index.get()

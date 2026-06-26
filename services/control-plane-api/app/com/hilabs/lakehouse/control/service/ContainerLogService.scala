package com.hilabs.lakehouse.control.service

import com.hilabs.lakehouse.control.models.NodeLogs
import jakarta.inject.{Inject, Singleton}
import org.slf4j.LoggerFactory

import java.io.{BufferedReader, InputStream, InputStreamReader}
import java.nio.charset.StandardCharsets
import java.util.concurrent.TimeUnit
import scala.collection.mutable

/** Tails a node's live process logs via `docker logs` (was Java `ContainerLogService`). */
trait ContainerLogService:
  def tail(nodeId: String, tail: Int): NodeLogs

object ContainerLogService:
  /** Hard ceiling on the tail size regardless of what the caller asks for. */
  val MaxTail = 2000
  val DefaultTail = 200
  val TimeoutSeconds = 8L

@Singleton
class ContainerLogServiceImpl @Inject() (topology: TopologyService) extends ContainerLogService:
  import ContainerLogService.*

  private val log = LoggerFactory.getLogger(classOf[ContainerLogServiceImpl])

  override def tail(nodeId: String, tail: Int): NodeLogs =
    val n = clampTail(tail)
    topology.findNode(nodeId) match
      case None => NodeLogs.unavailable(nodeId, null, "unknown node: " + nodeId)
      case Some(node) =>
        node.containerName.filter(_.trim.nonEmpty) match
          case None =>
            NodeLogs.unavailable(nodeId, null,
              "no log source for this node type (not a containerized streaming job)")
          case Some(container) => tailContainer(nodeId, container, n)

  private def tailContainer(nodeId: String, container: String, tail: Int): NodeLogs =
    try
      val pb = new ProcessBuilder("docker", "logs", "--tail", String.valueOf(tail), container)
      pb.redirectErrorStream(true) // fold stderr into stdout (== `2>&1`)
      val proc = pb.start()
      val lines = readAll(proc.getInputStream)
      val finished = proc.waitFor(TimeoutSeconds, TimeUnit.SECONDS)
      if !finished then
        proc.destroyForcibly()
        NodeLogs.unavailable(nodeId, container, "logs unavailable (timed out reading docker logs)")
      else if proc.exitValue() != 0 then
        val reason = if lines.isEmpty then "container not running" else lines.mkString(" ")
        NodeLogs.unavailable(nodeId, container, "logs unavailable (" + truncateNote(reason) + ")")
      else NodeLogs.of(nodeId, container, lines)
    catch case e: Exception =>
      log.debug("docker logs failed for node={} container={}: {}", nodeId, container, e.toString)
      NodeLogs.unavailable(nodeId, container, "logs unavailable (container not running)")

  private def readAll(in: InputStream): List[String] =
    val out = mutable.ListBuffer.empty[String]
    val r = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))
    try
      var line = r.readLine()
      while line != null do
        out += line
        line = r.readLine()
    finally r.close()
    out.toList

  private def clampTail(tail: Int): Int =
    if tail <= 0 then DefaultTail else math.min(tail, MaxTail)

  private def truncateNote(s: String): String =
    val trimmed = if s == null then "" else s.trim
    if trimmed.length <= 200 then trimmed else trimmed.substring(0, 200) + "…"

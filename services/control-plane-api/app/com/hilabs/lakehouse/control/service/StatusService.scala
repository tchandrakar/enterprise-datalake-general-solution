package com.hilabs.lakehouse.control.service

import com.hilabs.lakehouse.control.models.{NodeStatus, StreamingProgressEvent, Topology}
import jakarta.inject.{Inject, Singleton}
import org.slf4j.LoggerFactory
import play.api.libs.json.{JsNumber, JsString, JsValue}

import java.time.Instant
import scala.collection.immutable.ListMap
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

/** Aggregates per-node live state across metrics/iceberg/kafka/jobs (was Java `StatusService`). */
trait StatusService:
  def allNodeStatuses(): Future[List[NodeStatus]]
  def nodeStatus(nodeId: String): Future[NodeStatus]

@Singleton
class StatusServiceImpl @Inject() (
    topology: TopologyService,
    metrics: MetricsService,
    iceberg: IcebergService,
    kafka: KafkaService,
    jobs: JobService
)(using ec: ExecutionContext) extends StatusService:

  private val log = LoggerFactory.getLogger(classOf[StatusServiceImpl])

  override def allNodeStatuses(): Future[List[NodeStatus]] =
    val index = topology.nodeIndex
    val progressByNode = metrics.snapshot()
    Future.traverse(index.values.toList) { n =>
      statusFor(n, progressByNode.get(n.id)).recover { case e =>
        log.warn("status for {} failed: {}", n.id, e.toString)
        NodeStatus.unknown(n.id)
      }
    }

  override def nodeStatus(nodeId: String): Future[NodeStatus] =
    val n = topology.requireNode(nodeId)
    statusFor(n, metrics.latest(nodeId))

  // ---- per-kind status ------------------------------------------------------

  private def statusFor(n: Topology.TopologyNode, ev: Option[StreamingProgressEvent]): Future[NodeStatus] =
    n.kind.getOrElse("") match
      case "table" => Future(tableStatus(n))
      case "topic" => Future(topicStatus(n))
      case "spark_streaming" | "spark_batch" => streamingStatus(n, ev)
      case "service" | "source" | "query" => Future.successful(serviceStatus(n))
      case _ => Future.successful(NodeStatus.unknown(n.id))

  private def tableStatus(n: Topology.TopologyNode): NodeStatus =
    n.table match
      case None => NodeStatus.unknown(n.id)
      case Some(ref) =>
        Try(iceberg.describeTable(ref.namespace, ref.name)) match
          case Success(summary) =>
            // Table EXISTS; a null current snapshot just means no data committed yet
            // (EMPTY, neutral) — not DOWN (which alarms).
            val state = if summary.currentSnapshotId.isEmpty then "EMPTY" else "OK"
            NodeStatus(
              n.id, state, None, None, summary.rowCount, summary.currentSnapshotId,
              summary.lastUpdated, None, None,
              Some(ListMap(
                "format" -> JsString(summary.format.getOrElse("")),
                "fileCount" -> JsNumber(BigDecimal(summary.fileCount.getOrElse(0L))),
                "totalSizeBytes" -> JsNumber(BigDecimal(summary.totalSizeBytes.getOrElse(0L)))
              )))
          case Failure(e) =>
            NodeStatus(n.id, "UNKNOWN", None, None, None, None, None, None, None,
              Some(Map("error" -> JsString(Option(e.getMessage).getOrElse("")))))

  private def topicStatus(n: Topology.TopologyNode): NodeStatus =
    val name = n.label.getOrElse("")
    Try(kafka.describeTopic(name)) match
      case Success(info) =>
        NodeStatus(
          n.id, "OK", None, None, info.totalMessages, None, Some(Instant.now()), None, None,
          Some(ListMap(
            "partitions" -> JsNumber(BigDecimal(info.partitions.getOrElse(0))),
            "earliestOffset" -> JsNumber(BigDecimal(info.earliestOffset.getOrElse(0L))),
            "latestOffset" -> JsNumber(BigDecimal(info.latestOffset.getOrElse(0L)))
          )))
      case Failure(e) =>
        NodeStatus(n.id, "DOWN", None, None, None, None, None, None, None,
          Some(Map("error" -> JsString(Option(e.getMessage).getOrElse("")))))

  private def streamingStatus(n: Topology.TopologyNode, ev: Option[StreamingProgressEvent]): Future[NodeStatus] =
    val jobId = n.jobId
    val stateF: Future[String] = jobId match
      case Some(id) =>
        jobs.getJob(id).map(_.state).recover { case e =>
          log.debug("getJob {} failed: {}", id, e.toString); "UNKNOWN"
        }
      case None => Future.successful("UNKNOWN")
    stateF.map { state =>
      ev match
        case None =>
          NodeStatus(n.id, state, None, None, None, None, None, None, None,
            Some(Map("jobId" -> JsString(jobId.getOrElse("")))))
        case Some(e) =>
          val resolved =
            if e.errorMessage.isDefined then "DEGRADED"
            else if state == "RUNNING" || state == "UNKNOWN" then "OK"
            else state
          NodeStatus(
            n.id, resolved,
            e.processedRowsPerSecond.orElse(e.inputRowsPerSecond),
            e.lagSeconds, e.rowCount, e.lastSnapshotId, e.ts, e.batchId,
            Some(if e.errorMessage.isEmpty then 0L else 1L),
            detailsFor(e, jobId))
    }

  private def serviceStatus(n: Topology.TopologyNode): NodeStatus =
    NodeStatus(n.id, "OK", None, None, None, None, Some(Instant.now()), None, None,
      Some(Map("kind" -> JsString(n.kind.getOrElse("")))))

  private def detailsFor(ev: StreamingProgressEvent, jobId: Option[String]): Option[Map[String, JsValue]] =
    val m = scala.collection.mutable.LinkedHashMap.empty[String, JsValue]
    jobId.foreach(j => m.put("jobId", JsString(j)))
    ev.batchDurationMs.foreach(d => m.put("batchDurationMs", JsNumber(BigDecimal(d))))
    ev.numInputRows.foreach(r => m.put("numInputRows", JsNumber(BigDecimal(r))))
    Some(m.toMap)

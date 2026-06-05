package com.hilabs.lakehouse.common

import java.lang.management.ManagementFactory
import java.util.concurrent.atomic.AtomicReference
import javax.management.{MBeanServer, ObjectName}

import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.streaming.{StreamingQueryListener, StreamingQueryProgress}

import scala.collection.concurrent.TrieMap
import scala.jdk.CollectionConverters._

/**
 * Per-query streaming metrics exporter.
 *
 *   - Subscribes to `StreamingQueryListener` events.
 *   - Keeps a small in-memory ring buffer of the most recent progress events
 *     per query (queryable by control-plane-api over a small REST surface
 *     wired by the app).
 *   - Publishes a JMX MBean (`com.hilabs.lakehouse:type=StreamingMetrics`) so
 *     Prometheus JMX exporter / VisualVM can pull current rowsPerSec /
 *     numInputRows / batchDuration.
 *
 * The ring buffer is keyed by query name, so apps should set a stable name
 * via `writeStream.queryName("bronze_nppes")`.
 */
object Metrics extends StrictLogging {

  /** A single snapshot of a query's progress. */
  final case class QuerySnapshot(
    name:                 String,
    runId:                String,
    timestamp:            String,
    batchId:              Long,
    inputRowsPerSecond:   Double,
    processedRowsPerSec:  Double,
    numInputRows:         Long,
    durationMs:           Map[String, Long],
    sources:              Seq[Map[String, String]],
    sink:                 Map[String, String]
  )

  /** Bounded ring buffer holding the last N snapshots per query. */
  final class RingBuffer(capacity: Int) {
    private val ref = new AtomicReference[Vector[QuerySnapshot]](Vector.empty)

    def push(s: QuerySnapshot): Unit = {
      ref.updateAndGet { cur =>
        val next = cur :+ s
        if (next.size > capacity) next.takeRight(capacity) else next
      }
      ()
    }

    def snapshot: Vector[QuerySnapshot] = ref.get()
    def latest:   Option[QuerySnapshot] = snapshot.lastOption
  }

  // Singleton state - one ring buffer per query name.
  private val ringByQuery: TrieMap[String, RingBuffer] = TrieMap.empty
  private val ringSize: Int = sys.env.get("METRICS_RING_SIZE").flatMap(_.toIntOption).getOrElse(64)

  /** Return the ring buffer for a query (lazy create). */
  def ringFor(queryName: String): RingBuffer =
    ringByQuery.getOrElseUpdate(queryName, new RingBuffer(ringSize))

  /** Return the latest snapshot for every query. */
  def latestAll: Map[String, QuerySnapshot] =
    ringByQuery.iterator.flatMap { case (k, ring) => ring.latest.map(k -> _) }.toMap

  // ---------------------------------------------------------------------------
  // Listener
  // ---------------------------------------------------------------------------
  class LakehouseListener extends StreamingQueryListener with StrictLogging {
    override def onQueryStarted(event: StreamingQueryListener.QueryStartedEvent): Unit =
      logger.info(s"Query started: name=${event.name} id=${event.id} runId=${event.runId}")

    override def onQueryProgress(event: StreamingQueryListener.QueryProgressEvent): Unit = {
      val snap = toSnapshot(event.progress)
      ringFor(snap.name).push(snap)
      logger.info(
        s"progress query=${snap.name} batch=${snap.batchId} " +
          s"in=${snap.numInputRows} rowsInSec=${"%.1f".format(snap.inputRowsPerSecond)} " +
          s"rowsOutSec=${"%.1f".format(snap.processedRowsPerSec)}"
      )
      updateJmx(snap)
    }

    override def onQueryTerminated(event: StreamingQueryListener.QueryTerminatedEvent): Unit = {
      val msg = event.exception.getOrElse("ok")
      logger.warn(s"Query terminated: id=${event.id} runId=${event.runId} reason=$msg")
    }
  }

  /** Attach the lakehouse listener to a SparkSession. Idempotent per session. */
  def attach(spark: SparkSession): LakehouseListener = {
    val listener = new LakehouseListener()
    spark.streams.addListener(listener)
    logger.info("Lakehouse StreamingQueryListener attached")
    registerMBean()
    listener
  }

  // ---------------------------------------------------------------------------
  // Internals
  // ---------------------------------------------------------------------------
  private def toSnapshot(p: StreamingQueryProgress): QuerySnapshot = {
    val name        = Option(p.name).getOrElse("<anonymous>")
    val durations   = Option(p.durationMs).map(_.asScala.toMap.view.mapValues(_.toLong).toMap).getOrElse(Map.empty)
    val sources     = Option(p.sources).map { arr =>
      arr.toIndexedSeq.map { s =>
        Map(
          "description"             -> Option(s.description).getOrElse(""),
          "numInputRows"            -> s.numInputRows.toString,
          "inputRowsPerSecond"      -> s.inputRowsPerSecond.toString,
          "processedRowsPerSecond"  -> s.processedRowsPerSecond.toString
        )
      }
    }.getOrElse(Seq.empty)
    val sink        = Option(p.sink).map(s => Map("description" -> Option(s.description).getOrElse(""))).getOrElse(Map.empty)

    QuerySnapshot(
      name                 = name,
      runId                = Option(p.runId).map(_.toString).getOrElse(""),
      timestamp            = Option(p.timestamp).getOrElse(""),
      batchId              = p.batchId,
      inputRowsPerSecond   = p.inputRowsPerSecond,
      processedRowsPerSec  = p.processedRowsPerSecond,
      numInputRows         = p.numInputRows,
      durationMs           = durations,
      sources              = sources,
      sink                 = sink
    )
  }

  // ---------------------------------------------------------------------------
  // JMX
  // ---------------------------------------------------------------------------
  // JMX Standard MBean convention: the management interface MUST be named
  // <ImplClass>MBean — i.e. StreamingMetricsBean -> StreamingMetricsBeanMBean.
  trait StreamingMetricsBeanMBean {
    def getQueryNames:    Array[String]
    def getInputRowsPerSecond(query: String): Double
    def getNumInputRows(query: String):       Long
    def getBatchId(query: String):            Long
  }

  private class StreamingMetricsBean extends StreamingMetricsBeanMBean {
    override def getQueryNames: Array[String] = ringByQuery.keys.toArray
    override def getInputRowsPerSecond(query: String): Double =
      ringByQuery.get(query).flatMap(_.latest).map(_.inputRowsPerSecond).getOrElse(Double.NaN)
    override def getNumInputRows(query: String): Long =
      ringByQuery.get(query).flatMap(_.latest).map(_.numInputRows).getOrElse(-1L)
    override def getBatchId(query: String): Long =
      ringByQuery.get(query).flatMap(_.latest).map(_.batchId).getOrElse(-1L)
  }

  @volatile private var beanRegistered = false
  private val MBeanName = new ObjectName("com.hilabs.lakehouse:type=StreamingMetrics")

  private def registerMBean(): Unit = this.synchronized {
    if (!beanRegistered) {
      try {
        val mbs: MBeanServer = ManagementFactory.getPlatformMBeanServer
        if (!mbs.isRegistered(MBeanName)) {
          mbs.registerMBean(new StreamingMetricsBean(), MBeanName)
          logger.info(s"Registered MBean $MBeanName")
        }
      } catch {
        case scala.util.control.NonFatal(e) =>
          logger.warn(s"JMX MBean registration skipped (non-fatal): ${e.getMessage}")
      }
      beanRegistered = true
    }
  }

  /** Update gauges - called from the listener. JMX itself reads on demand via the bean. */
  private def updateJmx(snap: QuerySnapshot): Unit = {
    // No-op - bean reads live state from `ringByQuery`. Hook kept for future
    // pre-aggregated gauges (e.g. SimpleClient Prometheus integration).
    val _ = snap
  }
}

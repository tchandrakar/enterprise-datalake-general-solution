package com.hilabs.producer.service

import com.hilabs.audit.AuditService
import com.hilabs.producer.config.ProducerConfig
import com.hilabs.producer.model.PointerMessage
import org.apache.kafka.clients.producer.{Callback, KafkaProducer, ProducerRecord, RecordMetadata}
import org.slf4j.LoggerFactory
import play.api.libs.json.Json

import java.nio.charset.StandardCharsets
import java.util.NoSuchElementException
import javax.inject.{Inject, Singleton}
import scala.collection.mutable
import scala.concurrent.{Future, Promise}

/**
 * Serializes the envelope to JSON, picks the topic from the dataset_id -> topic table in
 * [[ProducerConfig]], and sends with key = `dataset_id/event_id`.
 *
 * Keeps a bounded in-memory ring buffer of the last N sent events so the `/api/v1/status`
 * endpoint can display recent activity without depending on external systems.
 */
trait EventPublisher:
  /** Publish the envelope; the Future completes when Kafka acks (acks=all) or the send fails. */
  def publish(msg: PointerMessage): Future[RecordMetadata]

  /** Snapshot of the most-recent sends (newest first), for the status endpoint. */
  def recent(): Seq[EventPublisher.RecentSend]

object EventPublisher:
  private[service] val ServiceName = "producer-svc"

  /** One entry in the recent-sends ring buffer surfaced by `/api/v1/status`. */
  final case class RecentSend(
      message: PointerMessage,
      topic: String,
      success: Boolean,
      error: Option[String]
  )

@Singleton
final class EventPublisherImpl @Inject() (
    producer: KafkaProducer[String, String],
    config: ProducerConfig,
    audit: AuditService
) extends EventPublisher:

  import EventPublisher.*

  private val log = LoggerFactory.getLogger(classOf[EventPublisherImpl])

  // Newest-first bounded deque; all access guarded by `recentLock`.
  private val recentBuf = mutable.ArrayDeque.empty[RecentSend]
  private val recentLock = new AnyRef

  override def publish(msg: PointerMessage): Future[RecordMetadata] =
    val topic = topicForDataset(msg.datasetId)
    val key = s"${msg.datasetId}/${msg.eventId}"
    val value = Json.stringify(Json.toJson(msg))

    val record = new ProducerRecord[String, String](topic, key, value)
    val _ = record.headers().add("schema_version", msg.schemaVersion.getBytes(StandardCharsets.UTF_8))
    val _ = record.headers().add("dataset_id", msg.datasetId.getBytes(StandardCharsets.UTF_8))
    val _ = record.headers().add("event_id", msg.eventId.getBytes(StandardCharsets.UTF_8))

    log.info(
      "Publishing pointer dataset={} event_id={} -> topic={}",
      msg.datasetId,
      msg.eventId,
      topic
    )

    val promise = Promise[RecordMetadata]()
    val callback: Callback = (metadata: RecordMetadata, err: Exception) =>
      if err != null then
        log.error(
          "Kafka publish failed dataset={} event_id={} topic={}",
          msg.datasetId,
          msg.eventId,
          topic,
          err
        )
        recordResult(RecentSend(msg, topic, success = false, Some(err.getMessage)))
        audit.logEvent(
          ServiceName,
          "POINTER_PUBLISH_FAILED",
          "ERROR",
          Some(msg.datasetId),
          Some(topic),
          Some(auditPayload(msg, topic, None, None, Some(err.getMessage)))
        )
        val _ = promise.failure(err)
      else
        val partition = metadata.partition().toLong
        val offset = metadata.offset()
        log.info(
          "Kafka publish ok dataset={} event_id={} topic={} partition={} offset={}",
          msg.datasetId,
          msg.eventId,
          topic,
          partition,
          offset
        )
        recordResult(RecentSend(msg, topic, success = true, None))
        audit.logEvent(
          ServiceName,
          "POINTER_PUBLISHED",
          "INFO",
          Some(msg.datasetId),
          Some(topic),
          Some(auditPayload(msg, topic, Some(partition), Some(offset), None))
        )
        val _ = promise.success(metadata)
    val _ = producer.send(record, callback)
    promise.future

  /** Flattened envelope view persisted as the `audit_event.payload` JSONB (raw JSON text). */
  private def auditPayload(
      msg: PointerMessage,
      topic: String,
      partition: Option[Long],
      offset: Option[Long],
      error: Option[String]
  ): String =
    val base = Json.obj(
      "eventId" -> msg.eventId,
      "datasetId" -> msg.datasetId,
      "datasetVersion" -> msg.datasetVersion,
      "s3Path" -> msg.s3Path,
      "format" -> msg.format,
      "ingestMode" -> msg.ingestMode.wire,
      "rowCountHint" -> msg.rowCountHint,
      "checksumMd5" -> msg.checksumMd5,
      "producerId" -> msg.producerId,
      "topic" -> topic
    )
    val extras = Json.obj() ++
      partition.fold(Json.obj())(p => Json.obj("kafkaPartition" -> p)) ++
      offset.fold(Json.obj())(o => Json.obj("kafkaOffset" -> o)) ++
      error.fold(Json.obj())(e => Json.obj("error" -> e))
    Json.stringify(base ++ extras)

  private def topicForDataset(datasetId: String): String =
    config.topics.get(datasetId) match
      case Some(t) if t.trim.nonEmpty => t
      case _ =>
        throw new NoSuchElementException(s"No kafka topic mapped for dataset_id=$datasetId")

  private def recordResult(rs: RecentSend): Unit =
    recentLock.synchronized {
      val _ = recentBuf.prepend(rs)
      while recentBuf.size > config.status.recentEventBuffer do
        val _ = recentBuf.removeLast()
    }

  override def recent(): Seq[RecentSend] =
    recentLock.synchronized(recentBuf.toSeq)

package com.hilabs.lakehouse.control.service

import com.hilabs.lakehouse.control.config.{KafkaAdminProvider, KafkaProps}
import com.hilabs.lakehouse.control.exception.{BadRequestException, NotFoundException, UpstreamException}
import com.hilabs.lakehouse.control.models.{KafkaLag, KafkaMessage, KafkaTopicInfo}
import jakarta.inject.{Inject, Singleton}
import org.apache.kafka.clients.admin.{AdminClient, ListOffsetsResult, OffsetSpec}
import org.apache.kafka.clients.consumer.{ConsumerConfig, KafkaConsumer}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.slf4j.LoggerFactory
import play.api.libs.json.{JsString, JsValue, Json}

import java.nio.charset.StandardCharsets
import java.time.{Duration, Instant}
import java.util.Properties
import java.util.concurrent.{ExecutionException, TimeUnit, TimeoutException}
import scala.jdk.CollectionConverters.*

/** Kafka admin helpers + topic peek (was Java `KafkaService`). */
trait KafkaService:
  def registeredTopics(): Set[String]
  def listTopics(): List[KafkaTopicInfo]
  def describeTopic(name: String): KafkaTopicInfo
  def peek(topic: String, limit: Int): List[KafkaMessage]
  def lag(topic: String): KafkaLag

object KafkaService:
  /** Pure-function partition-lag math (floors at 0); used by lag() + unit tests. */
  def computePartitionLag(endOffset: Long, committedOffset: Long): Long =
    if endOffset < 0 || committedOffset < 0 then
      throw new BadRequestException("offsets must be >= 0")
    math.max(0L, endOffset - committedOffset)

@Singleton
class KafkaServiceImpl @Inject() (adminProvider: KafkaAdminProvider, props: KafkaProps)
    extends KafkaService:

  private val log = LoggerFactory.getLogger(classOf[KafkaServiceImpl])
  private def admin: AdminClient = adminProvider.admin
  private def timeout: Long = props.admin.requestTimeoutMs

  override def registeredTopics(): Set[String] =
    props.topics.values.to(scala.collection.immutable.ListSet)

  // ---- topic info / list ----------------------------------------------------

  override def listTopics(): List[KafkaTopicInfo] =
    try
      val names = admin.listTopics().names().get(timeout, TimeUnit.MILLISECONDS).asScala.toSet
      val shown = registeredTopics() ++ names.filter(_.startsWith("ingest.events."))
      shown.toList.flatMap { n =>
        try Some(describeTopic(n))
        catch case _: NotFoundException =>
          log.debug("Topic {} declared but not yet created", n); None
      }
    catch
      case ie: InterruptedException =>
        Thread.currentThread().interrupt()
        throw new UpstreamException("kafka", "interrupted listing topics", ie)
      case e @ (_: ExecutionException | _: TimeoutException) =>
        throw new UpstreamException("kafka", "list topics failed: " + e.getMessage, e)

  override def describeTopic(name: String): KafkaTopicInfo =
    try
      val desc = admin.describeTopics(List(name).asJava).topicNameValues().get(name)
        .get(timeout, TimeUnit.MILLISECONDS)
      val parts = desc.partitions().asScala.toList

      val earliestSpec = parts.map(p => new TopicPartition(name, p.partition()) -> OffsetSpec.earliest()).toMap
      val latestSpec = parts.map(p => new TopicPartition(name, p.partition()) -> OffsetSpec.latest()).toMap
      val earliest = admin.listOffsets(earliestSpec.asJava).all().get(timeout, TimeUnit.MILLISECONDS)
      val latest = admin.listOffsets(latestSpec.asJava).all().get(timeout, TimeUnit.MILLISECONDS)

      var minE = Long.MaxValue
      var maxL = Long.MinValue
      var totalMessages = 0L
      val replicationFactor = if parts.isEmpty then 0 else parts.head.replicas().size()
      val partOut = parts.map { p =>
        val tp = new TopicPartition(name, p.partition())
        val e = earliest.get(tp).offset()
        val l = latest.get(tp).offset()
        minE = math.min(minE, e)
        maxL = math.max(maxL, l)
        totalMessages += math.max(0L, l - e)
        KafkaTopicInfo.PartitionInfo(
          p.partition(),
          Option(p.leader()).map(_.id()),
          p.replicas().asScala.toList.map(_.id()),
          p.isr().asScala.toList.map(_.id()),
          Some(e), Some(l))
      }
      KafkaTopicInfo(
        name, Some(parts.size), Some(replicationFactor),
        Map.empty, // configs deliberately omitted (parity with Java)
        partOut, Some(totalMessages),
        if minE == Long.MaxValue then None else Some(minE),
        if maxL == Long.MinValue then None else Some(maxL))
    catch
      case ie: InterruptedException =>
        Thread.currentThread().interrupt()
        throw new UpstreamException("kafka", "interrupted describing topic", ie)
      case ee: ExecutionException =>
        if ee.getCause.isInstanceOf[UnknownTopicOrPartitionException] then
          throw new NotFoundException("topic not found: " + name)
        throw new UpstreamException("kafka", s"describe topic $name failed: ${ee.getMessage}", ee)
      case te: TimeoutException =>
        throw new UpstreamException("kafka", s"describe topic $name timed out", te)

  // ---- peek -----------------------------------------------------------------

  override def peek(topic: String, limit: Int): List[KafkaMessage] =
    val cap = math.max(1, math.min(limit, props.peek.maxRecords))
    val out = scala.collection.mutable.ListBuffer.empty[KafkaMessage]

    val p = new Properties()
    p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, props.bootstrapServers)
    p.put(ConsumerConfig.GROUP_ID_CONFIG, "control-plane-peek")
    p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false")
    p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, classOf[ByteArrayDeserializer].getName)
    p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, classOf[ByteArrayDeserializer].getName)
    p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, Integer.valueOf(cap))
    p.put(ConsumerConfig.CLIENT_ID_CONFIG, "control-plane-peek-" + System.nanoTime())
    p.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, Integer.valueOf(props.peek.pollTimeoutMs.toInt + 2000))

    val consumer = new KafkaConsumer[Array[Byte], Array[Byte]](p)
    try
      val parts =
        try consumer.partitionsFor(topic).asScala.toList.map(pi => new TopicPartition(pi.topic(), pi.partition()))
        catch case _: Exception => throw new NotFoundException("topic not found: " + topic)
      consumer.assign(parts.asJava)
      val endOffsets = consumer.endOffsets(parts.asJava, Duration.ofMillis(props.peek.pollTimeoutMs)).asScala
      parts.foreach { tp =>
        val end = endOffsets.get(tp).map(_.longValue).getOrElse(0L)
        val start = math.max(0L, end - math.max(1, cap))
        consumer.seek(tp, start)
      }
      val deadline = System.currentTimeMillis() + props.peek.pollTimeoutMs
      while out.size < cap && System.currentTimeMillis() < deadline do
        val recs = consumer.poll(Duration.ofMillis(200))
        val it = recs.iterator()
        while it.hasNext && out.size < cap do out += toMessage(it.next())
      out.toList
    catch
      case e: NotFoundException => throw e
      case e: Exception => throw new UpstreamException("kafka", s"peek $topic failed: ${e.getMessage}", e)
    finally consumer.close()

  private def toMessage(r: org.apache.kafka.clients.consumer.ConsumerRecord[Array[Byte], Array[Byte]]): KafkaMessage =
    val key = Option(r.key()).map(new String(_, StandardCharsets.UTF_8))
    val value = decodeJsonOrString(r.value())
    val headers =
      Option(r.headers()).map(_.asScala.iterator.map { h =>
        h.key() -> (if h.value() == null then "" else new String(h.value(), StandardCharsets.UTF_8))
      }.toMap).getOrElse(Map.empty)
    KafkaMessage(r.topic(), r.partition(), r.offset(),
      Some(Instant.ofEpochMilli(r.timestamp())), key, value, headers)

  private def decodeJsonOrString(v: Array[Byte]): Option[JsValue] =
    if v == null then None
    else
      val s = new String(v, StandardCharsets.UTF_8)
      try Some(Json.parse(s)) catch case _: Exception => Some(JsString(s))

  // ---- lag ------------------------------------------------------------------

  override def lag(topic: String): KafkaLag =
    try
      val desc =
        try admin.describeTopics(List(topic).asJava).topicNameValues().get(topic)
          .get(timeout, TimeUnit.MILLISECONDS)
        catch case ee: ExecutionException =>
          if ee.getCause.isInstanceOf[UnknownTopicOrPartitionException] then
            throw new NotFoundException("topic not found: " + topic)
          throw ee

      val latestSpec = desc.partitions().asScala.toList
        .map(p => new TopicPartition(topic, p.partition()) -> OffsetSpec.latest()).toMap
      val latest = admin.listOffsets(latestSpec.asJava).all().get(timeout, TimeUnit.MILLISECONDS)

      val groups = admin.listConsumerGroups().all().get(timeout, TimeUnit.MILLISECONDS).asScala.toList

      var topicTotalLag = 0L
      val groupLags = scala.collection.mutable.ListBuffer.empty[KafkaLag.GroupLag]

      groups.foreach { g =>
        val gid = g.groupId()
        val offsetsOpt =
          try Some(admin.listConsumerGroupOffsets(gid).partitionsToOffsetAndMetadata()
            .get(timeout, TimeUnit.MILLISECONDS).asScala)
          catch case _: Exception => None
        offsetsOpt.foreach { offsets =>
          val filtered = offsets.filter { case (tp, _) => tp.topic() == topic }
          if filtered.nonEmpty then
            var groupTotal = 0L
            val partLags = filtered.toList.map { case (tp, oam) =>
              val endOff = latest.asScala.get(tp).map(_.offset())
                .getOrElse(new ListOffsetsResult.ListOffsetsResultInfo(0L, 0L, java.util.Optional.empty()).offset())
              val committed = oam.offset()
              val l = KafkaService.computePartitionLag(endOff, committed)
              groupTotal += l
              KafkaLag.PartitionLag(tp.partition(), Some(committed), Some(endOff), Some(l))
            }
            topicTotalLag += groupTotal
            val state =
              try admin.describeConsumerGroups(List(gid).asJava).describedGroups().get(gid)
                .get(timeout, TimeUnit.MILLISECONDS).state().toString
              catch case _: Exception => "UNKNOWN"
            groupLags += KafkaLag.GroupLag(gid, state, Some(groupTotal), partLags)
        }
      }
      KafkaLag(topic, Some(topicTotalLag), groupLags.toList)
    catch
      case e: NotFoundException => throw e
      case ie: InterruptedException =>
        Thread.currentThread().interrupt()
        throw new UpstreamException("kafka", "interrupted computing lag", ie)
      case e @ (_: ExecutionException | _: TimeoutException) =>
        throw new UpstreamException("kafka", s"lag $topic failed: ${e.getMessage}", e)

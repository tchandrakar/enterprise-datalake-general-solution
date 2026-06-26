package com.hilabs.lakehouse.control.config

import jakarta.inject.{Inject, Singleton}
import org.apache.kafka.clients.admin.{AdminClient, AdminClientConfig}
import org.slf4j.LoggerFactory
import play.api.inject.ApplicationLifecycle

import java.util.Properties
import scala.concurrent.Future

/**
 * Singleton Kafka [[AdminClient]] used by `KafkaService` for topic metadata,
 * consumer-group offsets and lag math — a port of the Java `KafkaAdminClientBean`.
 * Closed on application shutdown.
 */
@Singleton
class KafkaAdminProvider @Inject() (props: KafkaProps, lifecycle: ApplicationLifecycle):
  private val log = LoggerFactory.getLogger(classOf[KafkaAdminProvider])

  val admin: AdminClient =
    val p = new Properties()
    p.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, props.bootstrapServers)
    p.put(AdminClientConfig.CLIENT_ID_CONFIG, "control-plane-api-admin")
    p.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, props.admin.requestTimeoutMs.toInt)
    log.info("Kafka AdminClient created bootstrap={}", props.bootstrapServers)
    AdminClient.create(p)

  lifecycle.addStopHook { () =>
    try admin.close() catch case _: Exception => ()
    Future.successful(())
  }

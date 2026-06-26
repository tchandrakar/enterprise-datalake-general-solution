package com.hilabs.lakehouse.control.service

import com.hilabs.lakehouse.control.config.{AppProps, ProducerProps, SparkProps, TrinoProps}
import com.hilabs.lakehouse.control.models.Settings
import jakarta.inject.{Inject, Singleton}
import play.api.Environment

import scala.collection.immutable.ListMap

/** Builds the /api/v1/settings payload (was Java `SettingsService`). */
trait SettingsService:
  def settings(): Settings
  /** Active "profiles" string (Play has no Spring profiles; we report the mode). */
  def activeProfiles: List[String]

@Singleton
class SettingsServiceImpl @Inject() (
    env: Environment,
    iceberg: IcebergService,
    kafka: KafkaService,
    trinoProps: TrinoProps,
    sparkProps: SparkProps,
    producerProps: ProducerProps,
    appProps: AppProps
) extends SettingsService:

  override def activeProfiles: List[String] = List(env.mode.toString.toLowerCase)

  override def settings(): Settings =
    val services = ListMap(
      "trinoJdbc" -> trinoProps.jdbc.url,
      "sparkMasterRest" -> sparkProps.master.url,
      "sparkMasterUi" -> sparkProps.master.webUi,
      "producerSvc" -> producerProps.baseUrl,
      "openApi" -> "/api/openapi"
    )
    Settings(
      app = appProps.name,
      version = appProps.version,
      profile = activeProfiles.mkString(","),
      pollIntervalMs = Some(appProps.pollIntervalMs),
      queryMaxRows = Some(trinoProps.query.maxLimit),
      kafkaTopics = kafka.registeredTopics().toList,
      namespaces = iceberg.listNamespaces(),
      services = services
    )

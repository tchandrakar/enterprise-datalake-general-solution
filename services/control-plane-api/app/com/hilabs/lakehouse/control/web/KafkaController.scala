package com.hilabs.lakehouse.control.web

import com.hilabs.lakehouse.control.models.JsonFormats.given
import com.hilabs.lakehouse.control.service.KafkaService
import jakarta.inject.{Inject, Singleton}
import play.api.libs.json.Json
import play.api.mvc.{AbstractController, ControllerComponents}

import scala.concurrent.{ExecutionContext, Future}

/** Kafka inspector endpoints (was Java `KafkaController`). AdminClient/Consumer
 *  calls block, so each runs off the request thread via `Future`. */
@Singleton
class KafkaController @Inject() (cc: ControllerComponents, kafka: KafkaService)(using ec: ExecutionContext)
    extends AbstractController(cc):

  def topics = Action.async {
    Future(kafka.listTopics()).map(list => Ok(Json.toJson(list)))
  }

  def describe(topic: String) = Action.async {
    Future(kafka.describeTopic(topic)).map(t => Ok(Json.toJson(t)))
  }

  def peek(topic: String, limit: Int) = Action.async {
    Future(kafka.peek(topic, limit)).map(list => Ok(Json.toJson(list)))
  }

  def lag(topic: String) = Action.async {
    Future(kafka.lag(topic)).map(l => Ok(Json.toJson(l)))
  }

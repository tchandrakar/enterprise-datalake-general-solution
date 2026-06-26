package com.hilabs.lakehouse.control.service

import com.hilabs.lakehouse.control.config.SparkProps
import com.hilabs.lakehouse.control.exception.UpstreamException
import jakarta.inject.{Inject, Singleton}
import org.slf4j.LoggerFactory
import play.api.libs.json.*
import play.api.libs.ws.{WSClient, WSResponse}
import play.api.libs.ws.JsonBodyWritables.*
import play.api.libs.ws.DefaultBodyWritables.*

import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future}

object SparkMasterClient:
  /** REST-submit request envelope (mirrors the Java record). */
  final case class SubmitRequest(
      appName: String,
      appResource: String,
      mainClass: Option[String],
      appArgs: List[String],
      masterUrl: String,
      sparkVersion: String,
      eventLogDir: Option[String],
      extraSparkProps: Map[String, JsValue],
      envVars: Map[String, String]
  )

  /** Static builder (used by tests + createSubmission) for the submit JSON. */
  def buildSubmitEnvelope(req: SubmitRequest): JsObject =
    var sparkProperties = Json.obj(
      "spark.master" -> req.masterUrl,
      "spark.app.name" -> req.appName,
      "spark.submit.deployMode" -> "cluster",
      "spark.driver.supervise" -> "true"
    )
    req.eventLogDir.foreach { dir =>
      sparkProperties = sparkProperties ++ Json.obj(
        "spark.eventLog.enabled" -> "true",
        "spark.eventLog.dir" -> dir
      )
    }
    sparkProperties = sparkProperties ++ JsObject(req.extraSparkProps)

    Json.obj(
      "action" -> "CreateSubmissionRequest",
      "appResource" -> req.appResource,
      "clientSparkVersion" -> req.sparkVersion,
      "mainClass" -> req.mainClass,
      "appArgs" -> req.appArgs,
      "environmentVariables" -> JsObject(req.envVars.view.mapValues(JsString(_)).toMap),
      "sparkProperties" -> sparkProperties
    )

/**
 * Talks to the Spark Standalone master via Play WS:
 *  - REST submit API (`/v1/submissions/create|status|kill`) on the 6066 port.
 *  - Master Web UI (`/json/`) on 8080 — for the running-apps list.
 *
 * A 1:1 port of the Java `SparkMasterClient`; the WebClient text/json quirk is
 * handled by parsing the WS response body as JSON regardless of Content-Type.
 */
@Singleton
class SparkMasterClient @Inject() (ws: WSClient, sparkProps: SparkProps)(using ec: ExecutionContext):
  import SparkMasterClient.*

  private val log = LoggerFactory.getLogger(classOf[SparkMasterClient])
  private val timeout = sparkProps.master.timeoutMs.millis

  private def restUrl(path: String): String = sparkProps.master.url + path
  private def uiUrl(path: String): String = sparkProps.master.webUi + path

  /** Parse the body as JSON irrespective of the (possibly text/json) Content-Type. */
  private def asJson(r: WSResponse): JsValue = Json.parse(r.body)

  def listAppsViaUi(): Future[Option[JsValue]] =
    ws.url(uiUrl("/json/")).withRequestTimeout(timeout).get()
      .map(r => Some(asJson(r)))
      .recover { case e =>
        log.debug("Spark master /json/ failed: {}", e.toString)
        None
      }

  def getSubmissionStatus(submissionId: String): Future[JsValue] =
    ws.url(restUrl(s"/v1/submissions/status/$submissionId")).withRequestTimeout(timeout).get()
      .map(asJson)
      .recover { case e =>
        log.debug("status submission {} -> {}", submissionId, e.toString)
        Json.obj("action" -> "SubmissionStatusResponse", "success" -> false, "message" -> e.toString)
      }

  def killSubmission(submissionId: String): Future[JsValue] =
    ws.url(restUrl(s"/v1/submissions/kill/$submissionId")).withRequestTimeout(timeout)
      .post("")
      .map(asJson)
      .recover { case e =>
        throw new UpstreamException("spark-master", "kill failed: " + e.toString, e)
      }

  def createSubmission(req: SubmitRequest): Future[JsValue] =
    ws.url(restUrl("/v1/submissions/create")).withRequestTimeout(timeout)
      .addHttpHeaders("Content-Type" -> "application/json")
      .post(buildSubmitEnvelope(req))
      .map(asJson)
      .recover { case e =>
        throw new UpstreamException("spark-master", "submit failed: " + e.toString, e)
      }

  /** Project the master /json/ payload to name -> { id, state, submitdate, ... }. */
  def indexAppsByName(root: Option[JsValue]): Map[String, JsObject] =
    root match
      case Some(r) if (r \ "activeapps").toOption.exists(_.isInstanceOf[JsArray]) =>
        (r \ "activeapps").as[JsArray].value.iterator.map { n =>
          val name = (n \ "name").asOpt[String].getOrElse("(no-name)")
          val m = Json.obj(
            "id" -> (n \ "id").asOpt[String],
            "name" -> (n \ "name").asOpt[String],
            "user" -> (n \ "user").asOpt[String],
            "memoryperslave" -> (n \ "memoryperslave").asOpt[Long].getOrElse(0L),
            "submitdate" -> (n \ "submitdate").asOpt[String],
            "state" -> (n \ "state").asOpt[String],
            "duration" -> (n \ "duration").asOpt[Long].getOrElse(0L)
          )
          name -> m
        }.toMap
      case _ => Map.empty

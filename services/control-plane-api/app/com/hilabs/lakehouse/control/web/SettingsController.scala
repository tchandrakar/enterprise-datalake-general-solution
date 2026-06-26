package com.hilabs.lakehouse.control.web

import com.hilabs.lakehouse.control.models.JsonFormats.given
import com.hilabs.lakehouse.control.service.{IcebergService, SettingsService}
import jakarta.inject.{Inject, Singleton}
import play.api.libs.json.Json
import play.api.mvc.{AbstractController, ControllerComponents}

import scala.collection.immutable.ListMap
import scala.concurrent.{ExecutionContext, Future}

/** Settings / catalog-info / env endpoints (was Java `SettingsController`). */
@Singleton
class SettingsController @Inject() (
    cc: ControllerComponents,
    settings: SettingsService,
    iceberg: IcebergService
)(using ec: ExecutionContext) extends AbstractController(cc):

  def settingsInfo = Action.async {
    Future(settings.settings()).map(s => Ok(Json.toJson(s)))
  }

  def catalogInfo = Action.async {
    Future(iceberg.catalogInfo()).map(c => Ok(Json.toJson(c)))
  }

  def envInfo = Action {
    val out = ListMap(
      "profiles" -> Json.toJson(settings.activeProfiles),
      "javaVersion" -> Json.toJson(System.getProperty("java.version")),
      "javaVendor" -> Json.toJson(System.getProperty("java.vendor")),
      "os" -> Json.toJson(System.getProperty("os.name") + " " + System.getProperty("os.version")),
      "arch" -> Json.toJson(System.getProperty("os.arch")),
      "availableProcessors" -> Json.toJson(Runtime.getRuntime.availableProcessors())
    )
    Ok(Json.toJson(out))
  }

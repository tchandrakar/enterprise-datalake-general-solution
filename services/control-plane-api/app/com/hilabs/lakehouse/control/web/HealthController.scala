package com.hilabs.lakehouse.control.web

import jakarta.inject.{Inject, Singleton}
import play.api.libs.json.Json
import play.api.mvc.{AbstractController, ControllerComponents}

/**
 * Health endpoints. `/api/v1/health` is the app probe; `/actuator/health`
 * is the actuator-style probe the docker-compose / Makefile health-check hits
 * (it must return `{"status":"UP"}`).
 */
@Singleton
class HealthController @Inject() (cc: ControllerComponents) extends AbstractController(cc):

  def health = Action {
    Ok(Json.obj("status" -> "UP", "service" -> "control-plane-api"))
  }

  def actuatorHealth = Action {
    Ok(Json.obj("status" -> "UP"))
  }

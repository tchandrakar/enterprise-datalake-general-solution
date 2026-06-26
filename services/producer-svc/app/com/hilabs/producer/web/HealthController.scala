package com.hilabs.producer.web

import play.api.libs.json.Json
import play.api.mvc.*

import javax.inject.{Inject, Singleton}

/**
 * Minimal health probe. docker-compose / the Makefile health-check `GET /actuator/health`
 * and expect `{"status":"UP"}` — Play has no Spring Actuator, so we serve it explicitly.
 */
@Singleton
final class HealthController @Inject() (cc: ControllerComponents) extends AbstractController(cc):

  def health(): Action[AnyContent] = Action {
    Ok(Json.obj("status" -> "UP"))
  }

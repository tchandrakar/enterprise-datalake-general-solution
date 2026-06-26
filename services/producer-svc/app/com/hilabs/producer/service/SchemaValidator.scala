package com.hilabs.producer.service

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.hilabs.producer.model.PointerMessage
import com.networknt.schema.{JsonSchema, JsonSchemaFactory, SchemaValidatorsConfig, SpecVersion}
import org.slf4j.LoggerFactory
import play.api.Environment
import play.api.libs.json.Json

import java.io.InputStream
import javax.inject.{Inject, Singleton}
import scala.jdk.CollectionConverters.*

/**
 * JSON-Schema validation of the outgoing envelope against the embedded
 * `schemas/pointer-message.schema.json`. Failing validation aborts publish — the file is
 * moved to `_failed/` so the operator can see why.
 *
 * play-json is the single source of truth for the wire shape: the envelope is rendered to a
 * JSON string with [[PointerMessage]]'s `Writes`, then parsed into a Jackson tree purely so
 * the com.networknt validator (which speaks Jackson) can check it.
 */
trait SchemaValidator:
  /** Validate; throws [[SchemaValidator.PointerSchemaException]] on any schema violation. */
  def validateOrThrow(msg: PointerMessage): Unit

object SchemaValidator:
  val SchemaClasspath: String = "schemas/pointer-message.schema.json"

  /** Thrown when a built envelope fails schema validation. */
  final class PointerSchemaException(message: String) extends RuntimeException(message)

@Singleton
final class SchemaValidatorImpl @Inject() (environment: Environment) extends SchemaValidator:

  private val log = LoggerFactory.getLogger(classOf[SchemaValidatorImpl])
  private val mapper = new ObjectMapper()

  private val schema: JsonSchema =
    val cfg = new SchemaValidatorsConfig()
    cfg.setFailFast(false)
    val factory = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V7)
    val in: InputStream =
      Option(environment.classLoader.getResourceAsStream(SchemaValidator.SchemaClasspath))
        .getOrElse(
          throw new IllegalStateException(
            s"pointer-message schema not found on classpath at ${SchemaValidator.SchemaClasspath}"
          )
        )
    try
      val s = factory.getSchema(in, cfg)
      log.info("Loaded pointer-message schema from classpath:{}", SchemaValidator.SchemaClasspath)
      s
    finally in.close()

  override def validateOrThrow(msg: PointerMessage): Unit =
    val node: JsonNode = mapper.readTree(Json.stringify(Json.toJson(msg)))
    val errors = schema.validate(node).asScala
    if errors.nonEmpty then
      val joined = errors.map(_.getMessage).mkString("; ")
      throw new SchemaValidator.PointerSchemaException(
        s"PointerMessage failed JSON-schema validation: $joined"
      )

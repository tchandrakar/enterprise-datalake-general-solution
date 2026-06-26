package com.hilabs.lakehouse.control.orchestration.models

import com.hilabs.lakehouse.control.models.JsonFormats.given
import play.api.libs.json.*

/**
 * play-json instances for the orchestration vocabulary, preserving the two
 * contract details from `models.JsonFormats`:
 *
 *  1. `@JsonInclude(NON_NULL)` — `None` fields are OMITTED (pruned by [[pruned]]).
 *  2. `Instant` serializes as ISO-8601 (inherited via the imported `instantFormat`).
 *
 * `Topology.TableRef` and `Instant` formats are imported from `models.JsonFormats`
 * so channel/capability table identities and run timestamps serialize identically.
 */
object OrchestrationJsonFormats:

  /** Drop every top-level `JsNull` member so `None` fields are omitted (NON_NULL). */
  private def nonNull(o: JsObject): JsObject =
    JsObject(o.fields.filterNot(_._2 == JsNull))

  private def pruned[A](w: OWrites[A]): OWrites[A] =
    OWrites[A](a => nonNull(w.writes(a)))

  // ---- leaf / nested first --------------------------------------------------

  given Format[ConsumeSpec] =
    val base = Json.format[ConsumeSpec]
    Format(base, pruned(base))

  given Format[Capability] =
    val base = Json.format[Capability]
    Format(base, pruned(base))

  given Format[CapabilitySlots] = Json.format[CapabilitySlots]

  given Format[FieldDescriptor] =
    val base = Json.format[FieldDescriptor]
    Format(base, pruned(base))

  // ---- composites -----------------------------------------------------------

  given Format[ComponentType] =
    val base = Json.format[ComponentType]
    Format(base, pruned(base))

  given Format[ComponentDescriptor] =
    val base = Json.format[ComponentDescriptor]
    Format(base, pruned(base))

  given Format[Channel] =
    val base = Json.format[Channel]
    Format(base, pruned(base))

  given Format[OrchestrationDefinition] =
    val base = Json.format[OrchestrationDefinition]
    Format(base, pruned(base))

  given Format[Violation] =
    val base = Json.format[Violation]
    Format(base, pruned(base))

  given Format[GraphView] =
    val base = Json.format[GraphView]
    Format(base, pruned(base))

  given Format[OrchestrationRunStep] =
    val base = Json.format[OrchestrationRunStep]
    Format(base, pruned(base))

  given Format[OrchestrationRun] =
    val base = Json.format[OrchestrationRun]
    Format(base, pruned(base))

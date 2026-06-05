package com.hilabs.lakehouse.common.fhir

import org.apache.spark.sql.functions._
import org.apache.spark.sql.{Column, DataFrame}

/**
 * Lightweight *structural* validation for FHIR Silver rows.
 *
 * Scope (deliberately narrow — full HAPI / FHIRPath profile validation is out of
 * scope for the POC): per-resource required-field presence and the handful of
 * cardinality invariants the Silver DDL relies on (e.g. a Practitioner must have
 * an `id` and at least one NPI identifier). Rows that fail are routed to
 * `audit.dlq_events` + `silver.fhir_dead_letters` by [[SilverTransform]]; valid
 * rows proceed to MERGE.
 *
 * Design:
 *   - A [[Rule]] is a named boolean predicate over the row expressed as a Spark
 *     `Column` (so validation runs in-engine, no per-row JVM UDF round-trip).
 *   - [[errorsColumn]] turns a resource's rule set into a single
 *     `ARRAY<STRING>` column: the messages of every rule whose predicate is
 *     *false* for that row. An empty array == the row is valid.
 *   - [[partition]] splits a DataFrame into `(validDF, dlqDF)` on that array
 *     being empty / non-empty, attaching the error array as
 *     `_validation_errors` on the DLQ side.
 *
 * The per-resource rule sets below encode the "must support / required" subset
 * of US Core that we can check structurally against the Silver schema produced
 * by the mappers (see docs/03-fhir-silver-1-nppes-to-fhir.md). They intentionally
 * do *not* re-validate deep value sets — that is a downstream concern.
 */
object FhirValidation {

  /** Column name that [[partition]] attaches to the DLQ DataFrame. */
  val ErrorsColumn = "_validation_errors"

  /**
   * A single structural rule. `passes` must be TRUE for a valid row; when it is
   * FALSE (or NULL — treated as a failure), `message` is emitted into the row's
   * error array.
   */
  final case class Rule(message: String, passes: Column)

  // ---------------------------------------------------------------------------
  // Reusable predicate atoms
  // ---------------------------------------------------------------------------

  /** A scalar string column is present (non-null and not blank/whitespace). */
  def present(colName: String): Column = {
    val c = col(colName)
    c.isNotNull && length(trim(c.cast("string"))) > 0
  }

  /** An array column is present and has at least one element. */
  def nonEmptyArray(colName: String): Column = {
    val c = col(colName)
    c.isNotNull && size(c) > 0
  }

  /** A struct column is present (the whole struct is non-null). */
  def structPresent(colName: String): Column = col(colName).isNotNull

  /**
   * An array column, if present, contains at least one element whose `field`
   * sub-value equals one of `allowed`. Used e.g. "identifier[] must contain an
   * NPI" -> `arrayContainsField("identifier", "system", Seq(us-npi-uri))`.
   * A NULL/empty array fails (the element is required).
   */
  def arrayContainsField(colName: String, field: String, allowed: Seq[String]): Column = {
    val c = col(colName)
    // `Column.isin` takes literal values (Any*), so pass the raw strings.
    c.isNotNull && exists(c, x => x.getField(field).isin(allowed: _*))
  }

  /**
   * A scalar column, if present, is one of `allowed` (closed value set). A NULL
   * passes (use together with [[present]] when the field is also required).
   */
  def inSet(colName: String, allowed: Seq[String]): Column = {
    val c = col(colName)
    c.isNull || c.isin(allowed: _*)
  }

  // ---------------------------------------------------------------------------
  // Per-resource rule sets
  // ---------------------------------------------------------------------------

  private val NpiSystem = "http://hl7.org/fhir/sid/us-npi"

  /** US Core Practitioner: id + at least one NPI identifier + name. */
  val practitionerRules: Seq[Rule] = Seq(
    Rule("Practitioner.id is required", present("id")),
    Rule("Practitioner.identifier is required (>=1)", nonEmptyArray("identifier")),
    Rule("Practitioner.identifier must include an NPI",
      arrayContainsField("identifier", "system", Seq(NpiSystem))),
    Rule("Practitioner.name is required (>=1)", nonEmptyArray("name")),
    Rule("Practitioner.gender, if present, must be a valid administrative-gender code",
      inSet("gender", Seq("male", "female", "other", "unknown")))
  )

  /** US Core Organization: id + NPI identifier + name + active. */
  val organizationRules: Seq[Rule] = Seq(
    Rule("Organization.id is required", present("id")),
    Rule("Organization.identifier is required (>=1)", nonEmptyArray("identifier")),
    Rule("Organization.identifier must include an NPI",
      arrayContainsField("identifier", "system", Seq(NpiSystem))),
    Rule("Organization.name is required", present("name")),
    Rule("Organization.active is required", col("active").isNotNull)
  )

  /** US Core Location: id + address.state (geo-partition key) + status. */
  val locationRules: Seq[Rule] = Seq(
    Rule("Location.id is required", present("id")),
    Rule("Location.address is required", structPresent("address")),
    Rule("Location.address.state is required (partition key)", present("address.state")),
    Rule("Location.status, if present, must be active|suspended|inactive",
      inSet("status", Seq("active", "suspended", "inactive")))
  )

  /** US Core PractitionerRole: id + practitioner ref + at least one role code. */
  val practitionerRoleRules: Seq[Rule] = Seq(
    Rule("PractitionerRole.id is required", present("id")),
    Rule("PractitionerRole.practitioner reference is required", structPresent("practitioner")),
    Rule("PractitionerRole.practitioner.identifier.value is required (NPI)",
      present("practitioner.identifier.value")),
    Rule("PractitionerRole.code is required (>=1)", nonEmptyArray("code"))
  )

  /** US Core Endpoint: id + connectionType + status + address (the URL). */
  val endpointRules: Seq[Rule] = Seq(
    Rule("Endpoint.id is required", present("id")),
    Rule("Endpoint.status is required", present("status")),
    Rule("Endpoint.status must be a valid endpoint-status code",
      inSet("status", Seq("active", "suspended", "error", "off", "entered-in-error", "test"))),
    Rule("Endpoint.connectionType is required", structPresent("connectionType")),
    Rule("Endpoint.address (URL) is required", present("address"))
  )

  /**
   * Registry keyed by the *FHIR resource type* (matches the `resourceType`
   * stamped on `dlq_events`). [[SilverTransform]] looks the rules up by the
   * transform's declared resource type; a transform with a resource type absent
   * from this map gets an empty rule set (pass-through), which a concrete
   * transform may still override via its own `validateResources`.
   */
  val byResourceType: Map[String, Seq[Rule]] = Map(
    "Practitioner"     -> practitionerRules,
    "Organization"     -> organizationRules,
    "Location"         -> locationRules,
    "PractitionerRole" -> practitionerRoleRules,
    "Endpoint"         -> endpointRules
  )

  /** Rules for a resource type, or empty (pass-through) if none registered. */
  def rulesFor(resourceType: String): Seq[Rule] =
    byResourceType.getOrElse(resourceType, Seq.empty)

  // ---------------------------------------------------------------------------
  // Building the error column / partitioning a DataFrame
  // ---------------------------------------------------------------------------

  /**
   * Build an `ARRAY<STRING>` column holding the messages of every failed rule
   * for each row. An empty array means the row passed all rules. A rule whose
   * predicate evaluates to NULL is treated as failed (defensive: a NULL on a
   * required field must not silently pass).
   */
  def errorsColumn(rules: Seq[Rule]): Column = {
    if (rules.isEmpty) return array().cast("array<string>")
    val perRule: Seq[Column] = rules.map { r =>
      when(coalesce(r.passes, lit(false)), lit(null).cast("string"))
        .otherwise(lit(r.message))
    }
    // array(...) then drop the NULLs (the rules that passed).
    filter(array(perRule: _*), x => x.isNotNull)
  }

  /** Convenience: error column for a registered resource type. */
  def errorsColumnFor(resourceType: String): Column =
    errorsColumn(rulesFor(resourceType))

  /**
   * Split `df` into `(valid, dlq)`:
   *   - `valid`  = rows whose error array is empty, with the transient error
   *     column removed (schema identical to the input).
   *   - `dlq`    = rows that failed >=1 rule, with the error array surfaced as
   *     [[ErrorsColumn]] (`ARRAY<STRING>`) for the caller to forward to
   *     `audit.dlq_events` / `silver.fhir_dead_letters`.
   *
   * Implemented as a single pass: compute the error column once, branch on its
   * size, and project it away on the valid side.
   */
  def partition(df: DataFrame, rules: Seq[Rule]): (DataFrame, DataFrame) = {
    val tmp = "__fhir_errs__"
    val withErrs = df.withColumn(tmp, errorsColumn(rules))
    val valid = withErrs.filter(size(col(tmp)) === 0).drop(tmp)
    val dlq   = withErrs.filter(size(col(tmp)) > 0).withColumnRenamed(tmp, ErrorsColumn)
    (valid, dlq)
  }

  /** Convenience: partition using a registered resource type's rules. */
  def partitionByResourceType(df: DataFrame, resourceType: String): (DataFrame, DataFrame) =
    partition(df, rulesFor(resourceType))
}

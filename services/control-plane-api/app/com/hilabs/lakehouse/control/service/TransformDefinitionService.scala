package com.hilabs.lakehouse.control.service

import com.hilabs.lakehouse.control.config.AppProps
import com.hilabs.lakehouse.control.exception.BadRequestException
import com.hilabs.lakehouse.control.models.TransformDefinition
import jakarta.inject.{Inject, Singleton}
import org.slf4j.LoggerFactory

import java.util.regex.Pattern
import scala.collection.mutable

/** Business layer for no-code transform definitions (was Java `TransformDefinitionService`). */
trait TransformDefinitionService:
  def list(layer: Option[String]): List[TransformDefinition]
  def listEnabled(layer: Option[String]): List[TransformDefinition]
  def get(id: String): TransformDefinition
  def create(definition: TransformDefinition): TransformDefinition
  def update(id: String, definition: TransformDefinition): TransformDefinition
  def delete(id: String): Unit

object TransformDefinitionService:
  val Silver = "silver"
  val Gold = "gold"
  val WriteModeMerge = "merge"
  val WriteModeAppend = "append"

/**
 * Validates the layer rules (silver reads bronze, gold reads silver), normalizes
 * nulls, then delegates persistence. Validation is STRUCTURAL only; semantic
 * checks (type-correctness) are deferred to the Spark engine's EXPLAIN.
 */
@Singleton
class TransformDefinitionServiceImpl @Inject() (
    repository: TransformDefinitionRepository,
    icebergService: IcebergService,
    appProps: AppProps
) extends TransformDefinitionService:
  import TransformDefinitionService.*

  private val log = LoggerFactory.getLogger(classOf[TransformDefinitionServiceImpl])
  private val coverageEnforced: Boolean = appProps.coverageEnforced

  override def list(layer: Option[String]): List[TransformDefinition] = repository.list(layer)
  override def listEnabled(layer: Option[String]): List[TransformDefinition] = repository.listEnabled(layer)

  override def get(id: String): TransformDefinition =
    repository.get(id).getOrElse(
      throw new BadRequestException(s"no transform definition with id '$id'"))

  override def create(definition: TransformDefinition): TransformDefinition = save(definition)

  override def update(id: String, definition: TransformDefinition): TransformDefinition =
    if definition == null then throw new BadRequestException("request body is required")
    save(definition.withId(id))

  override def delete(id: String): Unit =
    repository.delete(id)
    log.info("transform definition deleted: id={}", id)

  // ---------------------------------------------------------------------------

  private def save(definition: TransformDefinition): TransformDefinition =
    val normalized = normalize(definition)
    validate(normalized)
    val saved = repository.upsert(normalized)
    log.info("transform definition saved: id={} layer={} target={} sources={} columns={} writeMode={}",
      saved.id.getOrElse(""), saved.layer.getOrElse(""), saved.targetTable.getOrElse(""),
      saved.sources.size, saved.columns.size, saved.writeMode.getOrElse(""))
    saved

  private def normalize(d: TransformDefinition): TransformDefinition =
    if d == null then throw new BadRequestException("request body is required")
    d.copy(
      writeMode = d.writeMode.filter(_.trim.nonEmpty).orElse(Some(WriteModeMerge)),
      enabled = d.enabled.orElse(Some(true)),
      updatedAt = None
    )

  private def validate(d: TransformDefinition): Unit =
    val id = d.id.getOrElse("")
    if isBlank(d.id) then throw new BadRequestException("id is required")

    // (a) layer must be silver | gold
    val layer = d.layer.getOrElse("")
    if layer != Silver && layer != Gold then
      throw new BadRequestException(s"layer must be 'silver' or 'gold' (got '$layer')")

    // (b) targetTable namespace must equal layer
    if isBlank(d.targetTable) || !d.targetTable.exists(_.startsWith(layer + ".")) then
      throw new BadRequestException(
        s"targetTable must be in the '$layer.' namespace (got '${d.targetTable.getOrElse("")}')")

    // (c) LAYER RULE: source namespaces — silver reads bronze, gold reads silver
    val requiredSourceNs = if layer == Silver then "bronze" else Silver
    if d.sources.isEmpty then throw new BadRequestException("at least one source is required")
    d.sources.foreach { s =>
      if s == null || isBlank(s.table) then
        throw new BadRequestException("each source requires a non-blank table")
      if !s.table.exists(_.startsWith(requiredSourceNs + ".")) then
        throw new BadRequestException(
          s"$layer transforms may only read from '$requiredSourceNs.*' sources (got '${s.table.getOrElse("")}')")
    }

    // (d) exactly one primary source
    val primaries = d.sources.count(_.primary.contains(true))
    if primaries < 1 then throw new BadRequestException("exactly one source must be marked primary=true")
    if primaries > 1 then throw new BadRequestException(s"only one source may be marked primary=true (got $primaries)")

    // (e) columns non-empty and mergeKeys ⊆ column names
    if d.columns.isEmpty then throw new BadRequestException("at least one column is required")
    val columnNames = mutable.HashSet.empty[String]
    d.columns.foreach { c =>
      if c == null || isBlank(c.name) then throw new BadRequestException("each column requires a non-blank name")
      columnNames += c.name.get
    }
    d.mergeKeys.foreach { key =>
      if !columnNames.contains(key) then
        throw new BadRequestException(s"mergeKey '$key' is not one of the defined columns")
    }

    // (f) writeMode in {merge, append}; merge requires mergeKeys
    val writeMode = d.writeMode.getOrElse("")
    if writeMode != WriteModeMerge && writeMode != WriteModeAppend then
      throw new BadRequestException(s"writeMode must be 'merge' or 'append' (got '$writeMode')")
    if writeMode == WriteModeMerge && d.mergeKeys.isEmpty then
      throw new BadRequestException("writeMode 'merge' requires at least one mergeKey")

    // (g) FULL SOURCE-COLUMN COVERAGE
    validateSourceColumnCoverage(d)

  /**
   * Enforce that a definition projects EVERY column of each source table: for each
   * `(alias a, table '<ns>.<tbl>')` enumerate the table's columns via Iceberg and
   * require `a.column` appears (word-boundary, case-insensitive) in some output
   * column's expr. Forward-referenced/undescribable tables are skipped gracefully.
   */
  private def validateSourceColumnCoverage(d: TransformDefinition): Unit =
    if !coverageEnforced then
      log.debug("source-column coverage check disabled (transform.coverage-enforced=false): id={}", d.id.getOrElse(""))
    else
      val exprs = d.columns.flatMap(_.expr).filter(_.trim.nonEmpty).map(_.toLowerCase)
      val uncovered = mutable.LinkedHashSet.empty[String]
      d.sources.foreach { s =>
        val alias = s.alias.filter(_.trim.nonEmpty).getOrElse(
          throw new BadRequestException(
            s"source '${s.table.getOrElse("")}' requires an alias for column-coverage validation"))
        describeSourceColumns(d.id.getOrElse(""), s.table.getOrElse("")).foreach { sourceColumns =>
          sourceColumns.foreach { col =>
            if !isReferenced(alias, col, exprs) then uncovered += s"$alias.$col"
          }
        }
      }
      if uncovered.nonEmpty then
        throw new BadRequestException(
          s"Transform '${d.id.getOrElse("")}': source columns not covered: " +
            uncovered.mkString(", ") + " (every source column must be present)")

  private def describeSourceColumns(defId: String, table: String): Option[List[String]] =
    val dot = table.indexOf('.')
    if dot <= 0 || dot == table.length - 1 then
      log.warn("transform '{}': source table '{}' is not '<ns>.<tbl>' — skipping coverage", defId, table)
      None
    else
      val namespace = table.substring(0, dot)
      val name = table.substring(dot + 1)
      try
        val summary = icebergService.describeTable(namespace, name)
        Some(summary.columns.flatMap(c => Option(c.name).filter(_.trim.nonEmpty)))
      catch case e: RuntimeException =>
        log.warn("transform '{}': source table '{}' not describable ({}) — skipping coverage for it",
          defId, table, e.getMessage)
        None

  private def isReferenced(alias: String, column: String, lowerExprs: List[String]): Boolean =
    val token = s"$alias.$column".toLowerCase
    val p = Pattern.compile("(?<![\\w.])" + Pattern.quote(token) + "(?![\\w.])")
    lowerExprs.exists(expr => p.matcher(expr).find())

  private def isBlank(s: Option[String]): Boolean = s.forall(_.isBlank)

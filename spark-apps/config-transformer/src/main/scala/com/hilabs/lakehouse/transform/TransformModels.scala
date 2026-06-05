package com.hilabs.lakehouse.transform

import io.circe.Decoder

/**
 * The Transform Definition contract — the authoritative shape of a no-code
 * silver/gold transform, authored in the UI and persisted as the `definition`
 * JSONB column of `transform_definition` in the control_plane DB.
 *
 * This MUST stay byte-compatible with the backend record
 * `com.hilabs.lakehouse.control.model.TransformDefinition` (camelCase JSON).
 *
 * Decoders are hand-written (rather than circe-generic auto-derivation) so the
 * engine is robust to absent optional fields and never depends on macro
 * derivation being on the runtime classpath.
 */
object TransformModels {

  /**
   * One source table of the transform.
   *  - `table`    fully-qualified `<namespace>.<table>` (silver defs ⇒ bronze.*;
   *               gold defs ⇒ silver.* — the layering rule, enforced backend-side).
   *  - `alias`    the SQL alias used by column `expr`s and `joinExpr`.
   *  - `primary`  exactly one source is the streaming anchor; the rest are
   *               batch-read and joined per micro-batch.
   *  - `joinType` left | inner | right | full (non-primary only).
   *  - `joinExpr` the ON predicate over the aliases, e.g. "p.npi = pay.npi".
   */
  final case class SourceDef(
    table:    String,
    alias:    String,
    primary:  Boolean        = false,
    joinType: Option[String] = None,
    joinExpr: Option[String] = None
  )

  /**
   * One target column.
   *  - `name`     output column name (the editable schema).
   *  - `tpe`      Spark SQL type (string | bigint | decimal(18,2) | date | ...).
   *  - `nullable` schema nullability (advisory for the POC DDL).
   *  - `expr`     Spark-SQL expression over the source aliases — a single column
   *               OR a COMBINATION (concat_ws / arithmetic / coalesce / cast / ...).
   *  - `agg`      optional aggregate (sum|min|max|avg|count|first|last|
   *               collect_set|collect_list|...). When set, the column is a rollup
   *               over the grain; when empty, the column is a grain key.
   */
  final case class ColumnDef(
    name:     String,
    tpe:      String,
    nullable: Boolean        = true,
    expr:     String,
    agg:      Option[String] = None
  ) {
    def isAgg: Boolean = agg.exists(_.trim.nonEmpty)
  }

  /** A complete transform definition. */
  final case class TransformDef(
    id:          String,
    layer:       String,            // silver | gold
    targetTable: String,            // <layer>.<table>
    sources:     List[SourceDef],
    grain:       List[String]   = Nil,
    columns:     List[ColumnDef],
    mergeKeys:   List[String]   = Nil,
    writeMode:   String         = "merge",  // merge | append
    filter:      Option[String] = None,
    enabled:     Boolean        = true
  ) {
    def primarySource: Option[SourceDef] = sources.find(_.primary)
  }

  // ---------------------------------------------------------------------------
  // circe decoders (manual — tolerant of absent optional fields)
  // ---------------------------------------------------------------------------

  implicit val sourceDecoder: Decoder[SourceDef] = Decoder.instance { c =>
    for {
      table    <- c.get[String]("table")
      alias    <- c.get[String]("alias")
      primary  <- c.getOrElse[Boolean]("primary")(false)
      joinType <- c.get[Option[String]]("joinType")
      joinExpr <- c.get[Option[String]]("joinExpr")
    } yield SourceDef(table, alias, primary, joinType, joinExpr)
  }

  implicit val columnDecoder: Decoder[ColumnDef] = Decoder.instance { c =>
    for {
      name     <- c.get[String]("name")
      tpe      <- c.get[String]("type")
      nullable <- c.getOrElse[Boolean]("nullable")(true)
      expr     <- c.get[String]("expr")
      agg      <- c.get[Option[String]]("agg")
    } yield ColumnDef(name, tpe, nullable, expr, agg)
  }

  implicit val transformDecoder: Decoder[TransformDef] = Decoder.instance { c =>
    for {
      id          <- c.get[String]("id")
      layer       <- c.get[String]("layer")
      targetTable <- c.get[String]("targetTable")
      sources     <- c.get[List[SourceDef]]("sources")
      grain       <- c.getOrElse[List[String]]("grain")(Nil)
      columns     <- c.get[List[ColumnDef]]("columns")
      mergeKeys   <- c.getOrElse[List[String]]("mergeKeys")(Nil)
      writeMode   <- c.getOrElse[String]("writeMode")("merge")
      filter      <- c.get[Option[String]]("filter")
      enabled     <- c.getOrElse[Boolean]("enabled")(true)
    } yield TransformDef(id, layer, targetTable, sources, grain, columns, mergeKeys, writeMode, filter, enabled)
  }
}

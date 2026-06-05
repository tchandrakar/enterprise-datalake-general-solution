package com.hilabs.lakehouse.common

/**
 * Helpers for assembling Spark SQL `MERGE INTO` statements consistently
 * across the Silver and Gold transformers.
 *
 * Why: all our MERGE statements share the same shape -
 *   - business key join predicate on N columns
 *   - WHEN MATCHED THEN UPDATE SET col_i = src.col_i for every non-key column
 *   - WHEN MATCHED AND src._is_deleted THEN DELETE (silver tombstones)
 *   - WHEN NOT MATCHED THEN INSERT (cols) VALUES (src.cols)
 *
 * Hand-rolling SQL is brittle, so we generate it from a small ADT.
 */
object MergeHelpers {

  /** Description of a MERGE statement. */
  final case class MergeSpec(
    target:           String,           // qualified target table
    sourceAlias:      String = "src",
    targetAlias:      String = "tgt",
    businessKey:      Seq[String],      // e.g. Seq("npi")
    nonKeyColumns:    Seq[String],      // every column to copy on UPDATE & INSERT
    tombstoneColumn:  Option[String] = None, // e.g. Some("_is_deleted")
    updateCondition:  Option[String] = None  // optional extra predicate on UPDATE (e.g. src._silver_ingest_ts > tgt._silver_ingest_ts)
  )

  /** Build the ON predicate: `tgt.k1 = src.k1 AND tgt.k2 = src.k2 ...`. */
  def buildMergePredicate(spec: MergeSpec): String = {
    require(spec.businessKey.nonEmpty, "businessKey must be non-empty")
    spec.businessKey.map(k => s"${spec.targetAlias}.$k = ${spec.sourceAlias}.$k").mkString(" AND ")
  }

  /** Build `col1 = src.col1, col2 = src.col2, ...` for the UPDATE SET clause. */
  def buildUpdateAssignments(spec: MergeSpec): String = {
    require(spec.nonKeyColumns.nonEmpty, "nonKeyColumns must be non-empty for UPDATE")
    spec.nonKeyColumns.map(c => s"$c = ${spec.sourceAlias}.$c").mkString(", ")
  }

  /**
   * Build the INSERT clause - parens-balanced `(c1, c2, ...) VALUES (src.c1, src.c2, ...)`
   * including the business key columns.
   */
  def buildInsertAssignments(spec: MergeSpec): String = {
    val allCols = spec.businessKey ++ spec.nonKeyColumns
    val colList = allCols.mkString(", ")
    val valList = allCols.map(c => s"${spec.sourceAlias}.$c").mkString(", ")
    s"($colList) VALUES ($valList)"
  }

  /**
   * Assemble a full MERGE INTO statement, including the optional tombstone DELETE
   * branch and optional UPDATE condition.
   *
   * The source must be addressable as a Spark SQL relation - typically a view
   * registered via `df.createOrReplaceTempView("src_view")`.
   */
  def buildMergeSql(spec: MergeSpec, sourceSelect: String): String = {
    val on   = buildMergePredicate(spec)
    val upd  = buildUpdateAssignments(spec)
    val ins  = buildInsertAssignments(spec)
    val updCond = spec.updateCondition.map(c => s" AND ($c)").getOrElse("")

    val tombstoneBranch = spec.tombstoneColumn.map { col =>
      s"\nWHEN MATCHED AND ${spec.sourceAlias}.$col = true THEN DELETE"
    }.getOrElse("")

    s"""MERGE INTO ${spec.target} AS ${spec.targetAlias}
       |USING ($sourceSelect) AS ${spec.sourceAlias}
       |ON $on$tombstoneBranch
       |WHEN MATCHED$updCond THEN UPDATE SET $upd
       |WHEN NOT MATCHED THEN INSERT $ins""".stripMargin
  }

  /** Convenience: register a DataFrame and build a MERGE using `SELECT * FROM view`. */
  def buildMergeSqlFromView(spec: MergeSpec, viewName: String): String =
    buildMergeSql(spec, s"SELECT * FROM $viewName")
}

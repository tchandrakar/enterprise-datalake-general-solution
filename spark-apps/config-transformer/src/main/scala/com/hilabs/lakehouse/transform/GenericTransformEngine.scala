package com.hilabs.lakehouse.transform

import java.time.Instant

import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions.{current_timestamp, expr}

import scala.util.control.NonFatal

import com.hilabs.lakehouse.common.{Config, IcebergCatalog, MergeHelpers}
import com.hilabs.lakehouse.common.audit.AuditLogger
import com.hilabs.lakehouse.transform.TransformModels._

/**
 * The generic engine. Given one [[TransformDef]] it runs a full BATCH recompute:
 *
 *   read primary source (Iceberg batch — sees the latest committed state)
 *     join the non-primary sources (joinExpr / joinType)
 *     optional WHERE filter
 *     shape: project every column's `expr` to `name`; columns WITH an `agg` are
 *            rollups over the grain (group-by the agg-NULL columns), columns
 *            WITHOUT one are grain keys. No agg columns ⇒ plain row projection.
 *     ensure target table from the schema (+ `_ingest_ts` lineage)
 *     MERGE on the merge keys (idempotent upsert), or append
 *     audit (batch_history)
 *
 * Why BATCH and not streaming: silver/gold tables are Merge-on-Read and are
 * populated by MERGE, which Iceberg records as *overwrite* snapshots. Iceberg
 * structured-streaming can only consume *append* snapshots (it skips or rejects
 * overwrites), so a streaming read of a MoR silver table sees zero rows. A batch
 * read always resolves the current merged state, and for denormalized / rollup
 * gold marts a periodic full recompute is exactly the right semantics. The
 * driver loop (ConfigTransformer) calls [[runOnce]] for every enabled definition
 * on each poll, so a save in the UI shows up within one poll interval.
 */
object GenericTransformEngine extends StrictLogging {

  private val Service = "config-transformer"

  /** Latest snapshot id of the definition's PRIMARY source table, if available.
   *  The driver loop uses this to SKIP re-running a def whose source is unchanged —
   *  otherwise the 30s batch loop re-MERGEs static sources every cycle, piling up
   *  Merge-on-Read delete files (inflated total-records metadata + needless churn). */
  def primarySourceSnapshot(spark: SparkSession, cfg: Config.AppConfig, d: TransformDef): Option[Long] =
    d.primarySource.flatMap { p =>
      try {
        val (ns, tbl) = splitTable(p.table)
        IcebergCatalog.latestSnapshotId(spark, IcebergCatalog.qualifyTable(cfg, ns, tbl))
      } catch { case scala.util.control.NonFatal(_) => None }
    }

  /** Run one full batch recompute for a definition. Never throws — a failure is
   *  logged + audited (FAILED) so one bad definition can't stop the loop. */
  def runOnce(spark: SparkSession, audit: AuditLogger, cfg: Config.AppConfig, d: TransformDef): Unit = {
    val started = Instant.now()
    val runId   = started.toEpochMilli
    val qName   = s"xform_${d.id}"
    try {
      val primary = d.primarySource.getOrElse(
        throw new IllegalArgumentException(s"transform '${d.id}' has no primary source"))
      val (pns, ptbl) = splitTable(primary.table)
      val primaryFqn = IcebergCatalog.qualifyTable(cfg, pns, ptbl)

      // 1) batch-read primary + join the non-primary sources.
      var cur: DataFrame = readTable(spark, primaryFqn).alias(primary.alias)
      d.sources.filterNot(_.primary).foreach { s =>
        val (ns, tbl) = splitTable(s.table)
        val ref = readTable(spark, IcebergCatalog.qualifyTable(cfg, ns, tbl)).alias(s.alias)
        val on  = s.joinExpr.getOrElse(
          throw new IllegalArgumentException(s"source '${s.alias}' in '${d.id}' needs a joinExpr"))
        cur = cur.join(ref, expr(on), s.joinType.map(_.trim).filter(_.nonEmpty).getOrElse("left"))
      }

      // 2) optional filter.
      d.filter.map(_.trim).filter(_.nonEmpty).foreach(f => cur = cur.filter(expr(f)))

      // 3) shape: agg-NULL columns are grain keys (group-by); agg columns roll up.
      val aggCols = d.columns.filter(_.isAgg)
      val keyCols = d.columns.filterNot(_.isAgg)
      val shaped: DataFrame =
        if (aggCols.isEmpty) {
          cur.select(d.columns.map(c => expr(c.expr).as(c.name)): _*)
        } else {
          val groupExprs: Seq[Column] = keyCols.map(c => expr(c.expr).as(c.name))
          val aggExprs:   Seq[Column] = aggCols.map(c => expr(s"${c.agg.get.trim}(${c.expr})").as(c.name))
          if (groupExprs.isEmpty) cur.agg(aggExprs.head, aggExprs.tail: _*)
          else cur.groupBy(groupExprs: _*).agg(aggExprs.head, aggExprs.tail: _*)
        }
      val withTs = shaped.withColumn("_ingest_ts", current_timestamp())

      // 4) ensure target namespace.
      val (tns, ttbl) = splitTable(d.targetTable)
      IcebergCatalog.ensureNamespace(spark, cfg, tns)
      val tgtFqn = IcebergCatalog.qualifyTable(cfg, tns, ttbl)

      // 5) write. On FIRST materialisation, create the target from the shaped
      //    DataFrame's OWN schema (CTAS) — so a full pass-through of deep FHIR
      //    struct/array columns gets their real Iceberg types with no
      //    hand-written DDL. Thereafter MERGE (idempotent upsert) or append.
      //    Cache once: count + write reuse it.
      withTs.persist()
      val rows =
        try {
          val n = withTs.count()
          if (!spark.catalog.tableExists(tgtFqn)) {
            logger.info(s"[config-transformer] creating $tgtFqn from inferred schema (${withTs.schema.fields.length} cols)")
            withTs.writeTo(tgtFqn).using("iceberg")
              .tableProperty("format-version", "2")
              .tableProperty("write.merge.mode", "merge-on-read")
              .create()
          } else if (d.writeMode.trim.toLowerCase == "append") {
            withTs.writeTo(tgtFqn).append()
          } else { // merge
            require(d.mergeKeys.nonEmpty, s"'${d.id}': writeMode=merge requires mergeKeys")
            val view = s"__xform_${sanitise(d.id)}_$runId"
            withTs.createOrReplaceTempView(view)
            val nonKey = (d.columns.map(_.name) :+ "_ingest_ts").filterNot(d.mergeKeys.contains)
            val spec = MergeHelpers.MergeSpec(
              target        = tgtFqn,
              businessKey   = d.mergeKeys,
              nonKeyColumns = nonKey
              // no updateCondition: a batch recompute always reflects current source state
            )
            spark.sql(MergeHelpers.buildMergeSqlFromView(spec, view))
            spark.catalog.dropTempView(view)
          }
          n
        } finally withTs.unpersist()

      audit.logBatch(Service, qName, runId.toString, started, Instant.now(), rows, rows, "OK", None, None, None)
      logger.info(s"[config-transformer] '${d.id}' -> $tgtFqn wrote $rows row(s) " +
        s"[mode=${d.writeMode}, cols=${d.columns.size}, agg=${aggCols.size}, refs=${d.sources.count(s => !s.primary)}]")
    } catch {
      case NonFatal(e) =>
        logger.error(s"[config-transformer] '${d.id}' FAILED: ${e.getClass.getSimpleName}: ${e.getMessage}", e)
        audit.logBatch(Service, qName, runId.toString, started, Instant.now(), 0L, 0L, "FAILED",
          Some(s"${e.getClass.getSimpleName}: ${e.getMessage}"), None, None)
    }
  }

  // ---------------------------------------------------------------------------
  // Helpers
  // ---------------------------------------------------------------------------

  private def readTable(spark: SparkSession, fqn: String): DataFrame =
    spark.read.format("iceberg").table(fqn)

  private def splitTable(t: String): (String, String) = {
    val parts = t.split("\\.", 2)
    if (parts.length == 2 && parts(0).nonEmpty && parts(1).nonEmpty) (parts(0), parts(1))
    else throw new IllegalArgumentException(s"table must be '<namespace>.<table>', got '$t'")
  }

  private def sanitise(s: String): String =
    s.map(c => if (c.isLetterOrDigit) c else '_').mkString
}

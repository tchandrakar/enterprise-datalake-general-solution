package com.hilabs.lakehouse.transform

import com.typesafe.scalalogging.StrictLogging

import scala.util.Try
import scala.util.control.NonFatal

import com.hilabs.lakehouse.common.{Config, IcebergCatalog, Spark}
import com.hilabs.lakehouse.common.audit.AuditLogger

/**
 * `config-transformer` — one Spark process that runs EVERY enabled no-code
 * transform definition. It is the generic counterpart to the hand-coded
 * `silver-fhir-*` / `gold-*` services: instead of compiled Scala per table, it
 * materialises tables from `transform_definition` rows authored in the UI.
 *
 * Model = periodic BATCH recompute (not streaming): silver/gold tables are
 * Merge-on-Read (MERGE ⇒ overwrite snapshots) which Iceberg streaming can't
 * consume, and a denormalized/rollup gold mart wants a full recompute anyway. So
 * the loop, every poll interval:
 *   1. loads the enabled definitions from control_plane,
 *   2. runs each one once (read sources → join/filter/shape → MERGE into target),
 *   3. sleeps, then repeats.
 * A definition saved/enabled in the UI is therefore materialised within one poll
 * interval, with no container restart. One failing definition is logged +
 * audited but never stops the others (GenericTransformEngine.runOnce never
 * throws).
 */
object ConfigTransformer extends StrictLogging {

  object Main extends StrictLogging {

    def main(args: Array[String]): Unit = {
      logger.info(s"Starting config-transformer args=${args.mkString(",")}")

      val cfg   = Config.load()
      val spark = Spark.buildSparkSession("config-transformer", cfg)
      val audit = AuditLogger.init()
      IcebergCatalog.ensureMedallionNamespaces(spark, cfg)

      sys.addShutdownHook {
        logger.info("[config-transformer] shutdown")
        Try(audit.close())
        Try(spark.stop())
      }

      val pollMs = sys.env.get("TRANSFORM_POLL_INTERVAL_MS").map(_.trim).filter(_.nonEmpty)
        .flatMap(s => Try(s.toLong).toOption).getOrElse(30000L)

      logger.info(s"[config-transformer] entering batch recompute loop (every ${pollMs}ms)")
      // Per-definition last-processed PRIMARY source snapshot id. We re-run a def
      // only when its source has changed since the last successful run — so static
      // bronze/silver sources are materialised once, not re-MERGEd every cycle
      // (which otherwise bloats the MoR delete-file metadata indefinitely).
      val lastSnap = scala.collection.mutable.Map.empty[String, Long]
      var cycle = 0L
      while (true) {
        cycle += 1
        try {
          val defs = DefinitionStore.loadEnabled()
          logger.info(s"[config-transformer] cycle=$cycle: ${defs.size} enabled definition(s)" +
            (if (defs.isEmpty) "" else s": ${defs.map(_.id).mkString(", ")}"))
          defs.foreach { d =>
            val snap = GenericTransformEngine.primarySourceSnapshot(spark, cfg, d)
            if (snap.isDefined && lastSnap.get(d.id).contains(snap.get)) {
              logger.info(s"[config-transformer] '${d.id}' source unchanged (snap=${snap.get}); skip")
            } else {
              GenericTransformEngine.runOnce(spark, audit, cfg, d)
              snap.foreach(s => lastSnap(d.id) = s)
            }
          }
        } catch {
          case NonFatal(e) => logger.error(s"[config-transformer] cycle=$cycle error: ${e.getMessage}", e)
        }
        try Thread.sleep(pollMs)
        catch { case _: InterruptedException => Thread.currentThread().interrupt() }
      }
    }
  }
}

// -----------------------------------------------------------------------------
// Top-level spark-submit entry point. `ConfigTransformer` is an *object* with a
// NESTED `object Main`, which compiles to an instance main on
// `ConfigTransformer$Main$` — spark-submit cannot launch that (it needs a static
// main). This top-level `object Main` compiles to
// `com.hilabs.lakehouse.transform.Main` with a static `main`, so
// `--class com.hilabs.lakehouse.transform.Main` is launchable.
// -----------------------------------------------------------------------------
object Main {
  def main(args: Array[String]): Unit = ConfigTransformer.Main.main(args)
}

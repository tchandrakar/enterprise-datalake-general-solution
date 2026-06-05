package com.hilabs.lakehouse.maintenance

import com.hilabs.lakehouse.common.IcebergCatalog
import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.SparkSession

import scala.util.Try
import scala.util.matching.Regex

/**
 * Discovers Iceberg tables under the lakehouse catalog and filters them by
 * a user-supplied regex.
 *
 * Discovery walks the medallion namespaces (`bronze`, `silver`, `gold`) via
 * `SHOW TABLES IN lakehouse.<ns>`. This avoids needing direct JDBC access to
 * the Iceberg catalog Postgres - we just lean on Spark's own catalog API.
 */
final class TableSelector(spark: SparkSession, catalog: String) extends StrictLogging {

  import TableSelector._

  /** Return every `(namespace, table)` whose `namespace.table` matches `rx`. */
  def list(rx: String): Seq[TableRef] = {
    val compiled: Regex = Try(rx.r).getOrElse {
      logger.warn(s"Invalid regex '$rx' - falling back to literal match.")
      Regex.quote(rx).r
    }

    val all = IcebergCatalog.Namespace.All.flatMap { ns =>
      listTablesInNamespace(ns).map(t => TableRef(catalog, ns, t))
    }

    val matched = all.filter(t => compiled.findFirstIn(t.qualifiedNoCatalog).isDefined)
    logger.info(s"Catalog=$catalog discovered=${all.size} matched=${matched.size} (rx=/$rx/)")
    matched
  }

  /**
   * `SHOW TABLES IN <catalog>.<ns>` returns rows of `(namespace, tableName, isTemporary)`
   * across Spark versions; we read the `tableName` column by name to stay
   * resilient to schema drift.
   */
  private def listTablesInNamespace(ns: String): Seq[String] = {
    val fqn = s"$catalog.$ns"
    Try {
      val df = spark.sql(s"SHOW TABLES IN $fqn")
      val col =
        if (df.columns.contains("tableName")) "tableName"
        else if (df.columns.contains("table_name")) "table_name"
        else df.columns.last
      df.select(col).collect().map(_.getString(0)).toIndexedSeq
    }.recover {
      case t: Throwable =>
        // Most common cause: the namespace was never created (first POC boot).
        // We log and move on so the cron does not exit non-zero.
        logger.warn(s"SHOW TABLES IN $fqn failed: ${t.getClass.getSimpleName} ${t.getMessage}")
        Seq.empty[String]
    }.get
  }
}

object TableSelector {

  /** A fully-qualified Iceberg table reference. */
  final case class TableRef(catalog: String, namespace: String, name: String) {
    /** `<catalog>.<namespace>.<name>` - the form Iceberg CALLs want. */
    val fqn: String = s"$catalog.$namespace.$name"

    /** `<namespace>.<name>` - the form we regex-match against. */
    val qualifiedNoCatalog: String = s"$namespace.$name"
  }
}

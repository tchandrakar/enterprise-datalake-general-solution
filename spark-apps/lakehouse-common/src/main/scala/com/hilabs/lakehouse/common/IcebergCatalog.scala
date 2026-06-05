package com.hilabs.lakehouse.common

import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.SparkSession

/**
 * Iceberg catalog helpers - all reads/writes in the lakehouse go through the
 * `lakehouse` catalog wired in `Spark.scala`. This object centralises the
 * (catalog, namespace, table) trinity so callers never hand-concat names.
 */
object IcebergCatalog extends StrictLogging {

  /** Logical layers of the medallion architecture. */
  object Namespace {
    val Bronze = "bronze"
    val Silver = "silver"
    val Gold   = "gold"

    val All: Seq[String] = Seq(Bronze, Silver, Gold)
  }

  /** Spark config keys we expect to find on a session built by `Spark.scala`. */
  object ConfigKeys {
    def catalogImpl(name: String) = s"spark.sql.catalog.$name.catalog-impl"
    def warehouse(name: String)   = s"spark.sql.catalog.$name.warehouse"
    def jdbcUri(name: String)     = s"spark.sql.catalog.$name.uri"
  }

  /**
   * Qualify a table name with the catalog and namespace.
   *
   * Example:
   * {{{
   *   qualifyTable("lakehouse", "bronze", "nppes_npi_monthly")
   *   // -> "lakehouse.bronze.nppes_npi_monthly"
   * }}}
   */
  def qualifyTable(catalog: String, namespace: String, table: String): String = {
    require(catalog.nonEmpty,   "catalog must be non-empty")
    require(namespace.nonEmpty, "namespace must be non-empty")
    require(table.nonEmpty,     "table must be non-empty")
    s"$catalog.$namespace.$table"
  }

  /** Convenience overload using the configured default catalog name. */
  def qualifyTable(cfg: Config.AppConfig, namespace: String, table: String): String =
    qualifyTable(cfg.catalog.name, namespace, table)

  /**
   * Ensure a namespace exists in the catalog. Iceberg JDBC catalog requires
   * an explicit `CREATE NAMESPACE` (the Spark catalog forwards this through).
   *
   * Idempotent - swallows "already exists" exceptions.
   */
  def ensureNamespace(spark: SparkSession, catalog: String, namespace: String): Unit = {
    val fq = s"$catalog.$namespace"
    try {
      spark.sql(s"CREATE NAMESPACE IF NOT EXISTS $fq")
      logger.info(s"Ensured namespace $fq")
    } catch {
      case ex: Throwable =>
        logger.warn(s"ensureNamespace($fq) threw ${ex.getClass.getSimpleName}: ${ex.getMessage}")
        throw ex
    }
  }

  /** Convenience overload using `AppConfig`. */
  def ensureNamespace(spark: SparkSession, cfg: Config.AppConfig, namespace: String): Unit =
    ensureNamespace(spark, cfg.catalog.name, namespace)

  /** Ensure bronze, silver, gold all exist (called once at app startup). */
  def ensureMedallionNamespaces(spark: SparkSession, cfg: Config.AppConfig): Unit =
    Namespace.All.foreach(ns => ensureNamespace(spark, cfg, ns))

  /** Return true if a table exists in the catalog. */
  def tableExists(spark: SparkSession, catalog: String, namespace: String, table: String): Boolean =
    spark.catalog.tableExists(s"$catalog.$namespace.$table")

  /** Show the snapshots table for a given Iceberg table - useful in unit smoke. */
  def latestSnapshotId(spark: SparkSession, fqn: String): Option[Long] = {
    val rows = spark.sql(s"SELECT snapshot_id FROM $fqn.snapshots ORDER BY committed_at DESC LIMIT 1").take(1)
    rows.headOption.map(_.getLong(0))
  }
}

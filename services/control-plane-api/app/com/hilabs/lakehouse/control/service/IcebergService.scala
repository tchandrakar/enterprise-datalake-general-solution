package com.hilabs.lakehouse.control.service

import com.hilabs.lakehouse.control.config.{IcebergCatalogProvider, IcebergProps}
import com.hilabs.lakehouse.control.exception.{NotFoundException, UpstreamException}
import com.hilabs.lakehouse.control.models.{CatalogInfo, SchemaHistoryEntry, SnapshotEntry, TableSummary}
import jakarta.inject.{Inject, Singleton}
import org.apache.iceberg.catalog.{Catalog, Namespace, SupportsNamespaces, TableIdentifier}
import org.apache.iceberg.exceptions.NoSuchTableException
import org.apache.iceberg.{Snapshot, SnapshotSummary, Table}
import org.apache.iceberg.types.Types
import org.slf4j.LoggerFactory

import java.time.Instant
import scala.jdk.CollectionConverters.*

/** Read-only Iceberg catalog browse (was Java `IcebergService`). */
trait IcebergService:
  def listNamespaces(): List[String]
  def catalogInfo(): CatalogInfo
  def listTables(layer: Option[String]): List[TableSummary]
  def describeTable(namespace: String, name: String): TableSummary
  def listSnapshots(namespace: String, name: String): List[SnapshotEntry]
  def getSnapshot(namespace: String, name: String, snapshotId: Long): SnapshotEntry
  def schemaHistory(namespace: String, name: String): List[SchemaHistoryEntry]

@Singleton
class IcebergServiceImpl @Inject() (
    catalogProvider: IcebergCatalogProvider,
    props: IcebergProps
) extends IcebergService:

  private val log = LoggerFactory.getLogger(classOf[IcebergServiceImpl])
  private def catalog: Catalog = catalogProvider.catalog
  private def namespaces: SupportsNamespaces = catalogProvider.namespaces

  // ---- catalog level --------------------------------------------------------

  override def listNamespaces(): List[String] =
    try namespaces.listNamespaces().asScala.toList.map(nsToString)
    catch case e: Exception =>
      throw new UpstreamException("iceberg", "list namespaces failed: " + e.getMessage, e)

  override def catalogInfo(): CatalogInfo =
    val ns = listNamespaces()
    var total = 0
    ns.foreach { n =>
      try total += catalog.listTables(Namespace.of(n.split("\\.")*)).size()
      catch case _: Exception => ()
    }
    CatalogInfo(
      name = props.catalog.name,
      `type` = "jdbc",
      warehouse = props.catalog.warehouse,
      namespaces = ns,
      tableCount = Some(total),
      icebergVersion = icebergVersionSafe(),
      jdbcUrl = props.catalog.jdbc.url
    )

  private def icebergVersionSafe(): String =
    try
      Class.forName("org.apache.iceberg.IcebergBuild")
        .getMethod("fullVersion").invoke(null).asInstanceOf[String]
    catch case _: Throwable => "unknown"

  // ---- table list -----------------------------------------------------------

  override def listTables(layer: Option[String]): List[TableSummary] =
    val want = layer.map(_.trim).filter(_.nonEmpty)
    listNamespaces().flatMap { n =>
      if want.exists(!_.equalsIgnoreCase(n)) then List.empty
      else
        try catalog.listTables(Namespace.of(n.split("\\.")*)).asScala.toList.map(id => headerOnly(n, id.name()))
        catch case e: Exception =>
          log.warn("Failed listing tables in namespace {}: {}", n, e.toString); List.empty
    }

  override def describeTable(namespace: String, name: String): TableSummary =
    toSummary(namespace, name, loadTable(namespace, name))

  private def headerOnly(namespace: String, name: String): TableSummary =
    try toSummary(namespace, name, catalog.loadTable(tableId(namespace, name)))
    catch case e: Exception =>
      log.warn("Failed to load table {}.{}: {}", namespace, name, e.toString)
      TableSummary(namespace, name, None, None, List.empty, List.empty,
        None, None, None, None, None, Map.empty)

  private def toSummary(namespace: String, name: String, t: Table): TableSummary =
    val schema = t.schema()
    val cols = schema.columns().asScala.toList.map(toColumnInfo)
    val partitionFields = t.spec().fields().asScala.toList
      .map(pf => pf.name() + " (" + pf.transform().toString + ")")

    val current = Option(t.currentSnapshot())
    val snapshotId = current.map(_.snapshotId(): java.lang.Long).map(_.longValue)
    val lastUpdated = current.map(s => Instant.ofEpochMilli(s.timestampMillis()))

    val (rowCount, fileCount, totalBytes) = current match
      case Some(s) =>
        val summary = s.summary()
        (parseLong(summary.get(SnapshotSummary.TOTAL_RECORDS_PROP)),
         parseLong(summary.get(SnapshotSummary.TOTAL_DATA_FILES_PROP)),
         parseLong(summary.get(SnapshotSummary.TOTAL_FILE_SIZE_PROP)))
      case None => (None, None, None)

    val formatVersion = t.properties().getOrDefault("format-version", "2")
    val format = if "2" == formatVersion then "MoR (v2)" else "CoW (v1)"

    TableSummary(
      namespace, name, Some(t.location()), Some(format),
      cols, partitionFields, snapshotId, lastUpdated,
      rowCount, fileCount, totalBytes,
      t.properties().asScala.toMap
    )

  // ---- snapshots ------------------------------------------------------------

  override def listSnapshots(namespace: String, name: String): List[SnapshotEntry] =
    val t = loadTable(namespace, name)
    t.snapshots().asScala.toList.map(toSnapshotEntry)
      .sortBy(_.committedAt.map(_.toEpochMilli).getOrElse(0L))(Ordering[Long].reverse)

  override def getSnapshot(namespace: String, name: String, snapshotId: Long): SnapshotEntry =
    val t = loadTable(namespace, name)
    Option(t.snapshot(snapshotId)) match
      case Some(s) => toSnapshotEntry(s)
      case None =>
        throw new NotFoundException(s"snapshot $snapshotId not found on $namespace.$name")

  override def schemaHistory(namespace: String, name: String): List[SchemaHistoryEntry] =
    val t = loadTable(namespace, name)
    val currentSchemaId = t.schema().schemaId()
    t.schemas().asScala.toList.map { case (schemaId, schema) =>
      val cols = schema.columns().asScala.toList.map(toColumnInfo)
      val idFields = schema.identifierFieldNames().asScala.toList
      SchemaHistoryEntry(Some(schemaId), Some(schemaId == currentSchemaId), cols, idFields)
    }.sortBy(_.schemaId.getOrElse(0))

  // ---- helpers --------------------------------------------------------------

  private def loadTable(namespace: String, name: String): Table =
    try catalog.loadTable(tableId(namespace, name))
    catch
      case e: NoSuchTableException => throw e
      case e: Exception =>
        throw new UpstreamException("iceberg",
          s"load table $namespace.$name failed: ${e.getMessage}", e)

  private def tableId(namespace: String, name: String): TableIdentifier =
    TableIdentifier.of(Namespace.of(namespace.split("\\.")*), name)

  private def toColumnInfo(f: Types.NestedField): TableSummary.ColumnInfo =
    TableSummary.ColumnInfo(f.fieldId(), f.name(), f.`type`().toString, f.isRequired, Option(f.doc()))

  private def toSnapshotEntry(s: Snapshot): SnapshotEntry =
    val summary = Option(s.summary()).map(_.asScala.toMap).getOrElse(Map.empty[String, String])
    SnapshotEntry(
      Some(s.snapshotId()),
      Option(s.parentId()).map(_.longValue),
      Some(Instant.ofEpochMilli(s.timestampMillis())),
      Option(s.operation()),
      summary.get(SnapshotSummary.ADDED_RECORDS_PROP).flatMap(parseLongStr),
      summary.get(SnapshotSummary.DELETED_RECORDS_PROP).flatMap(parseLongStr),
      summary.get(SnapshotSummary.TOTAL_RECORDS_PROP).flatMap(parseLongStr),
      summary.get(SnapshotSummary.ADDED_FILES_PROP).flatMap(parseLongStr),
      summary.get(SnapshotSummary.DELETED_FILES_PROP).flatMap(parseLongStr),
      summary.get(SnapshotSummary.TOTAL_DATA_FILES_PROP).flatMap(parseLongStr),
      summary
    )

  private def parseLong(s: String): Option[Long] = parseLongStr(s)
  private def parseLongStr(s: String): Option[Long] =
    if s == null then None else s.toLongOption

  private def nsToString(ns: Namespace): String = ns.levels().mkString(".")

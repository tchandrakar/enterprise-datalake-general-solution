package com.hilabs.lakehouse.control.web

import com.hilabs.lakehouse.control.exception.BadRequestException
import com.hilabs.lakehouse.control.models.QueryRequest
import com.hilabs.lakehouse.control.models.JsonFormats.given
import com.hilabs.lakehouse.control.service.{IcebergService, TrinoService}
import jakarta.inject.{Inject, Singleton}
import play.api.libs.json.Json
import play.api.mvc.{AbstractController, ControllerComponents}

import scala.concurrent.{ExecutionContext, Future}

/** Iceberg table browse + Trino sampling (was Java `TablesController`). */
@Singleton
class TablesController @Inject() (
    cc: ControllerComponents,
    iceberg: IcebergService,
    trino: TrinoService
)(using ec: ExecutionContext) extends AbstractController(cc):

  def listTables(layer: Option[String]) = Action {
    Ok(Json.toJson(iceberg.listTables(layer)))
  }

  def describe(ns: String, t: String) = Action.async {
    Future(iceberg.describeTable(ns, t)).map(s => Ok(Json.toJson(s)))
  }

  /** Sample N rows via Trino. */
  def sample(ns: String, t: String, limit: Int) = Action.async {
    if limit <= 0 then throw new BadRequestException("limit must be > 0")
    val sql = "SELECT * FROM " + quote(ns) + "." + quote(t)
    Future(trino.execute(QueryRequest(sql, Some(limit), None, Some("lakehouse"), Some(ns), None, None)))
      .map(r => Ok(Json.toJson(r)))
  }

  def snapshots(ns: String, t: String) = Action.async {
    Future(iceberg.listSnapshots(ns, t)).map(list => Ok(Json.toJson(list)))
  }

  /** Sample N rows from a specific snapshot via Trino time-travel. */
  def snapshotSample(ns: String, t: String, snapshotId: Long, limit: Int) = Action.async {
    val base = "SELECT * FROM " + quote(ns) + "." + quote(t)
    val travel = trino.buildTimeTravelSql(base, Some(snapshotId), None)
    Future(trino.execute(QueryRequest(travel, Some(limit), None, Some("lakehouse"), Some(ns), Some(snapshotId), None)))
      .map(r => Ok(Json.toJson(r)))
  }

  def schemaHistory(ns: String, t: String) = Action.async {
    Future(iceberg.schemaHistory(ns, t)).map(list => Ok(Json.toJson(list)))
  }

  /** Quote an identifier with double-quotes (Trino style) only if needed. */
  private def quote(ident: String): String =
    if ident == null then throw new BadRequestException("identifier required")
    else if ident.matches("[A-Za-z_][A-Za-z0-9_]*") then ident
    else "\"" + ident.replace("\"", "\"\"") + "\""

/** Cross-table snapshot shortcuts (was Java `SnapshotsController`). */
@Singleton
class SnapshotsController @Inject() (cc: ControllerComponents, iceberg: IcebergService)(using ec: ExecutionContext)
    extends AbstractController(cc):

  def list(ns: String, t: String) = Action.async {
    Future(iceberg.listSnapshots(ns, t)).map(list => Ok(Json.toJson(list)))
  }

  def get(ns: String, t: String, snapshotId: Long) = Action.async {
    Future(iceberg.getSnapshot(ns, t, snapshotId)).map(s => Ok(Json.toJson(s)))
  }

package com.hilabs.lakehouse.control.service

import com.hilabs.lakehouse.control.config.{TrinoConnectionPool, TrinoProps}
import com.hilabs.lakehouse.control.exception.BadRequestException
import com.hilabs.lakehouse.control.models.{QueryRequest, QueryResponse}
import jakarta.inject.{Inject, Singleton}
import org.slf4j.LoggerFactory
import play.api.libs.json.*

import java.math.BigDecimal
import java.sql.{Connection, ResultSet, SQLException, Statement, Types}
import java.time.Instant
import java.util.Locale
import java.util.UUID
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.{ConcurrentHashMap, Executors}

/** Trino JDBC query facade (was Java `TrinoService`). */
trait TrinoService:
  def execute(req: QueryRequest): QueryResponse
  def status(queryId: String): QueryResponse
  def cancel(queryId: String): Boolean
  def buildTimeTravelSql(baseSql: String, asOfSnapshotId: Option[Long], asOfTimestamp: Option[String]): String

@Singleton
class TrinoServiceImpl @Inject() (pool: TrinoConnectionPool, props: TrinoProps) extends TrinoService:

  private val log = LoggerFactory.getLogger(classOf[TrinoServiceImpl])

  private val AllowedStarts = Set("SELECT", "WITH", "SHOW", "DESCRIBE", "DESC", "EXPLAIN", "VALUES")
  private val ForbiddenWords = Set(
    "DELETE", "DROP", "TRUNCATE", "ALTER", "CREATE", "INSERT", "UPDATE",
    "MERGE", "GRANT", "REVOKE", "CALL")

  private val active = new ConcurrentHashMap[String, ActiveQuery]()
  private val queryCounter = new AtomicLong()
  private val cancelExec = Executors.newSingleThreadExecutor(r =>
    val t = new Thread(r, "trino-cancel"); t.setDaemon(true); t)

  override def execute(req: QueryRequest): QueryResponse =
    validate(req)
    val queryId = newQueryId()
    val limit = clampLimit(req.limit)
    val timeoutMs = req.timeoutMs.getOrElse(props.query.defaultTimeoutMs)
    val sql = applyLimit(req.sql, limit)
    val started = Instant.now()

    var conn: Connection = null
    var stmt: Statement = null
    try
      conn = pool.acquire()
      applySession(conn, req)
      stmt = conn.createStatement()
      stmt.setQueryTimeout(math.min(math.max(1L, timeoutMs / 1000), Int.MaxValue.toLong).toInt)

      val a = ActiveQuery(queryId, sql, stmt, conn, started, "RUNNING")
      active.put(queryId, a)
      log.debug("Trino exec queryId={} sql={}", queryId, abbreviate(sql, 240))

      val rs = stmt.executeQuery(sql)
      try
        val resp = materialise(queryId, sql, rs, started, limit)
        a.state = resp.state
        resp
      finally rs.close()
    catch
      case e: SQLException =>
        val ended = Instant.now()
        log.warn("Trino query failed id={} reason={}", queryId, e.getMessage)
        Option(active.get(queryId)).foreach { a => a.state = "FAILED"; a.error = e.getMessage }
        QueryResponse(queryId, "FAILED", Some(started), Some(ended),
          Some(ended.toEpochMilli - started.toEpochMilli), Some(0), Some(false),
          List.empty, List.empty, Some(e.getMessage), Some(sql))
    finally
      if stmt != null then try stmt.close() catch case _: SQLException => ()
      if conn != null then pool.release(conn)
      Option(active.get(queryId)).foreach(_.endedAt = Some(Instant.now()))

  override def status(queryId: String): QueryResponse =
    Option(active.get(queryId)) match
      case None =>
        QueryResponse(queryId, "UNKNOWN", None, None, None, None, None,
          List.empty, List.empty, Some("queryId not found"), None)
      case Some(a) =>
        val duration = a.endedAt.map(_.toEpochMilli - a.startedAt.toEpochMilli)
        QueryResponse(queryId, a.state, Some(a.startedAt), a.endedAt, duration,
          None, None, List.empty, List.empty, Option(a.error), Some(a.sql))

  override def cancel(queryId: String): Boolean =
    Option(active.get(queryId)) match
      case None => false
      case Some(a) =>
        cancelExec.submit(new Runnable {
          def run(): Unit =
            try
              if a.stmt != null && !a.stmt.isClosed then a.stmt.cancel()
              a.state = "CANCELLED"
              log.info("Cancelled trino queryId={}", queryId)
            catch case e: Exception => log.warn("Cancel trino queryId={} failed: {}", queryId, e.toString)
        })
        true

  override def buildTimeTravelSql(baseSql: String, asOfSnapshotId: Option[Long],
                                  asOfTimestamp: Option[String]): String =
    if baseSql == null || baseSql.isBlank then throw new BadRequestException("baseSql is required")
    if asOfSnapshotId.isEmpty && asOfTimestamp.forall(_.isBlank) then
      throw new BadRequestException("either asOfSnapshotId or asOfTimestamp must be provided")
    val suffix = asOfSnapshotId match
      case Some(id) => s" FOR VERSION AS OF $id"
      case None => s" FOR TIMESTAMP AS OF TIMESTAMP '${asOfTimestamp.get.replace("'", "''")}'"
    val upper = baseSql.toUpperCase(Locale.ROOT)
    if upper.contains(" FOR VERSION AS OF") || upper.contains(" FOR TIMESTAMP AS OF") then
      throw new BadRequestException("baseSql already contains a FOR VERSION/TIMESTAMP AS OF clause")
    val fromIdx = upper.indexOf(" FROM ")
    if fromIdx < 0 then throw new BadRequestException("baseSql must contain a FROM clause")
    val afterFrom = fromIdx + " FROM ".length
    var spaceAfterIdent = indexOfAnyAfter(baseSql, afterFrom, " \t\r\n,;")
    if spaceAfterIdent < 0 then spaceAfterIdent = baseSql.length
    baseSql.substring(0, spaceAfterIdent) + suffix + baseSql.substring(spaceAfterIdent)

  // ---- internals ------------------------------------------------------------

  private def materialise(queryId: String, sql: String, rs: ResultSet,
                          started: Instant, limit: Int): QueryResponse =
    val md = rs.getMetaData
    val colCount = md.getColumnCount
    val cols = (1 to colCount).map(i =>
      QueryResponse.ColumnMeta(md.getColumnName(i), md.getColumnTypeName(i))).toList

    val rows = scala.collection.mutable.ListBuffer.empty[List[JsValue]]
    var truncated = false
    var continue = true
    while continue && rs.next() do
      if rows.size >= limit then { truncated = true; continue = false }
      else rows += (1 to colCount).map(i => toJson(rs, i, md.getColumnType(i))).toList
    val ended = Instant.now()
    QueryResponse(queryId, "FINISHED", Some(started), Some(ended),
      Some(ended.toEpochMilli - started.toEpochMilli), Some(rows.size), Some(truncated),
      cols, rows.toList, None, Some(sql))

  private def toJson(rs: ResultSet, i: Int, sqlType: Int): JsValue =
    val o = rs.getObject(i)
    if o == null || rs.wasNull() then JsNull
    else
      sqlType match
        case Types.TIMESTAMP | Types.TIMESTAMP_WITH_TIMEZONE =>
          val ts = rs.getTimestamp(i)
          if ts == null then JsNull else JsString(ts.toInstant.toString)
        case Types.DECIMAL | Types.NUMERIC =>
          val d = rs.getBigDecimal(i)
          if d == null then JsNull else JsString(d.toPlainString)
        case Types.BINARY | Types.VARBINARY | Types.LONGVARBINARY =>
          o match
            case b: Array[Byte] => JsString(java.util.HexFormat.of().formatHex(b))
            case _ => JsString(o.toString)
        case Types.ARRAY | Types.STRUCT | Types.JAVA_OBJECT | Types.OTHER =>
          JsString(rs.getString(i))
        case Types.BOOLEAN | Types.BIT => JsBoolean(rs.getBoolean(i))
        case Types.TINYINT | Types.SMALLINT | Types.INTEGER => JsNumber(BigDecimal.valueOf(rs.getLong(i)))
        case Types.BIGINT => JsNumber(BigDecimal.valueOf(rs.getLong(i)))
        case Types.FLOAT | Types.DOUBLE | Types.REAL => JsNumber(BigDecimal.valueOf(rs.getDouble(i)))
        case _ =>
          o match
            case n: Number  => JsNumber(new BigDecimal(n.toString))
            case b: java.lang.Boolean => JsBoolean(b)
            case s: String  => JsString(s)
            case c: Character => JsString(c.toString)
            case _ => JsString(rs.getString(i))

  private def applySession(conn: Connection, req: QueryRequest): Unit =
    val catalog = req.catalog.filter(_.trim.nonEmpty).getOrElse(props.jdbc.catalog)
    val schema = req.schema.filter(_.trim.nonEmpty).getOrElse(props.jdbc.defaultSchema)
    if catalog != null then try conn.setCatalog(catalog) catch case _: SQLException => ()
    if schema != null then try conn.setSchema(schema) catch case _: SQLException => ()

  private def validate(req: QueryRequest): Unit =
    if req == null || req.sql == null || req.sql.isBlank then
      throw new BadRequestException("sql is required")
    val trimmed = req.sql.trim
    val body = if trimmed.endsWith(";") then trimmed.substring(0, trimmed.length - 1).trim else trimmed
    if body.contains(";") then throw new BadRequestException("multi-statement SQL is not allowed")
    val firstWord = body.split("\\s+", 2)(0).toUpperCase(Locale.ROOT)
    if !AllowedStarts.contains(firstWord) then
      throw new BadRequestException(s"only $AllowedStarts statements are allowed; got: $firstWord")
    val upper = body.toUpperCase(Locale.ROOT)
    ForbiddenWords.foreach { forbidden =>
      if upper.matches("(?s).*\\b" + forbidden + "\\b.*") then
        throw new BadRequestException("statement contains forbidden keyword: " + forbidden)
    }

  private def clampLimit(requested: Option[Int]): Int =
    val default = props.query.defaultLimit
    requested match
      case Some(r) if r > 0 => math.min(r, props.query.maxLimit)
      case _ => default

  private def applyLimit(sql: String, limit: Int): String =
    var trimmed = sql.trim
    while trimmed.endsWith(";") do trimmed = trimmed.substring(0, trimmed.length - 1).trim
    val upper = trimmed.toUpperCase(Locale.ROOT)
    if upper.matches("(?s).*\\bLIMIT\\s+\\d+\\s*$") then trimmed
    else if upper.startsWith("SHOW") || upper.startsWith("DESC") || upper.startsWith("DESCRIBE") then trimmed
    else trimmed + " LIMIT " + limit

  private def indexOfAnyAfter(s: String, from: Int, chars: String): Int =
    val set = chars.toSet
    var i = from
    while i < s.length do
      if set.contains(s.charAt(i)) then return i
      i += 1
    -1

  private def abbreviate(s: String, max: Int): String =
    if s == null then "" else if s.length <= max then s else s.substring(0, max) + "…"

  private def newQueryId(): String =
    "q-" + queryCounter.incrementAndGet() + "-" + UUID.randomUUID().toString.substring(0, 8)

  // ---- test seams (package-private; exercise validate/limit without live Trino) ----

  private[service] def testValidate(req: QueryRequest): String =
    validate(req); applyLimit(req.sql, clampLimit(req.limit))

  private[service] def testBuildTimeTravelSql(base: String, asOfSnapshotId: Option[Long],
                                              asOfTimestamp: Option[String]): String =
    buildTimeTravelSql(base, asOfSnapshotId, asOfTimestamp)

  private final class ActiveQuery(
      val queryId: String, val sql: String, val stmt: Statement,
      val conn: Connection, val startedAt: Instant, @volatile var state: String):
    @volatile var endedAt: Option[Instant] = None
    @volatile var error: String = null

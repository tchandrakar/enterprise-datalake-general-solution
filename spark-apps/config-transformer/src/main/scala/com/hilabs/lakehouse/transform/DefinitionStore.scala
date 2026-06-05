package com.hilabs.lakehouse.transform

import java.sql.{Connection, Driver}
import java.util.Properties

import com.typesafe.scalalogging.StrictLogging

import scala.collection.mutable.ListBuffer
import scala.util.control.NonFatal

import com.hilabs.lakehouse.transform.TransformModels._

/**
 * Reads enabled `transform_definition` rows directly from the control_plane
 * Postgres DB. This is the "delivery" path: the UI saves a definition with
 * `enabled = true`; the engine polls this store and (re)starts a streaming
 * query per definition — no container restart, no Spark-master REST.
 *
 * Connection comes from CONTROL_PLANE_DB_* env (mirrors how control-plane-api is
 * wired in docker-compose). The Postgres driver is baked into the
 * config-transformer fat-jar (appDeps includes postgresJdbc, NOT provided), so
 * we instantiate it directly rather than via DriverManager — DriverManager's
 * classloader does not always see the spark-submit `--packages` jars (the same
 * skew that makes the audit Hikari pool warn about the driver class).
 */
object DefinitionStore extends StrictLogging {

  private def url: String =
    sys.env.getOrElse("CONTROL_PLANE_DB_URL", "jdbc:postgresql://postgres:5432/control_plane")
  private def user: String = sys.env.getOrElse("CONTROL_PLANE_DB_USER", "control_plane")
  private def pass: String = sys.env.getOrElse("CONTROL_PLANE_DB_PASSWORD", "")

  /** Lazily instantiated Postgres driver from the app classloader. */
  private lazy val driver: Driver =
    Class.forName("org.postgresql.Driver").getDeclaredConstructor().newInstance().asInstanceOf[Driver]

  private def connect(): Connection = {
    val props = new Properties()
    props.setProperty("user", user)
    props.setProperty("password", pass)
    val conn = driver.connect(url, props)
    if (conn == null)
      throw new IllegalStateException(s"Postgres driver returned null connection for $url (URL not accepted)")
    conn
  }

  /**
   * Load all enabled definitions. Tolerant of a down/empty control_plane DB —
   * returns Nil and logs, so the engine keeps polling and recovers when the DB
   * comes back. Malformed JSON for one row is skipped (logged), not fatal.
   */
  def loadEnabled(): List[TransformDef] = {
    try {
      val conn = connect()
      try {
        val stmt = conn.createStatement()
        val rs = stmt.executeQuery(
          "SELECT definition::text AS definition FROM transform_definition WHERE enabled = true ORDER BY id")
        val out = ListBuffer.empty[TransformDef]
        while (rs.next()) {
          val json = rs.getString("definition")
          io.circe.parser.decode[TransformDef](json) match {
            case Right(d) => out += d
            case Left(err) =>
              logger.error(s"Skipping unparseable transform_definition: ${err.getMessage}; json=$json")
          }
        }
        rs.close(); stmt.close()
        out.toList
      } finally conn.close()
    } catch {
      case NonFatal(e) =>
        logger.warn(s"DefinitionStore.loadEnabled failed (${e.getClass.getSimpleName}: ${e.getMessage}); " +
          s"returning no definitions this cycle")
        Nil
    }
  }
}

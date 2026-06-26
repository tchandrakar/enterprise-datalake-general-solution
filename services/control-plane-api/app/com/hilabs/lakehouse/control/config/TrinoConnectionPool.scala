package com.hilabs.lakehouse.control.config

import jakarta.inject.{Inject, Singleton}
import org.slf4j.LoggerFactory
import play.api.inject.ApplicationLifecycle

import java.sql.{Connection, Driver, SQLException}
import java.util.Properties
import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.Future

/**
 * Tiny home-grown Trino connection pool — a 1:1 port of the Java
 * `TrinoDataSourceConfig.TrinoConnectionPool`. Hikari is avoided deliberately:
 * Trino's JDBC driver is short-lived (connect = HTTP session) and Hikari's
 * leak detector / keep-alive paths don't fit Trino's HTTP semantics. We keep a
 * soft pool of [[Connection]]s and fall back to a fresh connect when empty.
 */
@Singleton
class TrinoConnectionPool @Inject() (props: TrinoProps, lifecycle: ApplicationLifecycle):
  private val log = LoggerFactory.getLogger(classOf[TrinoConnectionPool])
  private val idle = new ConcurrentLinkedQueue[Connection]()
  @volatile private var closed = false

  Class.forName("io.trino.jdbc.TrinoDriver")
  log.info("Trino connection pool ready url='{}' user='{}' maxSize={}",
    props.jdbc.url, props.jdbc.user, props.pool.maximumSize)

  lifecycle.addStopHook { () => shutdown(); Future.successful(()) }

  def acquire(): Connection =
    val c = idle.poll()
    if c != null && !c.isClosed then c else openNew()

  def release(c: Connection): Unit =
    if closed || c == null then ()
    else
      val isClosed =
        try c.isClosed
        catch case _: SQLException => return
      if isClosed then ()
      else if idle.size() >= props.pool.maximumSize then
        try c.close() catch case _: SQLException => ()
      else idle.offer(c)

  private def openNew(): Connection =
    val driver: Driver = new io.trino.jdbc.TrinoDriver()
    val p = new Properties()
    if props.jdbc.user != null then p.setProperty("user", props.jdbc.user)
    if props.jdbc.password != null && props.jdbc.password.nonEmpty then
      p.setProperty("password", props.jdbc.password)
    val c = driver.connect(props.jdbc.url, p)
    if c == null then
      throw new SQLException("Trino driver returned null connection for url=" + props.jdbc.url)
    c

  def shutdown(): Unit =
    closed = true
    var c = idle.poll()
    while c != null do
      try c.close() catch case _: SQLException => ()
      c = idle.poll()

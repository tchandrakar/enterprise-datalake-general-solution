package com.hilabs.lakehouse.common.audit

import com.typesafe.scalalogging.StrictLogging

/**
 * Connection + buffering configuration for the non-blocking Postgres
 * [[AuditLogger]].
 *
 * This is intentionally NOT pureconfig-derived: the audit sink has to come up
 * very early (before `application.conf` may have been resolved) and from inside
 * Spark executors where only the process environment is reliably available. So
 * every knob is a plain environment variable with a sensible default that
 * matches the docker-compose topology (host `postgres`, db `audit_log`).
 *
 * Environment variables:
 *   AUDIT_JDBC_URL        jdbc:postgresql://postgres:5432/audit_log   (default)
 *   AUDIT_JDBC_USER       audit                                       (default)
 *   AUDIT_JDBC_PASSWORD   audit_change_me                             (default)
 *   AUDIT_POOL_SIZE       HikariCP maximumPoolSize                    (default 2)
 *   AUDIT_QUEUE_CAPACITY  bounded in-memory ring before back-pressure (default 10000)
 *   AUDIT_FLUSH_INTERVAL_MS  max time a row waits before a flush       (default 1000)
 *   AUDIT_FLUSH_BATCH_SIZE   max rows drained + sent per JDBC batch    (default 500)
 *   AUDIT_CONNECT_TIMEOUT_MS HikariCP connectionTimeout               (default 5000)
 *   AUDIT_ENABLED         master switch; "false" => everything no-ops  (default true)
 */
final case class AuditConfig(
  jdbcUrl:           String,
  jdbcUser:          String,
  jdbcPassword:      String,
  poolSize:          Int,
  queueCapacity:     Int,
  flushIntervalMs:   Long,
  flushBatchSize:    Int,
  connectTimeoutMs:  Long,
  enabled:           Boolean
) {

  /** A redacted one-line description safe to log at startup. */
  def describe: String =
    s"AuditConfig(url=$jdbcUrl user=$jdbcUser pool=$poolSize " +
      s"queue=$queueCapacity flushEveryMs=$flushIntervalMs batch=$flushBatchSize enabled=$enabled)"
}

object AuditConfig extends StrictLogging {

  // -- defaults (kept in one place so tests can reference them) ---------------
  val DefaultJdbcUrl          = "jdbc:postgresql://postgres:5432/audit_log"
  val DefaultJdbcUser         = "audit"
  val DefaultJdbcPassword     = "audit_change_me"
  val DefaultPoolSize         = 2
  val DefaultQueueCapacity    = 10000
  val DefaultFlushIntervalMs  = 1000L
  val DefaultFlushBatchSize   = 500
  val DefaultConnectTimeoutMs = 5000L

  /** Build the config purely from the JVM environment. */
  def fromEnv(env: Map[String, String] = sys.env): AuditConfig = {
    def str(k: String, default: String): String =
      env.get(k).map(_.trim).filter(_.nonEmpty).getOrElse(default)
    def int(k: String, default: Int): Int =
      env.get(k).flatMap(s => s.trim.toIntOption).getOrElse(default)
    def long(k: String, default: Long): Long =
      env.get(k).flatMap(s => s.trim.toLongOption).getOrElse(default)
    def bool(k: String, default: Boolean): Boolean =
      env.get(k).map(_.trim.toLowerCase) match {
        case Some("true") | Some("1") | Some("yes") | Some("on")  => true
        case Some("false") | Some("0") | Some("no") | Some("off") => false
        case _                                                    => default
      }

    val cfg = AuditConfig(
      jdbcUrl          = str("AUDIT_JDBC_URL", DefaultJdbcUrl),
      jdbcUser         = str("AUDIT_JDBC_USER", DefaultJdbcUser),
      jdbcPassword     = str("AUDIT_JDBC_PASSWORD", DefaultJdbcPassword),
      poolSize         = math.max(1, int("AUDIT_POOL_SIZE", DefaultPoolSize)),
      queueCapacity    = math.max(1, int("AUDIT_QUEUE_CAPACITY", DefaultQueueCapacity)),
      flushIntervalMs  = math.max(50L, long("AUDIT_FLUSH_INTERVAL_MS", DefaultFlushIntervalMs)),
      flushBatchSize   = math.max(1, int("AUDIT_FLUSH_BATCH_SIZE", DefaultFlushBatchSize)),
      connectTimeoutMs = math.max(250L, long("AUDIT_CONNECT_TIMEOUT_MS", DefaultConnectTimeoutMs)),
      enabled          = bool("AUDIT_ENABLED", default = true)
    )
    logger.info(s"Resolved ${cfg.describe}")
    cfg
  }
}

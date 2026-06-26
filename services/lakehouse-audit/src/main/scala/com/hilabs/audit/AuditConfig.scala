package com.hilabs.audit

import com.zaxxer.hikari.{HikariConfig, HikariDataSource}
import org.slf4j.LoggerFactory
import slick.jdbc.PostgresProfile.api.Database

/**
 * Connection settings for the shared `audit_log` Postgres database.
 *
 * Values are resolved env-first (UPPER_SNAKE), exactly like the previous Java
 * `AuditAutoConfiguration`, so the existing docker-compose `AUDIT_*` variables keep working
 * unchanged. Audit is strictly best-effort: when disabled or `jdbcUrl` is blank, no datasource
 * is built and every write becomes a no-op / every read returns empty.
 */
final case class AuditConfig(
    enabled: Boolean,
    jdbcUrl: String,
    user: String,
    password: String,
    poolSize: Int,
    connectTimeoutMs: Long
):
  def isActive: Boolean = enabled && jdbcUrl.nonEmpty

object AuditConfig:
  private val DefaultUser            = "audit"
  private val DefaultPassword        = "audit_change_me"
  private val DefaultPoolSize        = 2
  private val DefaultConnectTimeout  = 5_000L

  /** Resolve config from a lookup function (defaults to process env). */
  def fromEnv(lookup: String => Option[String] = sys.env.get): AuditConfig =
    def s(key: String, default: String): String =
      lookup(key).map(_.trim).filter(_.nonEmpty).getOrElse(default)
    def i(key: String, default: Int): Int =
      lookup(key).flatMap(_.trim.toIntOption).getOrElse(default)
    def l(key: String, default: Long): Long =
      lookup(key).flatMap(_.trim.toLongOption).getOrElse(default)

    val enabled = s("AUDIT_ENABLED", "true").toLowerCase match
      case "false" | "0" | "no" | "off" => false
      case _                            => true

    AuditConfig(
      enabled = enabled,
      jdbcUrl = s("AUDIT_JDBC_URL", ""),
      user = s("AUDIT_JDBC_USER", DefaultUser),
      password = s("AUDIT_JDBC_PASSWORD", DefaultPassword),
      poolSize = math.max(1, i("AUDIT_POOL_SIZE", DefaultPoolSize)),
      connectTimeoutMs = math.max(250L, l("AUDIT_CONNECT_TIMEOUT_MS", DefaultConnectTimeout))
    )

/** Builds the optional Slick [[Database]] for the audit sink (None = disabled). */
object AuditDatabase:
  private val log = LoggerFactory.getLogger(getClass)

  /** Resolve config from env and open the pool (or None when audit is off / unconfigured). */
  def fromEnv(lookup: String => Option[String] = sys.env.get): Option[Database] =
    open(AuditConfig.fromEnv(lookup))

  /**
   * Open a Slick Database backed by a dedicated HikariCP pool whose
   * `initializationFailTimeout = -1`, so a down audit DB never blocks app startup.
   * Returns None when audit is disabled or no URL is configured.
   */
  def open(cfg: AuditConfig): Option[Database] =
    if !cfg.enabled then
      log.info("audit.enabled=false — audit sink disabled, all audit writes will be no-ops.")
      None
    else if cfg.jdbcUrl.isEmpty then
      log.warn(
        "AUDIT_JDBC_URL not set — audit sink disabled, all audit writes will be no-ops. " +
          "Set AUDIT_JDBC_URL (e.g. jdbc:postgresql://postgres:5432/audit_log) to enable persistence."
      )
      None
    else
      val hc = new HikariConfig()
      hc.setPoolName("audit-pool")
      hc.setJdbcUrl(cfg.jdbcUrl)
      hc.setUsername(cfg.user)
      hc.setPassword(cfg.password)
      hc.setMaximumPoolSize(cfg.poolSize)
      hc.setMinimumIdle(0)
      hc.setConnectionTimeout(cfg.connectTimeoutMs)
      hc.setInitializationFailTimeout(-1) // never fail startup on a down audit DB
      hc.setAutoCommit(true)
      val ds = new HikariDataSource(hc)
      log.info("Audit datasource ready url='{}' user='{}' pool={}", cfg.jdbcUrl, cfg.user, cfg.poolSize)
      Some(Database.forDataSource(ds, maxConnections = Some(cfg.poolSize)))

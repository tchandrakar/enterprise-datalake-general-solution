import com.google.inject.{AbstractModule, Provides}
import com.hilabs.audit.{AuditDatabase, AuditService, AuditServiceImpl}
import com.hilabs.lakehouse.control.config.{IcebergCatalogProvider, KafkaAdminProvider, TrinoConnectionPool}
import com.hilabs.lakehouse.control.service.*
import jakarta.inject.Singleton

import scala.concurrent.ExecutionContext

/**
 * Play DI module (auto-detected as the top-level `Module`, also referenced by
 * `play.modules.enabled += "Module"`). Binds every service trait to its
 * `@Singleton` impl (the service + impl layering used by the audit lib) and
 * wires the shared [[AuditService]] via [[AuditDatabase.fromEnv]] — env-first,
 * degrading to a logged no-op when `AUDIT_JDBC_URL` is unset.
 *
 * The infra providers (Iceberg catalog, Trino pool, Kafka AdminClient) are
 * eager singletons so a bad endpoint surfaces at startup, matching the Spring
 * `@Bean` eager-init behaviour.
 */
class Module extends AbstractModule:
  override def configure(): Unit =
    // Eager infra providers (own ApplicationLifecycle stop hooks).
    bind(classOf[IcebergCatalogProvider]).asEagerSingleton()
    bind(classOf[TrinoConnectionPool]).asEagerSingleton()
    bind(classOf[KafkaAdminProvider]).asEagerSingleton()

    // service + impl layering.
    bind(classOf[TopologyService]).to(classOf[TopologyServiceImpl]).asEagerSingleton()
    bind(classOf[MetricsService]).to(classOf[MetricsServiceImpl])
    bind(classOf[IcebergService]).to(classOf[IcebergServiceImpl])
    bind(classOf[TrinoService]).to(classOf[TrinoServiceImpl])
    bind(classOf[KafkaService]).to(classOf[KafkaServiceImpl])
    bind(classOf[SettingsService]).to(classOf[SettingsServiceImpl])
    bind(classOf[EventsService]).to(classOf[EventsServiceImpl])
    bind(classOf[StatusService]).to(classOf[StatusServiceImpl])
    bind(classOf[JobService]).to(classOf[JobServiceImpl])
    bind(classOf[IngestionService]).to(classOf[IngestionServiceImpl])
    bind(classOf[ContainerLogService]).to(classOf[ContainerLogServiceImpl])
    bind(classOf[TopologyCustomizationService]).to(classOf[TopologyCustomizationServiceImpl])
    bind(classOf[TransformDefinitionService]).to(classOf[TransformDefinitionServiceImpl])

  /**
   * Shared audit sink/reader. The HikariCP pool is built env-first by
   * [[AuditDatabase.fromEnv]] with `initializationFailTimeout = -1`, so a down
   * audit DB never blocks startup; `None` ⇒ writes are no-ops, reads empty.
   */
  @Provides
  @Singleton
  def auditService(using ec: ExecutionContext): AuditService =
    new AuditServiceImpl(AuditDatabase.fromEnv())

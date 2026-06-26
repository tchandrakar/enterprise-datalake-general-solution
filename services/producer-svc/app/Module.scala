import com.google.inject.{AbstractModule, Provides}
import com.hilabs.audit.{AuditDatabase, AuditService, AuditServiceImpl}
import com.hilabs.producer.config.ProducerConfig
import com.hilabs.producer.service.*
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig as KProducerConfig}
import org.apache.kafka.common.serialization.StringSerializer
import org.slf4j.LoggerFactory
import play.api.{Configuration, Environment}
import software.amazon.awssdk.auth.credentials.{AwsBasicCredentials, StaticCredentialsProvider}
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.s3.{S3Client, S3Configuration}

import java.net.URI
import javax.inject.Singleton
import scala.concurrent.ExecutionContext
import scala.jdk.CollectionConverters.*

/**
 * Guice wiring for producer-svc (Play's conventional `app/Module.scala`).
 *
 *  - service traits -> @Singleton impls (service + impl layering).
 *  - infra singletons (ProducerConfig, S3Client, KafkaProducer, AuditService) via @Provides.
 *  - WatcherRunner + S3Uploader bound eagerly so the watch loop starts and the bucket is
 *    ensured as soon as the app comes up.
 */
class Module(environment: Environment, configuration: Configuration) extends AbstractModule:

  private val log = LoggerFactory.getLogger(classOf[Module])

  override def configure(): Unit =
    bind(classOf[ChecksumService]).to(classOf[ChecksumServiceImpl])
    bind(classOf[PointerMessageBuilder]).to(classOf[PointerMessageBuilderImpl])
    bind(classOf[SchemaValidator]).to(classOf[SchemaValidatorImpl])
    bind(classOf[S3Uploader]).to(classOf[S3UploaderImpl]).asEagerSingleton()
    bind(classOf[EventPublisher]).to(classOf[EventPublisherImpl])
    bind(classOf[WatcherService]).to(classOf[WatcherServiceImpl])
    // Eagerly instantiated: starts the NIO watch loop and registers its shutdown hook at boot.
    bind(classOf[WatcherRunner]).asEagerSingleton()

  /** Typed `producer.*` config block, parsed from the underlying Typesafe Config. */
  @Provides
  @Singleton
  def producerConfig: ProducerConfig =
    ProducerConfig.from(configuration.underlying)

  /** AWS SDK v2 S3 client wired to MinIO via path-style access and a static signer. */
  @Provides
  @Singleton
  def s3Client(cfg: ProducerConfig): S3Client =
    val s3 = cfg.s3
    log.info(
      "Initializing S3 client endpoint={} region={} bucket={} pathStyle={}",
      s3.endpoint,
      s3.region,
      s3.bucket,
      s3.pathStyleAccess
    )
    S3Client
      .builder()
      .endpointOverride(URI.create(s3.endpoint))
      .region(Region.of(s3.region))
      .credentialsProvider(
        StaticCredentialsProvider.create(AwsBasicCredentials.create(s3.accessKey, s3.secretKey))
      )
      .serviceConfiguration(
        S3Configuration
          .builder()
          .pathStyleAccessEnabled(s3.pathStyleAccess)
          .checksumValidationEnabled(false)
          .build()
      )
      .httpClient(UrlConnectionHttpClient.builder().build())
      .build()

  /**
   * Idempotent, acks=all Kafka producer (kafka-clients, no spring-kafka). Settings mirror the
   * old KafkaConfig: enable.idempotence + acks=all (exactly-once-into-broker), retries=MAX
   * bounded only by delivery.timeout.ms, max.in.flight=5, linger=20ms, lz4 compression.
   */
  @Provides
  @Singleton
  def kafkaProducer: KafkaProducer[String, String] =
    val bootstrap = configuration.get[String]("kafka.bootstrap-servers")
    val clientId = configuration.getOptional[String]("kafka.client-id").getOrElse("producer-svc")
    // Built as an immutable Scala map -> java.util.Map to avoid statement-position `put`
    // discards under -Wvalue-discard; values are boxed Objects as kafka-clients expects.
    val cfg: Map[String, AnyRef] = Map(
      KProducerConfig.BOOTSTRAP_SERVERS_CONFIG -> bootstrap,
      KProducerConfig.CLIENT_ID_CONFIG -> clientId,
      KProducerConfig.KEY_SERIALIZER_CLASS_CONFIG -> classOf[StringSerializer].getName,
      KProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG -> classOf[StringSerializer].getName,
      // Exactly-once-into-broker.
      KProducerConfig.ACKS_CONFIG -> "all",
      KProducerConfig.ENABLE_IDEMPOTENCE_CONFIG -> java.lang.Boolean.TRUE,
      KProducerConfig.RETRIES_CONFIG -> Integer.valueOf(Integer.MAX_VALUE),
      KProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION -> Integer.valueOf(5),
      // Throughput knobs (small JSON, batch a bit).
      KProducerConfig.LINGER_MS_CONFIG -> Integer.valueOf(20),
      KProducerConfig.COMPRESSION_TYPE_CONFIG -> "lz4",
      // Bound retries — surface a failure instead of blocking the watch loop forever.
      KProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG -> Integer.valueOf(120000),
      KProducerConfig.REQUEST_TIMEOUT_MS_CONFIG -> Integer.valueOf(30000)
    )
    log.info(
      "Kafka producer configured bootstrap={} clientId={} idempotent=true acks=all",
      bootstrap,
      clientId
    )
    new KafkaProducer[String, String](cfg.asJava)

  /**
   * Shared audit sink/reader. Built env-first via AuditDatabase.fromEnv() (AUDIT_JDBC_URL etc.);
   * when no audit datasource is configured, writes become no-ops and reads return empty.
   */
  @Provides
  @Singleton
  def auditService(using ec: ExecutionContext): AuditService =
    val db = AuditDatabase.fromEnv()
    new AuditServiceImpl(db)(using ec)

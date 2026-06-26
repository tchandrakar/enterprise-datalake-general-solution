package com.hilabs.lakehouse.control.config

import jakarta.inject.{Inject, Singleton}
import org.apache.iceberg.CatalogProperties
import org.apache.iceberg.aws.s3.S3FileIOProperties
import org.apache.iceberg.catalog.{Catalog, SupportsNamespaces}
import org.apache.iceberg.jdbc.JdbcCatalog
import org.slf4j.LoggerFactory
import play.api.inject.ApplicationLifecycle

import scala.concurrent.Future

/**
 * Boots an Iceberg [[JdbcCatalog]] pointed at the same Postgres / MinIO
 * warehouse the Spark apps use — a 1:1 port of the Java `IcebergCatalogConfig`.
 * Bound as a Play `@Singleton`; the catalog is created once and closed on
 * application shutdown via [[ApplicationLifecycle]].
 */
@Singleton
class IcebergCatalogProvider @Inject() (props: IcebergProps, lifecycle: ApplicationLifecycle):
  private val log = LoggerFactory.getLogger(classOf[IcebergCatalogProvider])

  val catalog: Catalog =
    val cat = props.catalog
    val properties = new java.util.HashMap[String, String]()
    properties.put(CatalogProperties.CATALOG_IMPL, classOf[JdbcCatalog].getName)
    properties.put(CatalogProperties.URI, cat.jdbc.url)
    properties.put(JdbcCatalog.PROPERTY_PREFIX + "user", cat.jdbc.user)
    properties.put(JdbcCatalog.PROPERTY_PREFIX + "password", cat.jdbc.password)
    properties.put(CatalogProperties.WAREHOUSE_LOCATION, cat.warehouse)
    properties.put(CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.aws.s3.S3FileIO")
    properties.put(S3FileIOProperties.ENDPOINT, cat.s3.endpoint)
    properties.put(S3FileIOProperties.ACCESS_KEY_ID, cat.s3.accessKey)
    properties.put(S3FileIOProperties.SECRET_ACCESS_KEY, cat.s3.secretKey)
    properties.put(S3FileIOProperties.PATH_STYLE_ACCESS, cat.s3.pathStyleAccess.toString)
    properties.put("client.region", cat.s3.region)

    log.info("Bootstrapping Iceberg JDBC catalog name='{}' uri='{}' warehouse='{}' s3Endpoint='{}'",
      cat.name, cat.jdbc.url, cat.warehouse, cat.s3.endpoint)

    val jdbcCatalog = new JdbcCatalog()
    jdbcCatalog.initialize(cat.name, properties)
    jdbcCatalog

  /** Some operations need the SupportsNamespaces mixin (list schemas/tables). */
  val namespaces: SupportsNamespaces = catalog match
    case ns: SupportsNamespaces => ns
    case other =>
      throw new IllegalStateException(
        "Configured Iceberg catalog does not support namespaces: " + other.getClass.getName)

  lifecycle.addStopHook { () =>
    catalog match
      case ac: AutoCloseable =>
        try
          ac.close()
          log.info("Closed Iceberg catalog")
        catch case e: Exception => log.warn("Iceberg catalog close failed: {}", e.toString)
      case _ => ()
    Future.successful(())
  }

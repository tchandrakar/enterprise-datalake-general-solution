package com.hilabs.lakehouse.control.config;

import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.aws.s3.S3FileIOProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

import java.util.HashMap;
import java.util.Map;

/**
 * Boots an Iceberg {@link JdbcCatalog} pointed at the same Postgres /
 * MinIO warehouse the Spark apps use. Re-used by IcebergService to list
 * namespaces, tables, snapshots, and schema history.
 */
@Slf4j
@Configuration
@RequiredArgsConstructor
public class IcebergCatalogConfig {

    private final IcebergProps props;
    private Catalog catalog;

    @Bean
    public Catalog icebergCatalog() {
        IcebergProps.Catalog cat = props.getCatalog();
        Map<String, String> properties = new HashMap<>();

        properties.put(CatalogProperties.CATALOG_IMPL, JdbcCatalog.class.getName());
        properties.put(CatalogProperties.URI, cat.getJdbc().getUrl());
        properties.put(JdbcCatalog.PROPERTY_PREFIX + "user", cat.getJdbc().getUser());
        properties.put(JdbcCatalog.PROPERTY_PREFIX + "password", cat.getJdbc().getPassword());
        properties.put(CatalogProperties.WAREHOUSE_LOCATION, cat.getWarehouse());

        // Use S3FileIO (works with both MinIO and real S3).
        properties.put(CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.aws.s3.S3FileIO");
        properties.put(S3FileIOProperties.ENDPOINT, cat.getS3().getEndpoint());
        properties.put(S3FileIOProperties.ACCESS_KEY_ID, cat.getS3().getAccessKey());
        properties.put(S3FileIOProperties.SECRET_ACCESS_KEY, cat.getS3().getSecretKey());
        properties.put(S3FileIOProperties.PATH_STYLE_ACCESS,
                Boolean.toString(cat.getS3().isPathStyleAccess()));
        properties.put("client.region", cat.getS3().getRegion());

        log.info("Bootstrapping Iceberg JDBC catalog name='{}' uri='{}' warehouse='{}' s3Endpoint='{}'",
                cat.getName(), cat.getJdbc().getUrl(), cat.getWarehouse(), cat.getS3().getEndpoint());

        JdbcCatalog jdbcCatalog = new JdbcCatalog();
        jdbcCatalog.initialize(cat.getName(), properties);
        this.catalog = jdbcCatalog;
        return jdbcCatalog;
    }

    /**
     * Some Iceberg operations require the {@link SupportsNamespaces} mixin
     * (listing schemas, listing tables in a schema). Expose it as a second
     * bean so consumers don't have to downcast everywhere.
     */
    @Bean
    @Primary
    public SupportsNamespaces icebergNamespaces(Catalog catalog) {
        if (!(catalog instanceof SupportsNamespaces ns)) {
            throw new IllegalStateException("Configured Iceberg catalog does not support namespaces: "
                    + catalog.getClass().getName());
        }
        return ns;
    }

    @PreDestroy
    public void close() {
        if (catalog instanceof AutoCloseable ac) {
            try {
                ac.close();
                log.info("Closed Iceberg catalog");
            } catch (Exception e) {
                log.warn("Iceberg catalog close failed: {}", e.toString());
            }
        }
    }
}

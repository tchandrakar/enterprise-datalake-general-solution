package com.hilabs.producer.config;

import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;

import java.net.URI;

/**
 * AWS SDK v2 S3 client wired to MinIO via path-style access and a static signer.
 * Targets {@code producer.s3.endpoint} (e.g. http://minio:9000) and {@code producer.s3.bucket}.
 */
@Slf4j
@Configuration
public class S3Config {

    @Bean
    public S3Client s3Client(ProducerProperties props) {
        ProducerProperties.S3 cfg = props.getS3();
        log.info("Initializing S3 client endpoint={} region={} bucket={} pathStyle={}",
                cfg.getEndpoint(), cfg.getRegion(), cfg.getBucket(), cfg.isPathStyleAccess());

        return S3Client.builder()
                .endpointOverride(URI.create(cfg.getEndpoint()))
                .region(Region.of(cfg.getRegion()))
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(cfg.getAccessKey(), cfg.getSecretKey())))
                .serviceConfiguration(S3Configuration.builder()
                        .pathStyleAccessEnabled(cfg.isPathStyleAccess())
                        .checksumValidationEnabled(false)
                        .build())
                .httpClient(UrlConnectionHttpClient.builder().build())
                .build();
    }
}

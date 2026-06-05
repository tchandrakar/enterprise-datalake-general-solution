package com.hilabs.producer.service;

import com.hilabs.producer.config.ProducerProperties;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.CreateBucketRequest;
import software.amazon.awssdk.services.s3.model.HeadBucketRequest;
import software.amazon.awssdk.services.s3.model.NoSuchBucketException;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

import java.nio.file.Path;

/**
 * Uploads a landed file to MinIO at {@code s3a://<bucket>/<key>} and returns the
 * canonical {@code s3a://} URL used in the pointer envelope (NOT a presigned URL).
 *
 * <p>The bucket is created if missing at startup — cheap and lets a fresh local
 * compose stack work without a manual {@code mc mb} step.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class S3Uploader {

    private final S3Client s3;
    private final ProducerProperties props;

    @PostConstruct
    void ensureBucket() {
        String bucket = props.getS3().getBucket();
        try {
            s3.headBucket(HeadBucketRequest.builder().bucket(bucket).build());
            log.info("S3 bucket '{}' present", bucket);
        } catch (NoSuchBucketException nsb) {
            log.warn("S3 bucket '{}' missing — creating", bucket);
            s3.createBucket(CreateBucketRequest.builder().bucket(bucket).build());
        } catch (Exception e) {
            // Don't fail startup just because head failed (network not ready); we'll
            // retry on first upload. Log loudly.
            log.warn("Could not HEAD bucket '{}' at startup: {} (will retry on first upload)",
                    bucket, e.getMessage());
        }
    }

    /**
     * @return canonical {@code s3a://<bucket>/<key>} URL.
     */
    public String upload(Path source, String key, String contentType) {
        String bucket = props.getS3().getBucket();
        long size = source.toFile().length();
        log.info("Uploading {} ({} bytes) -> s3a://{}/{}", source.getFileName(), size, bucket, key);

        PutObjectRequest req = PutObjectRequest.builder()
                .bucket(bucket)
                .key(key)
                .contentType(contentType == null ? "application/octet-stream" : contentType)
                .build();
        s3.putObject(req, RequestBody.fromFile(source));

        return "s3a://" + bucket + "/" + key;
    }
}

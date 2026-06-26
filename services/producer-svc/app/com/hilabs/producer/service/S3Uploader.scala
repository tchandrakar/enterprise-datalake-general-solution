package com.hilabs.producer.service

import com.hilabs.producer.config.ProducerConfig
import org.slf4j.LoggerFactory
import software.amazon.awssdk.core.sync.RequestBody
import software.amazon.awssdk.services.s3.S3Client
import software.amazon.awssdk.services.s3.model.{
  CreateBucketRequest,
  HeadBucketRequest,
  NoSuchBucketException,
  PutObjectRequest
}

import java.nio.file.Path
import javax.inject.{Inject, Singleton}

/**
 * Uploads a landed file to MinIO at `s3a://<bucket>/<key>` and returns the canonical
 * `s3a://` URL used in the pointer envelope (NOT a presigned URL).
 *
 * The bucket is created if missing at startup — cheap, and lets a fresh local compose stack
 * work without a manual `mc mb` step.
 */
trait S3Uploader:
  /** Put `source` at `key` in the configured bucket; returns `s3a://<bucket>/<key>`. */
  def upload(source: Path, key: String, contentType: Option[String]): String

@Singleton
final class S3UploaderImpl @Inject() (s3: S3Client, config: ProducerConfig) extends S3Uploader:

  private val log = LoggerFactory.getLogger(classOf[S3UploaderImpl])
  private val bucket: String = config.s3.bucket

  ensureBucket()

  private def ensureBucket(): Unit =
    try
      val _ = s3.headBucket(HeadBucketRequest.builder().bucket(bucket).build())
      log.info("S3 bucket '{}' present", bucket)
    catch
      case _: NoSuchBucketException =>
        log.warn("S3 bucket '{}' missing — creating", bucket)
        val _ = s3.createBucket(CreateBucketRequest.builder().bucket(bucket).build())
      case e: Exception =>
        // Don't fail startup just because head failed (network not ready); retry on first upload.
        log.warn(
          "Could not HEAD bucket '{}' at startup: {} (will retry on first upload)",
          bucket,
          e.getMessage
        )

  override def upload(source: Path, key: String, contentType: Option[String]): String =
    val size = source.toFile.length()
    log.info("Uploading {} ({} bytes) -> s3a://{}/{}", source.getFileName, size, bucket, key)

    val req = PutObjectRequest
      .builder()
      .bucket(bucket)
      .key(key)
      .contentType(contentType.getOrElse("application/octet-stream"))
      .build()
    val _ = s3.putObject(req, RequestBody.fromFile(source))

    s"s3a://$bucket/$key"

package com.hilabs.lakehouse.common

import java.io.{BufferedInputStream, FileOutputStream, InputStream}
import java.nio.file.{Files, Path, Paths, StandardCopyOption}
import java.security.MessageDigest
import java.util.zip.{ZipEntry, ZipInputStream}

import com.typesafe.scalalogging.StrictLogging
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path => HPath}

import scala.util.{Try, Using}

/**
 * S3A I/O helpers used by bronze-ingestor.
 *
 *  - `downloadToLocal` : copy s3a://... -> /tmp/... so non-Spark code (zip
 *                        readers, schema validators, ...) can use a regular
 *                        InputStream / File.
 *  - `unzipPrimary`    : extract a single primary file from a downloaded zip
 *                        (NPPES monthly drops are zip-of-CSVs).
 *  - `md5Hex`          : checksum a local file.
 *  - `verifyChecksum`  : helper combining the two.
 *
 * The Hadoop `Configuration` is built off `Config.AppConfig` so it picks up
 * the same MinIO endpoint/keys as the SparkSession.
 */
object S3Io extends StrictLogging {

  /** Build a Hadoop Configuration wired to the configured MinIO. */
  def hadoopConf(cfg: Config.AppConfig): Configuration = {
    val hConf = new Configuration()
    hConf.set("fs.s3a.endpoint", cfg.minio.endpoint)
    hConf.set("fs.s3a.access.key", cfg.minio.accessKey)
    hConf.set("fs.s3a.secret.key", cfg.minio.secretKey)
    hConf.set("fs.s3a.path.style.access", cfg.minio.pathStyle.toString)
    hConf.set("fs.s3a.connection.ssl.enabled", cfg.minio.sslEnabled.toString)
    hConf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    hConf.set("fs.s3a.aws.credentials.provider",
      "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    hConf
  }

  /**
   * Copy an s3a object to a local temp file. Returns the local path.
   * Caller is responsible for deleting the temp file when done.
   */
  def downloadToLocal(s3aPath: String, cfg: Config.AppConfig): Path = {
    val src      = new HPath(s3aPath)
    val fs       = FileSystem.get(src.toUri, hadoopConf(cfg))
    val tmpDir   = Files.createTempDirectory("lakehouse-")
    val fileName = Option(src.getName).filter(_.nonEmpty).getOrElse("download.bin")
    val dest     = tmpDir.resolve(fileName)

    logger.info(s"Downloading $s3aPath -> $dest")
    Using.resource(fs.open(src)) { in =>
      Using.resource(new FileOutputStream(dest.toFile)) { out =>
        val buf = new Array[Byte](64 * 1024)
        var n   = in.read(buf)
        while (n != -1) {
          out.write(buf, 0, n)
          n = in.read(buf)
        }
      }
    }
    logger.info(s"Downloaded ${Files.size(dest)} bytes to $dest")
    dest
  }

  /**
   * Unzip an archive and return the path to the requested primary file. If
   * `primaryFile` is empty, the first non-directory entry is returned.
   *
   * The unzipped file lives in a fresh temp dir alongside the zip.
   */
  def unzipPrimary(zipPath: Path, primaryFile: Option[String]): Path = {
    val outDir = Files.createTempDirectory(zipPath.getParent, "unz-")
    val target = primaryFile.map(_.trim).filter(_.nonEmpty)
    logger.info(s"Unzipping $zipPath into $outDir (target=${target.getOrElse("<first>")})")

    var extracted: Option[Path] = None
    Using.resource(new ZipInputStream(new BufferedInputStream(Files.newInputStream(zipPath)))) { zis =>
      var entry: ZipEntry = zis.getNextEntry
      while (entry != null && extracted.isEmpty) {
        if (!entry.isDirectory) {
          val name      = entry.getName.replace('\\', '/')
          val baseName  = Paths.get(name).getFileName.toString
          val matches   = target match {
            case Some(t) => t.equalsIgnoreCase(name) || t.equalsIgnoreCase(baseName)
            case None    => true // no target -> first non-dir entry wins
          }
          if (matches) {
            val out = outDir.resolve(baseName)
            Files.copy(zis, out, StandardCopyOption.REPLACE_EXISTING)
            extracted = Some(out)
          }
        }
        zis.closeEntry()
        if (extracted.isEmpty) entry = zis.getNextEntry
      }
    }

    extracted.getOrElse {
      throw new IllegalStateException(
        s"No matching file in zip $zipPath (target=${target.getOrElse("<first>")})")
    }
  }

  /** Hex MD5 of a local file. */
  def md5Hex(p: Path): String = {
    val md   = MessageDigest.getInstance("MD5")
    val buf  = new Array[Byte](64 * 1024)
    Using.resource(Files.newInputStream(p)) { in: InputStream =>
      var n = in.read(buf)
      while (n != -1) {
        md.update(buf, 0, n)
        n = in.read(buf)
      }
    }
    md.digest().map(b => f"$b%02x").mkString
  }

  /**
   * Verify a local file's MD5 matches the expected hex string (case
   * insensitive). Returns `Right(())` on match, `Left(msg)` otherwise.
   */
  def verifyChecksum(p: Path, expectedMd5Hex: String): Either[String, Unit] = {
    val actual = md5Hex(p)
    if (actual.equalsIgnoreCase(expectedMd5Hex)) Right(())
    else Left(s"checksum mismatch on $p: expected=$expectedMd5Hex actual=$actual")
  }

  /** Safe recursive delete - swallows IO errors after logging. */
  def deleteRecursively(p: Path): Unit = {
    Try {
      if (Files.exists(p)) {
        if (Files.isDirectory(p)) {
          Using.resource(Files.list(p)) { stream =>
            stream.forEach(child => deleteRecursively(child))
          }
        }
        Files.deleteIfExists(p)
      }
    }.failed.foreach(ex => logger.warn(s"deleteRecursively($p) failed: ${ex.getMessage}"))
  }
}

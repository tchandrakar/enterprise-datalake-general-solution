package com.hilabs.producer.service

import org.slf4j.LoggerFactory

import java.io.{BufferedInputStream, InputStream}
import java.nio.file.{Files, Path}
import java.security.MessageDigest
import java.util.HexFormat
import javax.inject.Singleton

/**
 * Streaming MD5 — never holds the whole payload in memory. NPPES monthly is ~1.5 GB and
 * Open Payments yearly is ~3 GB, so a `readAllBytes` approach is not OK.
 */
trait ChecksumService:
  /** Lowercase hex MD5 of the file's bytes, computed in a 64 KiB streaming loop. */
  def md5Hex(file: Path): String

@Singleton
final class ChecksumServiceImpl extends ChecksumService:

  private val log = LoggerFactory.getLogger(classOf[ChecksumServiceImpl])
  private val BufferBytes = 1 << 16 // 64 KiB

  override def md5Hex(file: Path): String =
    val md = MessageDigest.getInstance("MD5")
    val in: InputStream = new BufferedInputStream(Files.newInputStream(file), BufferBytes)
    try
      val buf = new Array[Byte](BufferBytes)
      var read = in.read(buf)
      while read != -1 do
        md.update(buf, 0, read)
        read = in.read(buf)
    finally in.close()
    val hex = HexFormat.of().formatHex(md.digest())
    log.debug("md5(file={}) = {}", file, hex)
    hex

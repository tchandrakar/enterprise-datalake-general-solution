package com.hilabs.producer.service

import com.hilabs.audit.AuditService
import com.hilabs.producer.config.ProducerConfig
import com.hilabs.producer.model.PointerMessage
import org.slf4j.LoggerFactory
import play.api.libs.json.Json

import java.io.IOException
import java.nio.file.attribute.BasicFileAttributes
import java.nio.file.{
  ClosedWatchServiceException,
  FileSystems,
  Files,
  Path,
  PathMatcher,
  StandardCopyOption,
  StandardWatchEventKinds,
  WatchEvent,
  WatchService
}
import java.time.{OffsetDateTime, ZoneOffset}
import java.util.{NoSuchElementException, UUID}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import javax.inject.{Inject, Singleton}
import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/**
 * Long-running drop-watcher. One [[WatchService]] registered on the configured root
 * directory; for each `ENTRY_CREATE` event:
 *
 *   1. Skip ignored patterns (.DS_Store, *.tmp, partial copies).
 *   2. Debounce: poll size until stable for `quiet-period-ms` (guards against `cp`/`scp`
 *      that emit CREATE before the file is fully flushed).
 *   3. Resolve filename -> dataset mapping; if none, move to `_failed/`.
 *   4. Stream-compute MD5.
 *   5. Upload to S3 at `<dataset_id>/<yyyy>/<MM>/<filename>`.
 *   6. Build + JSON-Schema-validate the pointer envelope.
 *   7. Publish to Kafka (acks=all, idempotent) and wait for ack.
 *   8. Move source file to `_processed/<yyyy>/<MM>/<filename>`.
 *
 * Anything failing in steps 3-7 moves the file to `_failed/` with the original name + a
 * `.error.txt` sidecar. Subdirectories of the root are NOT watched — the root must be flat.
 */
trait WatcherService:
  /** Run the blocking watch loop until [[requestShutdown]] (call on a dedicated thread). */
  def run(): Unit

  /** Signal the loop to stop and close the WatchService. */
  def requestShutdown(): Unit

  def status: WatcherService.WatcherStatus
  def rootPath: Option[Path]
  def processedCount: Long
  def failedCount: Long

object WatcherService:
  private[service] val ServiceName = "producer-svc"

  enum WatcherStatus:
    case STOPPED, RUNNING, CRASHED

@Singleton
final class WatcherServiceImpl @Inject() (
    config: ProducerConfig,
    builder: PointerMessageBuilder,
    validator: SchemaValidator,
    checksum: ChecksumService,
    uploader: S3Uploader,
    publisher: EventPublisher,
    audit: AuditService
) extends WatcherService:

  import WatcherService.*

  private val log = LoggerFactory.getLogger(classOf[WatcherServiceImpl])

  private val running = new AtomicBoolean(false)
  @volatile private var statusRef: WatcherStatus = WatcherStatus.STOPPED
  @volatile private var rootRef: Option[Path] = None
  private val processed = new AtomicLong(0L)
  private val failed = new AtomicLong(0L)

  private var watchService: WatchService = scala.compiletime.uninitialized
  private var ignored: Seq[PathMatcher] = Seq.empty

  override def status: WatcherStatus = statusRef
  override def rootPath: Option[Path] = rootRef
  override def processedCount: Long = processed.get()
  override def failedCount: Long = failed.get()

  override def run(): Unit =
    if !running.compareAndSet(false, true) then
      log.warn("WatcherService.run() called while already running")
    else
      try
        init()
        loop()
      catch
        case _: InterruptedException =>
          Thread.currentThread().interrupt()
          log.info("Drop-watcher interrupted, exiting cleanly")
        case _: ClosedWatchServiceException =>
          log.info("WatchService closed, exiting")
        case NonFatal(t) =>
          log.error("Drop-watcher event loop failed", t)
          statusRef = WatcherStatus.CRASHED
      finally
        running.set(false)
        closeQuietly()

  private def init(): Unit =
    val root = Path.of(config.watcher.root).toAbsolutePath.normalize()
    rootRef = Some(root)
    val _ = Files.createDirectories(root)
    val _ = Files.createDirectories(processedRoot(root))
    val _ = Files.createDirectories(failedRoot(root))

    watchService = FileSystems.getDefault.newWatchService()
    val _ = root.register(watchService, StandardWatchEventKinds.ENTRY_CREATE)

    ignored = config.watcher.ignoredPatterns.map(g => FileSystems.getDefault.getPathMatcher("glob:" + g))

    // Scan pre-existing files dropped before the service started.
    catchUp(root)

    statusRef = WatcherStatus.RUNNING
    log.info(
      "Drop-watcher started root={} processedSubdir={} failedSubdir={} ignored={}",
      root,
      config.watcher.processedSubdir,
      config.watcher.failedSubdir,
      config.watcher.ignoredPatterns
    )

  private def catchUp(root: Path): Unit =
    val stream = Files.list(root)
    try
      stream
        .iterator()
        .asScala
        .filter(Files.isRegularFile(_))
        .filterNot(isIgnored)
        .foreach(tryHandleQuiet)
    finally stream.close()

  private def loop(): Unit =
    while running.get() do
      val key = watchService.take()
      try
        key.pollEvents().asScala.foreach { ev =>
          if ev.kind() == StandardWatchEventKinds.OVERFLOW then
            log.warn("WatchService overflow — rescanning root")
            rootRef.foreach { root =>
              try catchUp(root)
              catch case ioe: IOException => log.error("Catch-up rescan failed", ioe)
            }
          else
            val e = ev.asInstanceOf[WatchEvent[Path]]
            rootRef.foreach { root =>
              val absolute = root.resolve(e.context())
              if Files.isRegularFile(absolute) && !isIgnored(absolute) then tryHandleQuiet(absolute)
            }
        }
      finally
        if !key.reset() then
          log.warn("WatchKey reset returned false — directory inaccessible; stopping")
          running.set(false)

  private def tryHandleQuiet(file: Path): Unit =
    try handle(file)
    catch
      case NonFatal(t) =>
        log.error("Failed to handle landed file {}: {}", file, t.getMessage, t)
        moveToFailed(file, t)
        val _ = failed.incrementAndGet()

  private def handle(file: Path): Unit =
    if !waitUntilQuiet(file) then
      log.warn(
        "File {} never became quiet within {}ms; moving to _failed",
        file,
        config.watcher.quietPeriodMs * 30L
      )
      moveToFailed(file, new IllegalStateException("file never quiesced"))
      val _ = failed.incrementAndGet()
    else
      val name = file.getFileName.toString
      builder.matchFile(name) match
        case None =>
          log.warn("No dataset mapping for {} — moving to _failed", name)
          moveToFailed(file, new NoSuchElementException(s"No dataset mapping matches filename: $name"))
          val _ = failed.incrementAndGet()
        case Some(mapping) =>
          val md5 = checksum.md5Hex(file)
          val key = builder.objectKey(name, mapping.datasetId)
          val s3Url = uploader.upload(file, key, Some(contentTypeFor(mapping.format)))

          val envelope = builder.build(name, mapping, s3Url, md5, None, None, None)
          validator.validateOrThrow(envelope)
          // EventPublisher emits the POINTER_PUBLISHED audit_event in its send callback.
          val _ = Await.result(publisher.publish(envelope), 2.minutes)

          // Record the drop->ingest in replay_log so the control plane has a single,
          // queryable provenance row per payload pointer (watcher drops + manual replays alike).
          audit.logReplay(
            Some(envelope.datasetId),
            Some(envelope.s3Path),
            Some(envelope.ingestMode.wire),
            parseUuid(envelope.eventId),
            Some(ServiceName),
            Some("INGESTED")
          )

          moveToProcessed(file)
          val _ = processed.incrementAndGet()

  /**
   * Returns true when the file size has been stable for at least quietPeriodMs.
   * Bails out after ~30 polls so we don't loop forever on a stuck file.
   */
  private def waitUntilQuiet(file: Path): Boolean =
    val quiet = config.watcher.quietPeriodMs
    val poll = config.watcher.pollIntervalMs
    var lastSize = -1L
    var stableSince = 0L
    var attempts = 0
    val maxAttempts = math.max(30L, quiet * 30L / math.max(1L, poll)).toInt
    var result = false
    var done = false

    while !done && attempts < maxAttempts && running.get() do
      attempts += 1
      if !Files.exists(file) then done = true
      else
        val size =
          try Files.readAttributes(file, classOf[BasicFileAttributes]).size()
          catch case _: IOException => -2L
        if size == -2L then done = true
        else
          val now = System.currentTimeMillis()
          if size == lastSize then
            if stableSince == 0L then stableSince = now
            if now - stableSince >= quiet && size > 0L then
              result = true
              done = true
          else
            lastSize = size
            stableSince = 0L
          if !done then Thread.sleep(poll)
    result

  private def isIgnored(file: Path): Boolean =
    val name = file.getFileName
    ignored.exists(_.matches(name))

  private def moveToProcessed(file: Path): Unit =
    rootRef.foreach { root =>
      val target = stampedSubdir(processedRoot(root)).resolve(file.getFileName)
      val _ = Files.createDirectories(target.getParent)
      val _ = Files.move(file, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE)
      log.info("Moved {} -> {}", file, target)
    }

  private def moveToFailed(file: Path, cause: Throwable): Unit =
    val name = file.getFileName.toString
    rootRef.foreach { root =>
      try
        val target = stampedSubdir(failedRoot(root)).resolve(file.getFileName)
        val _ = Files.createDirectories(target.getParent)
        val _ = Files.move(file, target, StandardCopyOption.REPLACE_EXISTING)
        val sidecar = target.resolveSibling(name + ".error.txt")
        val _ = Files.writeString(sidecar, s"${cause.getClass.getName}: ${String.valueOf(cause.getMessage)}")
        log.warn("Quarantined {} -> {}", file, target)
      catch case ioe: IOException => log.error("Failed to quarantine {}", file, ioe)
    }
    // Surface the quarantine in the audit feed regardless of whether the physical move
    // succeeded. Best-effort and off the hot path.
    val payload = Json.stringify(
      Json.obj(
        "fileName" -> name,
        "cause"    -> cause.getClass.getName,
        "message"  -> String.valueOf(cause.getMessage)
      )
    )
    audit.logEvent(ServiceName, "FILE_QUARANTINED", "WARN", None, None, Some(payload))

  private def processedRoot(root: Path): Path = root.resolve(config.watcher.processedSubdir)
  private def failedRoot(root: Path): Path = root.resolve(config.watcher.failedSubdir)

  private def stampedSubdir(root: Path): Path =
    val now = OffsetDateTime.now(ZoneOffset.UTC)
    root.resolve(f"${now.getYear}%04d").resolve(f"${now.getMonthValue}%02d")

  private def contentTypeFor(format: String): String = format match
    case "csv"             => "text/csv"
    case "tsv" | "psv"     => "text/plain"
    case "json" | "ndjson" => "application/json"
    case "parquet"         => "application/x-parquet"
    case "zip"             => "application/zip"
    case _                 => "application/octet-stream"

  override def requestShutdown(): Unit =
    running.set(false)
    statusRef = WatcherStatus.STOPPED
    closeQuietly()

  private def closeQuietly(): Unit =
    if watchService != null then
      try watchService.close()
      catch case _: IOException => () // best-effort

  private def parseUuid(s: String): Option[UUID] =
    if s == null || s.isBlank then None
    else
      try Some(UUID.fromString(s))
      catch case _: IllegalArgumentException => None

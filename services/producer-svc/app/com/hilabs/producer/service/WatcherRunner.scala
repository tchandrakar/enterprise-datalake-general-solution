package com.hilabs.producer.service

import org.slf4j.LoggerFactory
import play.api.inject.ApplicationLifecycle

import java.util.concurrent.{Executors, ThreadFactory, TimeUnit}
import javax.inject.{Inject, Singleton}
import scala.concurrent.Future

/**
 * Boots the [[WatcherService]] on a dedicated platform thread at application start, and stops
 * it cleanly on shutdown via Play's [[ApplicationLifecycle]].
 *
 * The watcher runs a loop that blocks in `WatchService.take()`, so it must NOT run on Play's
 * default execution context — it gets its own single-thread executor here. This class is bound
 * `asEagerSingleton()` in [[Module]] so the loop starts as soon as the app comes up.
 */
@Singleton
final class WatcherRunner @Inject() (
    watcher: WatcherService,
    lifecycle: ApplicationLifecycle
):

  private val log = LoggerFactory.getLogger(classOf[WatcherRunner])

  private val threadFactory: ThreadFactory = (r: Runnable) =>
    val t = new Thread(r, "drop-watcher")
    t.setDaemon(false)
    t

  private val executor = Executors.newSingleThreadExecutor(threadFactory)

  log.info("Starting drop-watcher event loop on a dedicated thread")
  private val watchTask: Runnable = () =>
    try watcher.run()
    catch case t: Throwable => log.error("Drop-watcher event loop crashed", t)
  private val _ = executor.submit(watchTask)

  lifecycle.addStopHook { () =>
    Future.successful {
      log.info("Shutting down drop-watcher")
      watcher.requestShutdown()
      executor.shutdown()
      try
        if !executor.awaitTermination(10, TimeUnit.SECONDS) then
          val _ = executor.shutdownNow()
      catch
        case _: InterruptedException =>
          Thread.currentThread().interrupt()
          val _ = executor.shutdownNow()
      ()
    }
  }

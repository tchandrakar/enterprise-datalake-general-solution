package com.hilabs.producer.config;

import com.hilabs.producer.service.WatcherService;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.event.EventListener;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Boots the {@link WatcherService} on a dedicated platform thread once Spring is fully up.
 * The watcher runs an event loop that blocks in {@code WatchService.take()}; running it on
 * a normal {@code @PostConstruct} would deadlock context init.
 */
@Slf4j
@Configuration
@RequiredArgsConstructor
public class WatcherConfig {

    private final ObjectProvider<WatcherService> watcherProvider;
    private ExecutorService executor;
    private WatcherService watcher;

    @Bean(name = "watcherExecutor")
    public ExecutorService watcherExecutor() {
        this.executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "drop-watcher");
            t.setDaemon(false);
            return t;
        });
        return executor;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void startWatcher() {
        this.watcher = watcherProvider.getIfAvailable();
        if (watcher == null) {
            log.warn("WatcherService bean not available; drop-watcher will not start.");
            return;
        }
        log.info("Starting drop-watcher event loop on a dedicated thread");
        executor.submit(() -> {
            try {
                watcher.run();
            } catch (Throwable t) {
                log.error("Drop-watcher event loop crashed", t);
            }
        });
    }

    @PreDestroy
    public void stop() {
        log.info("Shutting down drop-watcher");
        if (watcher != null) {
            watcher.requestShutdown();
        }
        if (executor != null) {
            executor.shutdown();
            try {
                if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                    executor.shutdownNow();
                }
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                executor.shutdownNow();
            }
        }
    }
}

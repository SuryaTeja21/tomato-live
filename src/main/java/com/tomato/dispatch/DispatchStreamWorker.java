package com.tomato.dispatch;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.data.redis.connection.stream.*;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

@Component
public class DispatchStreamWorker implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(DispatchStreamWorker.class);

    private final StringRedisTemplate redis;
    private final DispatchService dispatchService;
    private final int workerThreads;
    private final String consumerName = "worker-" + UUID.randomUUID();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private ExecutorService readerExecutor;
    private ExecutorService workerExecutor;
    private Semaphore inflight;

    public DispatchStreamWorker(
            StringRedisTemplate redis,
            DispatchService dispatchService,
            @Value("${app.dispatch.worker-threads:6}") int workerThreads) {
        this.redis = redis;
        this.dispatchService = dispatchService;
        this.workerThreads = Math.max(1, workerThreads);
    }

    @Override
    public void start() {
        if (!running.compareAndSet(false, true)) return;
        ensureGroupExists();
        inflight = new Semaphore(workerThreads * 2);
        AtomicInteger threadNum = new AtomicInteger(1);
        workerExecutor = Executors.newFixedThreadPool(workerThreads, r -> {
            Thread t = new Thread(r, "dispatch-worker-" + threadNum.getAndIncrement());
            t.setDaemon(true);
            return t;
        });
        readerExecutor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "dispatch-stream-reader");
            t.setDaemon(true);
            return t;
        });
        readerExecutor.submit(this::pollLoop);
    }

    @Override
    public void stop() {
        if (!running.compareAndSet(true, false)) return;
        if (readerExecutor != null) {
            readerExecutor.shutdownNow();
            try {
                readerExecutor.awaitTermination(2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        if (workerExecutor != null) {
            workerExecutor.shutdownNow();
            try {
                workerExecutor.awaitTermination(2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    private void ensureGroupExists() {
        try {
            redis.execute((RedisCallback<Object>) connection -> {
                connection.streamCommands().xGroupCreate(
                    DispatchService.STREAM_KEY.getBytes(StandardCharsets.UTF_8),
                    DispatchService.GROUP_NAME,
                    ReadOffset.from("0-0"),
                    true
                );
                return null;
            });
        } catch (Exception e) {
            String msg = e.getMessage();
            if (msg == null || !msg.contains("BUSYGROUP")) {
                log.debug("Stream group init note: {}", msg);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private void pollLoop() {
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                List<MapRecord<String, Object, Object>> records = redis.opsForStream().read(
                    Consumer.from(DispatchService.GROUP_NAME, consumerName),
                    StreamReadOptions.empty().count(16).block(Duration.ofMillis(400)),
                    StreamOffset.create(DispatchService.STREAM_KEY, ReadOffset.lastConsumed())
                );
                if (records == null || records.isEmpty()) continue;

                for (MapRecord<String, Object, Object> record : records) {
                    inflight.acquire();
                    try {
                        workerExecutor.submit(() -> {
                            try {
                                Object rawId = record.getValue().get("order_id");
                                if (rawId != null) {
                                    dispatchService.tryAssignNextOffer(UUID.fromString(rawId.toString()));
                                }
                            } catch (Exception e) {
                                log.warn("Error dispatching stream record {}", record.getId(), e);
                            } finally {
                                try {
                                    redis.opsForStream().acknowledge(
                                        DispatchService.STREAM_KEY, DispatchService.GROUP_NAME, record.getId());
                                    redis.opsForStream().delete(DispatchService.STREAM_KEY, record.getId());
                                } catch (Exception ackErr) {
                                    log.debug("Failed to ACK/DEL stream record {}", record.getId(), ackErr);
                                } finally {
                                    inflight.release();
                                }
                            }
                        });
                    } catch (RuntimeException submitErr) {
                        inflight.release();
                        throw submitErr;
                    }
                }
            } catch (Exception e) {
                if (!running.get() || Thread.currentThread().isInterrupted()) break;
                String msg = e.getMessage();
                if (msg != null && msg.contains("NOGROUP")) {
                    ensureGroupExists();
                } else {
                    log.debug("Dispatch stream poll error: {}", msg);
                    try {
                        Thread.sleep(250);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
        }
    }
}

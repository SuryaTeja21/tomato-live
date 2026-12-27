package com.tomato.dispatch;

import com.tomato.dispatch.SurgeCalculator.PrioritizedOrder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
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

                if (records.size() == 1) {
                    submitRecord(records.get(0));
                    continue;
                }

                dispatchPrioritizedBatch(records);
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

    private void dispatchPrioritizedBatch(List<MapRecord<String, Object, Object>> records) throws InterruptedException {
        Map<UUID, List<MapRecord<String, Object, Object>>> byOrder = new LinkedHashMap<>();
        List<MapRecord<String, Object, Object>> orphanRecords = new ArrayList<>();

        for (MapRecord<String, Object, Object> rec : records) {
            UUID oid = parseOrderId(rec);
            if (oid == null) {
                orphanRecords.add(rec);
            } else {
                byOrder.computeIfAbsent(oid, k -> new ArrayList<>()).add(rec);
            }
        }

        for (MapRecord<String, Object, Object> orphan : orphanRecords) {
            submitRecord(orphan);
        }

        if (byOrder.size() <= 1) {
            for (List<MapRecord<String, Object, Object>> group : byOrder.values()) {
                for (MapRecord<String, Object, Object> rec : group) {
                    submitRecord(rec);
                }
            }
            return;
        }

        List<PrioritizedOrder> ranked = dispatchService.prioritizeReadyOrders(byOrder.keySet());
        List<List<MapRecord<String, Object, Object>>> tiers = new ArrayList<>();
        Long currentPressureBucket = null;
        List<MapRecord<String, Object, Object>> currentTier = null;

        for (PrioritizedOrder po : ranked) {
            long pressureBucket = po.quantizedPressure() / 1000L; // 0.001x pressure granularity
            if (currentTier == null || !Objects.equals(currentPressureBucket, pressureBucket)) {
                currentTier = new ArrayList<>();
                tiers.add(currentTier);
                currentPressureBucket = pressureBucket;
            }
            currentTier.addAll(byOrder.getOrDefault(po.orderId(), List.of()));
        }

        for (int t = 0; t < tiers.size(); t++) {
            List<MapRecord<String, Object, Object>> tier = tiers.get(t);
            boolean awaitTier = tiers.size() > 1 && t < tiers.size() - 1;
            CountDownLatch latch = awaitTier ? new CountDownLatch(tier.size()) : null;
            for (MapRecord<String, Object, Object> rec : tier) {
                submitRecord(rec, latch);
            }
            if (latch != null) {
                latch.await();
            }
        }
    }

    private Future<?> submitRecord(MapRecord<String, Object, Object> record) throws InterruptedException {
        return submitRecord(record, null);
    }

    private Future<?> submitRecord(MapRecord<String, Object, Object> record, CountDownLatch completionLatch)
            throws InterruptedException {
        inflight.acquire();
        try {
            return workerExecutor.submit(() -> {
                try {
                    UUID oid = parseOrderId(record);
                    if (oid != null) {
                        dispatchService.tryAssignNextOffer(oid);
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
                        if (completionLatch != null) {
                            completionLatch.countDown();
                        }
                        inflight.release();
                    }
                }
            });
        } catch (RuntimeException submitErr) {
            if (completionLatch != null) {
                completionLatch.countDown();
            }
            inflight.release();
            throw submitErr;
        }
    }

    private static UUID parseOrderId(MapRecord<String, Object, Object> record) {
        Object rawId = record.getValue().get("order_id");
        if (rawId == null) return null;
        try {
            return UUID.fromString(rawId.toString());
        } catch (IllegalArgumentException e) {
            return null;
        }
    }
}

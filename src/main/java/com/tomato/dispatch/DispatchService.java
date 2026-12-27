package com.tomato.dispatch;

import com.tomato.dispatch.SurgeCalculator.PrioritizedOrder;
import com.tomato.dispatch.SurgeCalculator.ScoredCandidate;
import com.tomato.orders.OrderReadyEvent;
import com.tomato.orders.OrderUpdatedEvent;
import com.tomato.orders.RiderCapacityFreedEvent;
import com.tomato.riders.RiderDtos.*;
import com.tomato.riders.RiderLocationService;
import com.tomato.riders.RiderLocationService.NearbyRider;
import com.tomato.riders.RiderOnlineEvent;
import com.tomato.tracking.EtaCalculator;
import jakarta.annotation.PreDestroy;
import java.sql.Array;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.event.EventListener;
import org.springframework.data.redis.connection.RedisStreamCommands.XAddOptions;
import org.springframework.data.redis.connection.stream.StreamRecords;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

@Service
public class DispatchService {
    public static final String STREAM_KEY = "dispatch:orders";
    public static final String GROUP_NAME = "dispatch-workers";
    private static final Logger log = LoggerFactory.getLogger(DispatchService.class);

    private final JdbcTemplate db;
    private final StringRedisTemplate redis;
    private final RiderLocationService locations;
    private final ApplicationEventPublisher events;
    private final SurgeCalculator surge;
    private final TransactionTemplate txTemplate;
    private final long offerTtlMs;
    private final double radiusKm;
    private final long retryCooldownMs;
    private final long streamMaxLen;
    private final boolean batchEnabled;
    private final double batchMaxDeliveryKm;
    private final Set<UUID> verifiedRiders = ConcurrentHashMap.newKeySet();
    private final ReentrantLock[] riderLocks = createRiderLocks();
    private final AtomicBoolean recoveryKickScheduled = new AtomicBoolean(false);
    private final ScheduledExecutorService wakeExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "dispatch-capacity-wake");
        t.setDaemon(true);
        return t;
    });

    private final Object offerLock = new Object();
    private boolean offerWorkPending = true;
    private long offerGen = 1;

    private final Object readyLock = new Object();
    private boolean readyWorkPending = true;
    private long readyGen = 1;

    public DispatchService(
            JdbcTemplate db,
            StringRedisTemplate redis,
            RiderLocationService locations,
            ApplicationEventPublisher events,
            SurgeCalculator surge,
            PlatformTransactionManager txManager,
            @Value("${app.dispatch.offer-ttl-ms:30000}") long offerTtlMs,
            @Value("${app.dispatch.radius-km:15.0}") double radiusKm,
            @Value("${app.dispatch.retry-cooldown-ms:5000}") long retryCooldownMs,
            @Value("${app.dispatch.stream-maxlen:10000}") long streamMaxLen,
            @Value("${app.dispatch.batch-enabled:true}") boolean batchEnabled,
            @Value("${app.dispatch.batch-max-delivery-km:1.0}") double batchMaxDeliveryKm) {
        this.db = db;
        this.redis = redis;
        this.locations = locations;
        this.events = events;
        this.surge = surge;
        this.txTemplate = new TransactionTemplate(txManager);
        this.offerTtlMs = offerTtlMs;
        this.radiusKm = radiusKm;
        this.retryCooldownMs = retryCooldownMs;
        this.streamMaxLen = Math.max(100, streamMaxLen);
        this.batchEnabled = batchEnabled;
        this.batchMaxDeliveryKm = Math.max(0.0, batchMaxDeliveryKm);
    }

    @PreDestroy
    public void shutdown() {
        wakeExecutor.shutdownNow();
    }

    @EventListener(ApplicationReadyEvent.class)
    public void runStartupRecoverySweep() {
        markOfferWorkPending();
        markReadyWorkPending();
        expirePendingOffers();
        recoveryAndPruneSweep();
    }

    public void markOfferWorkPending() {
        synchronized (offerLock) {
            offerGen++;
            offerWorkPending = true;
        }
    }

    public void markReadyWorkPending() {
        synchronized (readyLock) {
            readyGen++;
            readyWorkPending = true;
        }
    }

    public boolean isOfferWorkPending() {
        synchronized (offerLock) {
            return offerWorkPending;
        }
    }

    public boolean isReadyWorkPending() {
        synchronized (readyLock) {
            return readyWorkPending;
        }
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void onOrderReady(OrderReadyEvent event) {
        markReadyWorkPending();
        try {
            enqueueReadyOrder(event.orderId());
        } catch (Exception e) {
            log.warn("Failed to enqueue READY order {} to Redis stream; recovery sweep will retry", event.orderId(), e);
        }
    }

    public void enqueueReadyOrder(UUID orderId) {
        redis.opsForStream().add(
            StreamRecords.newRecord()
                .in(STREAM_KEY)
                .ofMap(Map.of("order_id", orderId.toString())),
            XAddOptions.maxlen(streamMaxLen).approximateTrimming(true)
        );
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void onRiderCapacityFreed(RiderCapacityFreedEvent event) {
        if (!isReadyWorkPending()) return;
        scheduleWakeupPass(0);
    }

    @EventListener
    public void onRiderOnline(RiderOnlineEvent event) {
        if (!isReadyWorkPending()) return;
        scheduleWakeupPass(0);
    }

    private void scheduleWakeupPass(int minAgeSec) {
        if (recoveryKickScheduled.compareAndSet(false, true)) {
            wakeExecutor.schedule(() -> {
                recoveryKickScheduled.set(false);
                try {
                    requeueMissedReadyOrders(minAgeSec);
                } catch (Exception e) {
                    log.debug("Dispatch wake-up recovery pass failed", e);
                }
            }, 50, TimeUnit.MILLISECONDS);
        }
    }

    /**
     * Ranks candidate order IDs by local demand pressure (READY unassigned demand vs free online riders
     * within surge-radius-km), wait-time boost, and deterministic tie-breakers (ready_at ASC, order_id ASC).
     */
    public List<PrioritizedOrder> prioritizeReadyOrders(Collection<UUID> orderIds) {
        if (orderIds == null || orderIds.isEmpty()) {
            return List.of();
        }
        List<UUID> uniqueIds = orderIds.stream().distinct().toList();
        if (uniqueIds.size() == 1 || !surge.isSurgeEnabled()) {
            return uniqueIds.stream()
                .map(id -> new PrioritizedOrder(id, SurgeCalculator.quantize(1.0), SurgeCalculator.quantize(1.0), 0, null))
                .toList();
        }

        List<ReadyOrderMeta> allReady = (batchEnabled || surge.isSurgeEnabled())
            ? loadReadyUnassignedOrders()
            : List.of();
        Map<UUID, ReadyOrderMeta> byId = new HashMap<>(allReady.size());
        for (ReadyOrderMeta row : allReady) {
            byId.put(row.id(), row);
        }

        Map<String, List<NearbyRider>> geoCache = new HashMap<>();
        Set<UUID> allNearbyRiderIds = new LinkedHashSet<>();
        Map<UUID, List<NearbyRider>> nearbyByOrder = new HashMap<>();

        for (UUID id : uniqueIds) {
            ReadyOrderMeta meta = byId.get(id);
            if (meta == null || meta.restLat() == null || meta.restLng() == null) continue;
            String key = coordCacheKey(meta.restLat(), meta.restLng());
            List<NearbyRider> near = geoCache.computeIfAbsent(key,
                k -> locations.findNearestOnlineRiders(meta.restLat(), meta.restLng(), surge.surgeRadiusKm(), 100));
            nearbyByOrder.put(id, near);
            for (NearbyRider r : near) {
                allNearbyRiderIds.add(r.riderId());
            }
        }

        Map<UUID, Integer> freeSlots = allNearbyRiderIds.isEmpty()
            ? Collections.emptyMap()
            : findFreeCapacityByRider(allNearbyRiderIds.toArray(UUID[]::new));

        Instant now = Instant.now();
        List<PrioritizedOrder> prioritized = new ArrayList<>(uniqueIds.size());
        for (UUID id : uniqueIds) {
            ReadyOrderMeta meta = byId.get(id);
            if (meta == null || meta.restLat() == null || meta.restLng() == null) {
                prioritized.add(new PrioritizedOrder(id, SurgeCalculator.quantize(1.0), SurgeCalculator.quantize(1.0), 0, null));
                continue;
            }
            int demand = 0;
            for (ReadyOrderMeta q : allReady) {
                if (q.restLat() == null || q.restLng() == null) continue;
                if (EtaCalculator.haversineKm(meta.restLat(), meta.restLng(), q.restLat(), q.restLng()) <= surge.surgeRadiusKm()) {
                    demand++;
                }
            }
            int supply = 0;
            for (NearbyRider r : nearbyByOrder.getOrDefault(id, List.of())) {
                if (freeSlots.getOrDefault(r.riderId(), 0) > 0) {
                    supply++;
                }
            }
            double pressure = surge.calculatePressure(demand, supply);
            double score = surge.orderPriorityScore(pressure, meta.readyAt(), now);
            prioritized.add(new PrioritizedOrder(
                id,
                SurgeCalculator.quantize(score),
                SurgeCalculator.quantize(pressure),
                demand,
                meta.readyAt()
            ));
        }
        prioritized.sort(SurgeCalculator.ORDER_PRIORITY_COMPARATOR);
        return prioritized;
    }

    public boolean tryAssignNextOffer(UUID orderId) {
        var orderRows = db.query("""
            SELECT o.status, o.rider_id, r.lat AS rest_lat, r.lng AS rest_lng,
                   COALESCE(o.delivery_lat, c.lat) AS dest_lat,
                   COALESCE(o.delivery_lng, c.lng) AS dest_lng,
                   o.ready_at,
                   EXISTS (
                       SELECT 1 FROM offers f
                       WHERE f.order_id = o.id
                         AND (f.status = 'ACCEPTED' OR (f.status = 'PENDING' AND f.expires_at > now()))
                   ) AS has_active_offer,
                   EXISTS (
                       SELECT 1 FROM offers f2
                       WHERE f2.order_id = o.id AND f2.status = 'EXPIRED'
                   ) AS has_expired_offer
            FROM orders o
            JOIN users r ON r.id = o.restaurant_id
            JOIN users c ON c.id = o.customer_id
            WHERE o.id = ?
            """, (rs, i) -> new OrderDispatchInfo(
            rs.getString("status"),
            rs.getObject("rider_id", UUID.class),
            rs.getObject("rest_lat", Double.class),
            rs.getObject("rest_lng", Double.class),
            rs.getObject("dest_lat", Double.class),
            rs.getObject("dest_lng", Double.class),
            toInstant(rs.getObject("ready_at", OffsetDateTime.class)),
            rs.getBoolean("has_active_offer"),
            rs.getBoolean("has_expired_offer")
        ), orderId);

        if (orderRows.isEmpty()) return false;
        OrderDispatchInfo order = orderRows.get(0);
        if (!"READY".equals(order.status()) || order.riderId() != null || order.hasActiveOffer()) return false;
        if (order.restLat() == null || order.restLng() == null) return false;

        List<NearbyRider> nearby = locations.findNearestOnlineRiders(order.restLat(), order.restLng(), radiusKm, 100);
        if (nearby.isEmpty()) {
            markReadyWorkPending();
            return false;
        }

        UUID[] nearbyIds = nearby.stream().map(NearbyRider::riderId).toArray(UUID[]::new);
        Map<UUID, Integer> freeSlots = findFreeCapacityByRider(nearbyIds);
        if (freeSlots.isEmpty()) {
            markReadyWorkPending();
            return false;
        }

        List<ReadyOrderMeta> allReady = (batchEnabled || surge.isSurgeEnabled())
            ? loadReadyUnassignedOrders()
            : List.of();
        List<NearbyRider> freeNearby = new ArrayList<>();
        for (NearbyRider r : nearby) {
            if (freeSlots.getOrDefault(r.riderId(), 0) > 0) {
                freeNearby.add(r);
            }
        }

        Map<UUID, Long> orderExpiredByRider = order.hasExpiredOffer()
            ? loadExpiredByRiderForOrders(List.of(orderId)).getOrDefault(orderId, Collections.emptyMap())
            : Collections.emptyMap();

        long nowMs = System.currentTimeMillis();
        Map<String, Integer> surgeSupplyCache = new HashMap<>();

        // 1. Try 2-order route batching first when eligible nearby peers & capacity>=2 riders exist.
        if (batchEnabled && order.destLat() != null && order.destLng() != null) {
            List<ReadyOrderMeta> eligiblePeers = findEligibleBatchPeers(orderId, order, allReady);
            boolean hasBatchCapableRider = freeSlots.values().stream().anyMatch(slots -> slots >= 2);
            if (!eligiblePeers.isEmpty() && hasBatchCapableRider) {
                int peerLimit = Math.min(eligiblePeers.size(), 5);
                List<ReadyOrderMeta> boundedPeers = eligiblePeers.subList(0, peerLimit);
                List<UUID> peerIds = boundedPeers.stream().map(ReadyOrderMeta::id).toList();
                Map<UUID, Map<UUID, Long>> peerExpiredMap = loadExpiredByRiderForOrders(peerIds);

                for (ReadyOrderMeta peer : boundedPeers) {
                    Map<UUID, Long> peerExpByRider = peerExpiredMap.getOrDefault(peer.id(), Collections.emptyMap());
                    List<ScoredCandidate> batchCandidates = rankBatchCandidates(
                        orderId, order, peer, freeNearby, freeSlots, allReady,
                        orderExpiredByRider, peerExpByRider, nowMs, surgeSupplyCache);
                    if (batchCandidates.isEmpty()) continue;

                    BatchOutcome outcome = tryDispatchBatchCandidates(orderId, peer.id(), batchCandidates);
                    if (outcome == BatchOutcome.CREATED) {
                        markOfferWorkPending();
                        return true;
                    }
                    if (outcome == BatchOutcome.TARGET_ORDER_INELIGIBLE) {
                        return false;
                    }
                }
            }
        }

        // 2. Single-order fallback (surge-aware rider ranking, zero delay).
        List<ScoredCandidate> singleCandidates = rankSingleCandidates(
            orderId, order, null, freeNearby, freeSlots, allReady,
            orderExpiredByRider, nowMs, surgeSupplyCache);
        if (singleCandidates.isEmpty()) {
            markReadyWorkPending();
            return false;
        }

        List<UUID> deferredLocked = new ArrayList<>();
        for (ScoredCandidate cand : singleCandidates) {
            ReentrantLock lock = riderLock(cand.riderId());
            if (!lock.tryLock()) {
                deferredLocked.add(cand.riderId());
                continue;
            }
            try {
                int outcome = tryInsertOfferUnderLock(orderId, cand.riderId());
                if (outcome == 1) {
                    markOfferWorkPending();
                    return true;
                }
                if (outcome < 0) return false;
            } finally {
                lock.unlock();
            }
        }

        for (UUID candidateId : deferredLocked) {
            ReentrantLock lock = riderLock(candidateId);
            lock.lock();
            try {
                int outcome = tryInsertOfferUnderLock(orderId, candidateId);
                if (outcome == 1) {
                    markOfferWorkPending();
                    return true;
                }
                if (outcome < 0) return false;
            } finally {
                lock.unlock();
            }
        }
        markReadyWorkPending();
        return false;
    }

    private List<ReadyOrderMeta> findEligibleBatchPeers(
            UUID targetOrderId, OrderDispatchInfo target, List<ReadyOrderMeta> allReady) {
        List<PeerCandidate> peers = new ArrayList<>();
        for (ReadyOrderMeta candidate : allReady) {
            if (candidate.id().equals(targetOrderId) || candidate.hasActiveOffer()) continue;
            if (candidate.restLat() == null || candidate.restLng() == null) continue;
            if (candidate.destLat() == null || candidate.destLng() == null) continue;
            double destDistKm = EtaCalculator.haversineKm(
                target.destLat(), target.destLng(), candidate.destLat(), candidate.destLng());
            if (destDistKm <= batchMaxDeliveryKm) {
                peers.add(new PeerCandidate(candidate, SurgeCalculator.quantize(destDistKm)));
            }
        }
        peers.sort(Comparator.comparingLong(PeerCandidate::quantizedDestKm)
            .thenComparing(p -> p.order().readyAt() == null ? Instant.MAX : p.order().readyAt())
            .thenComparing(p -> p.order().id()));
        return peers.stream().map(PeerCandidate::order).toList();
    }

    private List<ScoredCandidate> rankBatchCandidates(
            UUID targetOrderId,
            OrderDispatchInfo targetOrder,
            ReadyOrderMeta peer,
            List<NearbyRider> freeNearby,
            Map<UUID, Integer> freeSlots,
            List<ReadyOrderMeta> allReady,
            Map<UUID, Long> targetExp,
            Map<UUID, Long> peerExp,
            long nowMs,
            Map<String, Integer> surgeSupplyCache) {
        List<ScoredCandidate> fresh = new ArrayList<>();
        List<ScoredCandidate> retry = new ArrayList<>();

        for (NearbyRider r : freeNearby) {
            if (freeSlots.getOrDefault(r.riderId(), 0) < 2) continue;
            double distPeerRest = EtaCalculator.haversineKm(r.lat(), r.lng(), peer.restLat(), peer.restLng());
            if (distPeerRest > radiusKm) continue;

            Long tExpMs = targetExp.get(r.riderId());
            Long pExpMs = peerExp.get(r.riderId());
            if ((tExpMs != null && nowMs - tExpMs < retryCooldownMs)
                    || (pExpMs != null && nowMs - pExpMs < retryCooldownMs)) {
                continue;
            }

            double avgPickupDist = 0.5 * (r.distanceKm() + distPeerRest);
            double competingPressure = surge.isSurgeEnabled()
                ? computeCompetingPressureForRider(
                    r, targetOrder.restLat(), targetOrder.restLng(),
                    targetOrderId, peer.id(), allReady, freeNearby, freeSlots, surgeSupplyCache)
                : 1.0;
            double effCost = surge.riderEffectiveCostKm(avgPickupDist, competingPressure);
            long qEff = SurgeCalculator.quantize(effCost);
            long qDist = SurgeCalculator.quantize(avgPickupDist);

            Long maxExp = (tExpMs == null && pExpMs == null) ? null
                : Math.max(tExpMs == null ? 0L : tExpMs, pExpMs == null ? 0L : pExpMs);
            ScoredCandidate sc = new ScoredCandidate(r.riderId(), qEff, qDist, maxExp);
            if (maxExp == null) fresh.add(sc);
            else retry.add(sc);
        }

        fresh.sort(SurgeCalculator.CANDIDATE_COMPARATOR);
        retry.sort(Comparator.comparingLong(ScoredCandidate::expiredAtMs)
            .thenComparing(SurgeCalculator.CANDIDATE_COMPARATOR));

        List<ScoredCandidate> result = new ArrayList<>(fresh.size() + retry.size());
        result.addAll(fresh);
        result.addAll(retry);
        return result;
    }

    private List<ScoredCandidate> rankSingleCandidates(
            UUID targetOrderId,
            OrderDispatchInfo targetOrder,
            UUID excludedPeerId,
            List<NearbyRider> freeNearby,
            Map<UUID, Integer> freeSlots,
            List<ReadyOrderMeta> allReady,
            Map<UUID, Long> expiredByRider,
            long nowMs,
            Map<String, Integer> surgeSupplyCache) {
        List<ScoredCandidate> fresh = new ArrayList<>();
        List<ScoredCandidate> retry = new ArrayList<>();

        for (NearbyRider r : freeNearby) {
            Long expMs = expiredByRider.get(r.riderId());
            if (expMs != null && nowMs - expMs < retryCooldownMs) {
                continue;
            }
            double competingPressure = surge.isSurgeEnabled()
                ? computeCompetingPressureForRider(
                    r, targetOrder.restLat(), targetOrder.restLng(),
                    targetOrderId, excludedPeerId, allReady, freeNearby, freeSlots, surgeSupplyCache)
                : 1.0;
            double effCost = surge.riderEffectiveCostKm(r.distanceKm(), competingPressure);
            ScoredCandidate sc = new ScoredCandidate(
                r.riderId(),
                SurgeCalculator.quantize(effCost),
                SurgeCalculator.quantize(r.distanceKm()),
                expMs);
            if (expMs == null) fresh.add(sc);
            else retry.add(sc);
        }

        fresh.sort(SurgeCalculator.CANDIDATE_COMPARATOR);
        retry.sort(Comparator.comparingLong(ScoredCandidate::expiredAtMs)
            .thenComparing(SurgeCalculator.CANDIDATE_COMPARATOR));

        List<ScoredCandidate> ordered = new ArrayList<>(fresh.size() + retry.size());
        ordered.addAll(fresh);
        ordered.addAll(retry);
        return ordered;
    }

    private double computeCompetingPressureForRider(
            NearbyRider rider,
            double targetRestLat,
            double targetRestLng,
            UUID targetOrderId,
            UUID peerOrderId,
            List<ReadyOrderMeta> allReady,
            List<NearbyRider> freeNearby,
            Map<UUID, Integer> freeSlots,
            Map<String, Integer> surgeSupplyCache) {
        int competingDemand = 0;
        for (ReadyOrderMeta q : allReady) {
            if (q.id().equals(targetOrderId) || q.id().equals(peerOrderId)) continue;
            if (q.restLat() == null || q.restLng() == null) continue;
            if (SurgeCalculator.isCompetingHotspotOrder(
                    rider.lat(), rider.lng(),
                    targetRestLat, targetRestLng,
                    q.restLat(), q.restLng(),
                    surge.surgeRadiusKm())) {
                competingDemand++;
            }
        }
        if (competingDemand == 0) {
            return 1.0;
        }

        int competingSupply;
        if (rider.distanceKm() + surge.surgeRadiusKm() <= radiusKm) {
            int count = 0;
            for (NearbyRider other : freeNearby) {
                if (freeSlots.getOrDefault(other.riderId(), 0) > 0
                        && EtaCalculator.haversineKm(rider.lat(), rider.lng(), other.lat(), other.lng()) <= surge.surgeRadiusKm()) {
                    count++;
                }
            }
            competingSupply = count;
        } else {
            String key = coordCacheKey(rider.lat(), rider.lng());
            competingSupply = surgeSupplyCache.computeIfAbsent(key, k -> {
                List<NearbyRider> localOnline = locations.findNearestOnlineRiders(
                    rider.lat(), rider.lng(), surge.surgeRadiusKm(), 100);
                if (localOnline.isEmpty()) return 0;
                UUID[] ids = localOnline.stream().map(NearbyRider::riderId).toArray(UUID[]::new);
                return findFreeCapacityByRider(ids).size();
            });
        }
        return surge.calculatePressure(competingDemand, competingSupply);
    }

    private BatchOutcome tryDispatchBatchCandidates(UUID targetOrderId, UUID peerId, List<ScoredCandidate> candidates) {
        List<UUID> deferred = new ArrayList<>();
        for (ScoredCandidate cand : candidates) {
            ReentrantLock lock = riderLock(cand.riderId());
            if (!lock.tryLock()) {
                deferred.add(cand.riderId());
                continue;
            }
            try {
                BatchOutcome outcome = createBatchOffers(cand.riderId(), targetOrderId, peerId);
                if (outcome != BatchOutcome.RIDER_FULL) {
                    return outcome;
                }
            } finally {
                lock.unlock();
            }
        }
        for (UUID candId : deferred) {
            ReentrantLock lock = riderLock(candId);
            lock.lock();
            try {
                BatchOutcome outcome = createBatchOffers(candId, targetOrderId, peerId);
                if (outcome != BatchOutcome.RIDER_FULL) {
                    return outcome;
                }
            } finally {
                lock.unlock();
            }
        }
        return BatchOutcome.RIDER_FULL;
    }

    private BatchOutcome createBatchOffers(UUID riderId, UUID targetOrderId, UUID peerOrderId) {
        UUID minOrder = targetOrderId.compareTo(peerOrderId) < 0 ? targetOrderId : peerOrderId;
        UUID maxOrder = targetOrderId.compareTo(peerOrderId) < 0 ? peerOrderId : targetOrderId;

        return txTemplate.execute(status -> {
            // Strict lock order: orders (id ASC) -> offers -> dispatch_batches -> riders
            List<UUID> lockedOrders = db.query("""
                SELECT id FROM orders
                WHERE id IN (?, ?) AND status = 'READY' AND rider_id IS NULL
                ORDER BY id ASC
                FOR UPDATE
                """, (rs, i) -> rs.getObject("id", UUID.class), minOrder, maxOrder);

            if (lockedOrders.size() < 2) {
                status.setRollbackOnly();
                return stillNeedsOffer(targetOrderId) ? BatchOutcome.PEER_INELIGIBLE : BatchOutcome.TARGET_ORDER_INELIGIBLE;
            }

            Integer activeOffers = db.queryForObject("""
                SELECT count(*) FROM offers
                WHERE order_id IN (?, ?)
                  AND (status = 'ACCEPTED' OR (status = 'PENDING' AND expires_at > now()))
                """, Integer.class, minOrder, maxOrder);
            if (activeOffers != null && activeOffers > 0) {
                status.setRollbackOnly();
                return stillNeedsOffer(targetOrderId) ? BatchOutcome.PEER_INELIGIBLE : BatchOutcome.TARGET_ORDER_INELIGIBLE;
            }

            Integer hasCapacityForBatch = db.queryForObject("""
                SELECT count(*) FROM riders r
                WHERE r.user_id = ?
                  AND (r.active_orders + (
                      SELECT count(*) FROM offers f
                      WHERE f.rider_id = r.user_id AND f.status = 'PENDING' AND f.expires_at > now()
                  )) + 2 <= r.capacity
                """, Integer.class, riderId);
            if (hasCapacityForBatch == null || hasCapacityForBatch == 0) {
                status.setRollbackOnly();
                return BatchOutcome.RIDER_FULL;
            }

            UUID batchId = UUID.randomUUID();
            db.update("INSERT INTO dispatch_batches (id, rider_id, status) VALUES (?, ?, 'PENDING')", batchId, riderId);

            int inserted = db.update("""
                WITH params(offer_id, order_id) AS (
                    VALUES (?::uuid, ?::uuid), (?::uuid, ?::uuid)
                )
                INSERT INTO offers (id, order_id, rider_id, status, expires_at, batch_id)
                SELECT p.offer_id, o.id, r.user_id, 'PENDING', now() + (? * interval '1 millisecond'), ?
                FROM params p
                JOIN orders o ON o.id = p.order_id
                JOIN riders r ON r.user_id = ?
                WHERE o.status = 'READY'
                  AND o.rider_id IS NULL
                  AND NOT EXISTS (
                      SELECT 1 FROM offers f
                      WHERE f.order_id = o.id
                        AND (f.status = 'ACCEPTED' OR (f.status = 'PENDING' AND f.expires_at > now()))
                  )
                  AND (r.active_orders + (
                      SELECT count(*) FROM offers f2
                      WHERE f2.rider_id = r.user_id AND f2.status = 'PENDING' AND f2.expires_at > now()
                  )) + 2 <= r.capacity
                ON CONFLICT DO NOTHING
                """, UUID.randomUUID(), minOrder, UUID.randomUUID(), maxOrder, offerTtlMs, batchId, riderId);

            if (inserted != 2) {
                status.setRollbackOnly();
                return stillNeedsOffer(targetOrderId) ? BatchOutcome.PEER_INELIGIBLE : BatchOutcome.TARGET_ORDER_INELIGIBLE;
            }
            return BatchOutcome.CREATED;
        });
    }

    private List<ReadyOrderMeta> loadReadyUnassignedOrders() {
        return db.query("""
            SELECT o.id, o.ready_at, r.lat AS rest_lat, r.lng AS rest_lng,
                   COALESCE(o.delivery_lat, c.lat) AS dest_lat,
                   COALESCE(o.delivery_lng, c.lng) AS dest_lng,
                   EXISTS (
                       SELECT 1 FROM offers f
                       WHERE f.order_id = o.id
                         AND (f.status = 'ACCEPTED' OR (f.status = 'PENDING' AND f.expires_at > now()))
                   ) AS has_active_offer
            FROM orders o
            JOIN users r ON r.id = o.restaurant_id
            JOIN users c ON c.id = o.customer_id
            WHERE o.status = 'READY' AND o.rider_id IS NULL
            ORDER BY o.ready_at ASC, o.id ASC
            """, (rs, i) -> new ReadyOrderMeta(
            rs.getObject("id", UUID.class),
            toInstant(rs.getObject("ready_at", OffsetDateTime.class)),
            rs.getObject("rest_lat", Double.class),
            rs.getObject("rest_lng", Double.class),
            rs.getObject("dest_lat", Double.class),
            rs.getObject("dest_lng", Double.class),
            rs.getBoolean("has_active_offer")
        ));
    }

    private Map<UUID, Map<UUID, Long>> loadExpiredByRiderForOrders(List<UUID> orderIds) {
        if (orderIds.isEmpty()) return Collections.emptyMap();
        UUID[] idArray = orderIds.toArray(UUID[]::new);
        Map<UUID, Map<UUID, Long>> map = new HashMap<>();
        db.query(con -> {
            PreparedStatement ps = con.prepareStatement("""
                SELECT order_id, rider_id, MAX(expires_at) AS last_expired
                FROM offers
                WHERE order_id = ANY(?) AND status = 'EXPIRED'
                GROUP BY order_id, rider_id
                """);
            ps.setArray(1, con.createArrayOf("uuid", idArray));
            return ps;
        }, (ResultSet rs) -> {
            UUID oId = rs.getObject("order_id", UUID.class);
            UUID rId = rs.getObject("rider_id", UUID.class);
            OffsetDateTime odt = rs.getObject("last_expired", OffsetDateTime.class);
            if (oId != null && rId != null && odt != null) {
                map.computeIfAbsent(oId, k -> new HashMap<>()).put(rId, odt.toInstant().toEpochMilli());
            }
        });
        return map;
    }

    private Map<UUID, Integer> findFreeCapacityByRider(UUID[] candidateArray) {
        Map<UUID, Integer> freeSlots = new LinkedHashMap<>();
        db.query(con -> {
            PreparedStatement ps = con.prepareStatement("""
                SELECT r.user_id, (r.capacity - r.active_orders - COUNT(f.id))::int AS free_slots
                FROM unnest(?::uuid[]) WITH ORDINALITY AS cand(rider_id, ord)
                JOIN riders r ON r.user_id = cand.rider_id
                LEFT JOIN offers f
                  ON f.rider_id = r.user_id AND f.status = 'PENDING' AND f.expires_at > now()
                GROUP BY r.user_id, r.capacity, r.active_orders, cand.ord
                HAVING (r.active_orders + COUNT(f.id)) < r.capacity
                ORDER BY cand.ord ASC
                """);
            Array sqlArray = con.createArrayOf("uuid", candidateArray);
            ps.setArray(1, sqlArray);
            return ps;
        }, (ResultSet rs) -> {
            freeSlots.put(rs.getObject("user_id", UUID.class), rs.getInt("free_slots"));
        });
        return freeSlots;
    }

    private boolean stillNeedsOffer(UUID orderId) {
        Integer cnt = db.queryForObject("""
            SELECT count(*) FROM orders o
            WHERE o.id = ? AND o.status = 'READY' AND o.rider_id IS NULL
              AND NOT EXISTS (
                  SELECT 1 FROM offers f
                  WHERE f.order_id = o.id
                    AND (f.status = 'ACCEPTED' OR (f.status = 'PENDING' AND f.expires_at > now()))
              )
            """, Integer.class, orderId);
        return cnt != null && cnt > 0;
    }

    // Returns 1 = inserted, 0 = candidate full (try next), -1 = order no longer needs offer.
    private int tryInsertOfferUnderLock(UUID orderId, UUID candidateId) {
        Integer result = txTemplate.execute(status -> {
            // Lock order row before inserting offer so concurrent cancelOrder cannot commit after our snapshot.
            List<UUID> locked = db.query("""
                SELECT id FROM orders
                WHERE id = ? AND status = 'READY' AND rider_id IS NULL
                FOR UPDATE
                """, (rs, i) -> rs.getObject("id", UUID.class), orderId);
            if (locked.isEmpty()) {
                return -1;
            }
            UUID offerId = UUID.randomUUID();
            int inserted = db.update("""
                INSERT INTO offers (id, order_id, rider_id, status, expires_at)
                SELECT ?, o.id, r.user_id, 'PENDING', now() + (? * interval '1 millisecond')
                FROM orders o
                JOIN riders r ON r.user_id = ?
                WHERE o.id = ?
                  AND o.status = 'READY'
                  AND o.rider_id IS NULL
                  AND NOT EXISTS (
                      SELECT 1 FROM offers f
                      WHERE f.order_id = o.id
                        AND (f.status = 'ACCEPTED' OR (f.status = 'PENDING' AND f.expires_at > now()))
                  )
                  AND (r.active_orders + (
                      SELECT count(*) FROM offers f
                      WHERE f.rider_id = r.user_id AND f.status = 'PENDING' AND f.expires_at > now()
                  )) < r.capacity
                ON CONFLICT DO NOTHING
                """, offerId, offerTtlMs, candidateId, orderId);
            if (inserted == 1) return 1;

            Integer needsOffer = db.queryForObject("""
                SELECT count(*) FROM orders o
                WHERE o.id = ? AND o.status = 'READY' AND o.rider_id IS NULL
                  AND NOT EXISTS (SELECT 1 FROM offers f WHERE f.order_id = o.id AND f.status IN ('PENDING','ACCEPTED'))
                """, Integer.class, orderId);
            return (needsOffer == null || needsOffer == 0) ? -1 : 0;
        });
        return result == null ? 0 : result;
    }

    private ReentrantLock riderLock(UUID riderId) {
        return riderLocks[(riderId.hashCode() & Integer.MAX_VALUE) % riderLocks.length];
    }

    private static ReentrantLock[] createRiderLocks() {
        ReentrantLock[] locks = new ReentrantLock[256];
        for (int i = 0; i < locks.length; i++) {
            locks[i] = new ReentrantLock();
        }
        return locks;
    }

    public RiderOffersResponse getOffersForRider(UUID riderId) {
        List<OfferSummary> offers = db.query("""
            SELECT f.id AS offer_id, f.order_id
            FROM offers f
            JOIN orders o ON o.id = f.order_id
            WHERE f.rider_id = ?
              AND f.status = 'PENDING'
              AND f.expires_at > now()
              AND o.status = 'READY'
              AND o.rider_id IS NULL
              AND (
                  f.batch_id IS NULL
                  OR (
                      EXISTS (
                          SELECT 1 FROM dispatch_batches b
                          WHERE b.id = f.batch_id AND b.status = 'PENDING'
                      )
                      AND (
                          SELECT count(*) FROM offers f2
                          JOIN orders o2 ON o2.id = f2.order_id
                          WHERE f2.batch_id = f.batch_id
                            AND f2.status = 'PENDING'
                            AND f2.expires_at > now()
                            AND o2.status = 'READY'
                            AND o2.rider_id IS NULL
                      ) = 2
                  )
              )
            ORDER BY f.created_at ASC, f.order_id ASC
            """, (rs, i) -> new OfferSummary(
            rs.getObject("offer_id", UUID.class),
            rs.getObject("order_id", UUID.class)
        ), riderId);
        if (!offers.isEmpty()) {
            verifiedRiders.add(riderId);
            return new RiderOffersResponse(offers);
        }
        if (!verifiedRiders.contains(riderId)) {
            Integer riderExists = db.queryForObject("SELECT count(*) FROM riders WHERE user_id = ?", Integer.class, riderId);
            if (riderExists == null || riderExists == 0) {
                throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Rider not found");
            }
            verifiedRiders.add(riderId);
        }
        return new RiderOffersResponse(offers);
    }

    @Transactional
    public AcceptOfferResponse acceptOffer(UUID riderId, UUID offerId) {
        var offerRows = db.query("""
            SELECT id, order_id, rider_id, status, expires_at, batch_id, accept_called_at
            FROM offers
            WHERE id = ?
            """, (rs, i) -> mapOfferRow(rs), offerId);

        if (offerRows.isEmpty()) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Offer not found");
        }
        OfferRow offer = offerRows.get(0);
        if (!offer.riderId().equals(riderId)) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "Offer does not belong to this rider");
        }

        if (offer.batchId() == null) {
            return acceptSingleOffer(riderId, offer);
        }
        return acceptBatchedOffer(riderId, offer);
    }

    private AcceptOfferResponse acceptSingleOffer(UUID riderId, OfferRow offer) {
        // Strict lock order across all transactions: orders -> offers -> riders
        int orderUpdated = db.update("""
            UPDATE orders
            SET rider_id = ?
            WHERE id = ? AND status = 'READY' AND rider_id IS NULL
            """, riderId, offer.orderId());
        if (orderUpdated == 0) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Order is no longer available for acceptance");
        }

        int offerUpdated = db.update("""
            UPDATE offers
            SET status = 'ACCEPTED', accept_called_at = now()
            WHERE id = ? AND order_id = ? AND rider_id = ?
              AND batch_id IS NULL AND status = 'PENDING' AND expires_at > now() AND accept_called_at IS NULL
            """, offer.id(), offer.orderId(), riderId);
        if (offerUpdated == 0) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Offer has expired or is no longer pending");
        }

        int capacityUpdated = db.update("""
            UPDATE riders
            SET active_orders = active_orders + 1
            WHERE user_id = ? AND active_orders < capacity
            """, riderId);
        if (capacityUpdated == 0) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Rider has reached maximum order capacity");
        }

        events.publishEvent(new OrderUpdatedEvent(offer.orderId()));
        return new AcceptOfferResponse(offer.id(), offer.orderId(), riderId, "ACCEPTED", null, null);
    }

    private AcceptOfferResponse acceptBatchedOffer(UUID riderId, OfferRow offer) {
        if (offer.acceptCalledAt() != null) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Offer has already been accepted");
        }

        List<OfferRow> batchOffers = db.query("""
            SELECT id, order_id, rider_id, status, expires_at, batch_id, accept_called_at
            FROM offers
            WHERE batch_id = ?
            ORDER BY order_id ASC
            """, (rs, i) -> mapOfferRow(rs), offer.batchId());

        List<String> batchStatuses = db.queryForList(
            "SELECT status FROM dispatch_batches WHERE id = ? AND rider_id = ?",
            String.class, offer.batchId(), riderId);
        if (batchStatuses.isEmpty() || batchOffers.size() != 2) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Batch is invalid or incomplete");
        }
        String batchStatus = batchStatuses.get(0);

        List<UUID> batchOrderIds = batchOffers.stream().map(OfferRow::orderId).toList();

        // Sibling confirmation: batch already atomically accepted when sibling offer was accepted.
        if ("ACCEPTED".equals(offer.status()) && "ACCEPTED".equals(batchStatus)) {
            Integer orderOwned = db.queryForObject("""
                SELECT count(*) FROM orders
                WHERE id = ? AND rider_id = ? AND status IN ('READY','PICKED_UP','DELIVERED')
                """, Integer.class, offer.orderId(), riderId);
            if (orderOwned == null || orderOwned == 0) {
                throw new ResponseStatusException(HttpStatus.CONFLICT, "Order is no longer assigned to this rider");
            }
            int confirmed = db.update("""
                UPDATE offers
                SET accept_called_at = now()
                WHERE id = ? AND rider_id = ? AND batch_id = ?
                  AND status = 'ACCEPTED' AND accept_called_at IS NULL
                """, offer.id(), riderId, offer.batchId());
            if (confirmed == 0) {
                throw new ResponseStatusException(HttpStatus.CONFLICT, "Offer has already been accepted");
            }
            return new AcceptOfferResponse(offer.id(), offer.orderId(), riderId, "ACCEPTED", offer.batchId(), batchOrderIds);
        }

        if (!"PENDING".equals(batchStatus)) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Batch is no longer pending");
        }
        Instant now = Instant.now();
        for (OfferRow item : batchOffers) {
            if (!item.riderId().equals(riderId) || !"PENDING".equals(item.status()) || !item.expiresAt().isAfter(now)) {
                throw new ResponseStatusException(HttpStatus.CONFLICT, "Batch offer has expired or is no longer pending");
            }
        }

        // Strict lock order: orders (order_id ASC) -> offers (id ASC) -> dispatch_batches -> riders
        for (OfferRow item : batchOffers) {
            int orderUpdated = db.update("""
                UPDATE orders
                SET rider_id = ?
                WHERE id = ? AND status = 'READY' AND rider_id IS NULL
                """, riderId, item.orderId());
            if (orderUpdated == 0) {
                throw new ResponseStatusException(HttpStatus.CONFLICT, "One or more orders in batch are no longer available");
            }
        }

        List<OfferRow> sortedById = new ArrayList<>(batchOffers);
        sortedById.sort(Comparator.comparing(OfferRow::id));
        for (OfferRow item : sortedById) {
            int offerUpdated = item.id().equals(offer.id())
                ? db.update("""
                    UPDATE offers
                    SET status = 'ACCEPTED', accept_called_at = now()
                    WHERE id = ? AND order_id = ? AND rider_id = ? AND batch_id = ?
                      AND status = 'PENDING' AND expires_at > now() AND accept_called_at IS NULL
                    """, item.id(), item.orderId(), riderId, offer.batchId())
                : db.update("""
                    UPDATE offers
                    SET status = 'ACCEPTED'
                    WHERE id = ? AND order_id = ? AND rider_id = ? AND batch_id = ?
                      AND status = 'PENDING' AND expires_at > now()
                    """, item.id(), item.orderId(), riderId, offer.batchId());
            if (offerUpdated == 0) {
                throw new ResponseStatusException(HttpStatus.CONFLICT, "One or more batch offers expired or were modified");
            }
        }

        int batchUpdated = db.update("""
            UPDATE dispatch_batches
            SET status = 'ACCEPTED'
            WHERE id = ? AND rider_id = ? AND status = 'PENDING'
            """, offer.batchId(), riderId);
        if (batchUpdated == 0) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Batch is no longer pending");
        }

        int slots = batchOffers.size();
        int capacityUpdated = db.update("""
            UPDATE riders
            SET active_orders = active_orders + ?
            WHERE user_id = ? AND (active_orders + ?) <= capacity
            """, slots, riderId, slots);
        if (capacityUpdated == 0) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Rider does not have enough capacity for this batch");
        }

        for (OfferRow item : batchOffers) {
            events.publishEvent(new OrderUpdatedEvent(item.orderId()));
        }
        return new AcceptOfferResponse(offer.id(), offer.orderId(), riderId, "ACCEPTED", offer.batchId(), batchOrderIds);
    }

    @Scheduled(fixedDelayString = "${app.dispatch.expiry-sweep-ms:1000}")
    public void expirePendingOffers() {
        long genBefore;
        synchronized (offerLock) {
            if (!offerWorkPending) return;
            genBefore = offerGen;
        }

        List<ExpiryRow> rows = db.query("""
            WITH broken_batches AS (
                SELECT b.id AS batch_id
                FROM dispatch_batches b
                WHERE b.status = 'PENDING'
                  AND (
                      EXISTS (
                          SELECT 1 FROM offers f
                          WHERE f.batch_id = b.id AND f.status = 'PENDING' AND f.expires_at <= now()
                      )
                      OR (
                          SELECT count(*) FROM offers f2
                          JOIN orders o2 ON o2.id = f2.order_id
                          WHERE f2.batch_id = b.id
                            AND f2.status = 'PENDING'
                            AND o2.status = 'READY'
                            AND o2.rider_id IS NULL
                      ) < 2
                  )
            ),
            direct_exp AS (
                SELECT f.id
                FROM offers f
                WHERE (f.status = 'PENDING' AND f.expires_at <= now())
                   OR (f.status = 'PENDING' AND f.batch_id IN (SELECT batch_id FROM broken_batches))
            ),
            locked_exp AS (
                SELECT id FROM offers
                WHERE id IN (SELECT id FROM direct_exp)
                ORDER BY id ASC
                FOR UPDATE
            ),
            exp AS (
                UPDATE offers f
                SET status = 'EXPIRED'
                FROM locked_exp l
                WHERE f.id = l.id AND f.status = 'PENDING'
                RETURNING f.order_id, f.batch_id
            ),
            upd_batches AS (
                UPDATE dispatch_batches b
                SET status = 'EXPIRED'
                WHERE (b.id IN (SELECT DISTINCT batch_id FROM exp WHERE batch_id IS NOT NULL)
                       OR b.id IN (SELECT batch_id FROM broken_batches))
                  AND b.status = 'PENDING'
            ),
            rem AS (
                SELECT EXISTS (
                    SELECT 1 FROM offers
                    WHERE status = 'PENDING' AND expires_at > now()
                ) AS any_remaining
            )
            SELECT e.order_id, rem.any_remaining FROM exp e CROSS JOIN rem
            UNION ALL
            SELECT NULL::uuid AS order_id, rem.any_remaining FROM rem WHERE NOT EXISTS (SELECT 1 FROM exp)
            """, (rs, i) -> new ExpiryRow(
            rs.getObject("order_id", UUID.class),
            rs.getBoolean("any_remaining")
        ));

        boolean anyRemaining = !rows.isEmpty() && rows.get(0).anyRemaining();
        Set<UUID> expiredOrderIds = new LinkedHashSet<>();
        for (ExpiryRow row : rows) {
            if (row.orderId() != null) expiredOrderIds.add(row.orderId());
        }

        if (!expiredOrderIds.isEmpty()) {
            markReadyWorkPending();
            List<UUID> ordered = expiredOrderIds.size() > 1
                ? prioritizeReadyOrders(expiredOrderIds).stream().map(PrioritizedOrder::orderId).toList()
                : List.copyOf(expiredOrderIds);
            for (UUID orderId : ordered) {
                try {
                    enqueueReadyOrder(orderId);
                } catch (Exception e) {
                    log.warn("Failed to requeue order {} after offer expiry", orderId, e);
                }
            }
            return;
        }

        if (!anyRemaining) {
            synchronized (offerLock) {
                if (offerGen == genBefore) {
                    offerWorkPending = false;
                }
            }
        }
    }

    @Scheduled(fixedDelayString = "${app.dispatch.recovery-sweep-ms:3000}")
    public void recoveryAndPruneSweep() {
        try {
            locations.pruneOfflineRiders();
        } catch (Exception e) {
            log.warn("Offline rider prune sweep failed", e);
        }

        requeueMissedReadyOrders(2);
    }

    private void requeueMissedReadyOrders(int minAgeSec) {
        long genBefore;
        synchronized (readyLock) {
            if (!readyWorkPending) return;
            genBefore = readyGen;
        }

        List<UUID> missedOrderIds = db.query("""
            SELECT o.id
            FROM orders o
            WHERE o.status = 'READY'
              AND o.rider_id IS NULL
              AND o.ready_at <= now() - (? * interval '1 second')
              AND NOT EXISTS (
                  SELECT 1 FROM offers f
                  WHERE f.order_id = o.id AND f.status IN ('PENDING', 'ACCEPTED')
              )
              AND NOT EXISTS (
                  SELECT 1 FROM offers f2
                  WHERE f2.order_id = o.id
                    AND f2.status = 'EXPIRED'
                    AND f2.expires_at > now() - (? * interval '1 millisecond')
              )
            ORDER BY o.ready_at ASC
            LIMIT 300
            """, (rs, i) -> rs.getObject("id", UUID.class), minAgeSec, retryCooldownMs);

        if (missedOrderIds.size() > 1) {
            missedOrderIds = prioritizeReadyOrders(missedOrderIds).stream().map(PrioritizedOrder::orderId).toList();
        }

        for (UUID orderId : missedOrderIds) {
            try {
                enqueueReadyOrder(orderId);
            } catch (Exception e) {
                log.warn("Recovery sweep failed to requeue order {}", orderId, e);
            }
        }

        if (missedOrderIds.isEmpty()) {
            Boolean anyReadyUnassigned = db.queryForObject(
                "SELECT EXISTS (SELECT 1 FROM orders WHERE status = 'READY' AND rider_id IS NULL)",
                Boolean.class);
            if (Boolean.FALSE.equals(anyReadyUnassigned)) {
                synchronized (readyLock) {
                    if (readyGen == genBefore) {
                        readyWorkPending = false;
                    }
                }
            }
        }
    }

    private static OfferRow mapOfferRow(ResultSet rs) throws java.sql.SQLException {
        return new OfferRow(
            rs.getObject("id", UUID.class),
            rs.getObject("order_id", UUID.class),
            rs.getObject("rider_id", UUID.class),
            rs.getString("status"),
            rs.getObject("expires_at", OffsetDateTime.class).toInstant(),
            rs.getObject("batch_id", UUID.class),
            toInstant(rs.getObject("accept_called_at", OffsetDateTime.class))
        );
    }

    private static Instant toInstant(OffsetDateTime odt) {
        return odt == null ? null : odt.toInstant();
    }

    private static String coordCacheKey(double lat, double lng) {
        return Math.round(lat * 1000.0) + ":" + Math.round(lng * 1000.0);
    }

    private enum BatchOutcome {
        CREATED, PEER_INELIGIBLE, TARGET_ORDER_INELIGIBLE, RIDER_FULL
    }

    private record ExpiryRow(UUID orderId, boolean anyRemaining) {}
    private record ReadyOrderMeta(
        UUID id, Instant readyAt, Double restLat, Double restLng,
        Double destLat, Double destLng, boolean hasActiveOffer
    ) {}
    private record PeerCandidate(ReadyOrderMeta order, long quantizedDestKm) {}
    private record OrderDispatchInfo(
        String status, UUID riderId, Double restLat, Double restLng,
        Double destLat, Double destLng, Instant readyAt,
        boolean hasActiveOffer, boolean hasExpiredOffer
    ) {}
    private record OfferRow(
        UUID id, UUID orderId, UUID riderId, String status, Instant expiresAt,
        UUID batchId, Instant acceptCalledAt
    ) {}
}

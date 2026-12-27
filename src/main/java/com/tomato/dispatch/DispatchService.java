package com.tomato.dispatch;

import com.tomato.orders.OrderReadyEvent;
import com.tomato.orders.OrderUpdatedEvent;
import com.tomato.orders.RiderCapacityFreedEvent;
import com.tomato.riders.RiderDtos.*;
import com.tomato.riders.RiderLocationService;
import com.tomato.riders.RiderLocationService.NearbyRider;
import jakarta.annotation.PreDestroy;
import java.sql.Array;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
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
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;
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
    private final long offerTtlMs;
    private final double radiusKm;
    private final long retryCooldownMs;
    private final long streamMaxLen;
    private final int primaryCandidateLimit;
    private final Set<UUID> verifiedRiders = ConcurrentHashMap.newKeySet();
    private final ConcurrentHashMap<UUID, RiderPollState> riderPollStates = new ConcurrentHashMap<>();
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
            @Value("${app.dispatch.offer-ttl-ms:30000}") long offerTtlMs,
            @Value("${app.dispatch.radius-km:15.0}") double radiusKm,
            @Value("${app.dispatch.retry-cooldown-ms:5000}") long retryCooldownMs,
            @Value("${app.dispatch.stream-maxlen:10000}") long streamMaxLen,
            @Value("${app.dispatch.primary-candidate-limit:25}") int primaryCandidateLimit) {
        this.db = db;
        this.redis = redis;
        this.locations = locations;
        this.events = events;
        this.offerTtlMs = offerTtlMs;
        this.radiusKm = radiusKm;
        this.retryCooldownMs = retryCooldownMs;
        this.streamMaxLen = Math.max(100, streamMaxLen);
        this.primaryCandidateLimit = Math.max(1, primaryCandidateLimit);
    }

    @PreDestroy
    public void shutdown() {
        wakeExecutor.shutdownNow();
    }

    @EventListener(ApplicationReadyEvent.class)
    public void runStartupRecoverySweep() {
        riderPollStates.clear();
        markOfferWorkPending();
        markReadyWorkPending();
        expirePendingOffers();
        recoveryAndPruneSweep();
    }

    public void markRiderOfferPending(UUID riderId) {
        RiderPollState state = riderPollStates.computeIfAbsent(riderId, k -> new RiderPollState());
        synchronized (state) {
            state.gen++;
            state.knownEmpty = false;
        }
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
        if (recoveryKickScheduled.compareAndSet(false, true)) {
            wakeExecutor.schedule(() -> {
                recoveryKickScheduled.set(false);
                try {
                    requeueMissedReadyOrders(0);
                } catch (Exception e) {
                    log.debug("Capacity-freed recovery pass failed", e);
                }
            }, 50, TimeUnit.MILLISECONDS);
        }
    }

    public boolean tryAssignNextOffer(UUID orderId) {
        var orderRows = db.query("""
            SELECT o.status, o.rider_id, u.lat, u.lng,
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
            JOIN users u ON u.id = o.restaurant_id
            WHERE o.id = ?
            """, (rs, i) -> new OrderDispatchInfo(
            rs.getString("status"),
            rs.getObject("rider_id", UUID.class),
            rs.getObject("lat", Double.class),
            rs.getObject("lng", Double.class),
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

        Map<UUID, Long> expiredAtByRider = Collections.emptyMap();
        if (order.hasExpiredOffer()) {
            expiredAtByRider = new HashMap<>();
            final Map<UUID, Long> expMap = expiredAtByRider;
            db.query("""
                SELECT rider_id, MAX(expires_at) AS last_expired
                FROM offers
                WHERE order_id = ? AND status = 'EXPIRED'
                GROUP BY rider_id
                """, (ResultSet rs) -> {
                UUID rId = rs.getObject("rider_id", UUID.class);
                OffsetDateTime odt = rs.getObject("last_expired", OffsetDateTime.class);
                if (rId != null && odt != null) {
                    expMap.put(rId, odt.toInstant().toEpochMilli());
                }
            }, orderId);
        }

        long nowMs = System.currentTimeMillis();
        List<UUID> freshCandidates = new ArrayList<>();
        List<Map.Entry<UUID, Long>> retryCandidates = new ArrayList<>();

        for (NearbyRider r : nearby) {
            Long expMs = expiredAtByRider.get(r.riderId());
            if (expMs == null) {
                freshCandidates.add(r.riderId());
            } else if (nowMs - expMs >= retryCooldownMs) {
                retryCandidates.add(Map.entry(r.riderId(), expMs));
            }
        }
        retryCandidates.sort(Map.Entry.comparingByValue());

        List<UUID> orderedCandidates = new ArrayList<>(freshCandidates);
        for (var entry : retryCandidates) {
            orderedCandidates.add(entry.getKey());
        }
        if (orderedCandidates.isEmpty()) {
            markReadyWorkPending();
            return false;
        }

        UUID[] candidateArray = orderedCandidates.toArray(UUID[]::new);
        int split = Math.min(primaryCandidateLimit, candidateArray.length);
        UUID[] primary = (split == candidateArray.length)
            ? candidateArray
            : Arrays.copyOfRange(candidateArray, 0, split);
        int outcome = tryAssignFromCandidates(orderId, primary);
        if (outcome == 1) {
            markOfferWorkPending();
            return true;
        }
        if (outcome < 0) {
            return false;
        }

        if (split < candidateArray.length) {
            UUID[] fallback = Arrays.copyOfRange(candidateArray, split, candidateArray.length);
            int fallbackOutcome = tryAssignFromCandidates(orderId, fallback);
            if (fallbackOutcome == 1) {
                markOfferWorkPending();
                return true;
            }
            if (fallbackOutcome < 0) {
                return false;
            }
        }
        markReadyWorkPending();
        return false;
    }

    private int tryAssignFromCandidates(UUID orderId, UUID[] candidateSubset) {
        List<UUID> freeOrdered = findFreeCandidatesInOrder(candidateSubset);
        if (freeOrdered.isEmpty()) {
            return 0;
        }

        List<UUID> deferredLocked = new ArrayList<>();
        for (UUID candidateId : freeOrdered) {
            ReentrantLock lock = riderLock(candidateId);
            if (!lock.tryLock()) {
                deferredLocked.add(candidateId);
                continue;
            }
            try {
                int outcome = tryInsertOfferUnderLock(orderId, candidateId);
                if (outcome != 0) return outcome;
            } finally {
                lock.unlock();
            }
        }

        for (UUID candidateId : deferredLocked) {
            ReentrantLock lock = riderLock(candidateId);
            lock.lock();
            try {
                int outcome = tryInsertOfferUnderLock(orderId, candidateId);
                if (outcome != 0) return outcome;
            } finally {
                lock.unlock();
            }
        }
        return 0;
    }

    private List<UUID> findFreeCandidatesInOrder(UUID[] candidateArray) {
        return db.query(con -> {
            PreparedStatement ps = con.prepareStatement("""
                SELECT r.user_id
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
        }, (rs, i) -> rs.getObject("user_id", UUID.class));
    }

    // Returns 1 = inserted, 0 = candidate full (try next), -1 = order no longer needs offer.
    private int tryInsertOfferUnderLock(UUID orderId, UUID candidateId) {
        // Bump generation before INSERT so overlapping empty polls never hide a concurrent new offer.
        markRiderOfferPending(candidateId);
        UUID offerId = UUID.randomUUID();
        int inserted = db.update("""
            INSERT INTO offers (id, order_id, rider_id, status, expires_at)
            SELECT ?, o.id, r.user_id, 'PENDING', now() + (? * interval '1 millisecond')
            FROM orders o
            JOIN riders r ON r.user_id = ?
            WHERE o.id = ?
              AND o.status = 'READY'
              AND o.rider_id IS NULL
              AND (r.active_orders + (
                  SELECT count(*) FROM offers f
                  WHERE f.rider_id = r.user_id AND f.status = 'PENDING' AND f.expires_at > now()
              )) < r.capacity
            ON CONFLICT DO NOTHING
            """, offerId, offerTtlMs, candidateId, orderId);
        if (inserted == 1) return 1;

        Integer stillNeedsOffer = db.queryForObject("""
            SELECT count(*) FROM orders o
            WHERE o.id = ? AND o.status = 'READY' AND o.rider_id IS NULL
              AND NOT EXISTS (SELECT 1 FROM offers f WHERE f.order_id = o.id AND f.status IN ('PENDING','ACCEPTED'))
            """, Integer.class, orderId);
        return (stillNeedsOffer == null || stillNeedsOffer == 0) ? -1 : 0;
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
        RiderPollState state = riderPollStates.computeIfAbsent(riderId, k -> new RiderPollState());
        long genBefore;
        synchronized (state) {
            if (state.knownEmpty) {
                return new RiderOffersResponse(List.of());
            }
            genBefore = state.gen;
        }

        List<OfferSummary> offers = db.query("""
            SELECT f.id AS offer_id, f.order_id
            FROM offers f
            JOIN orders o ON o.id = f.order_id
            WHERE f.rider_id = ?
              AND f.status = 'PENDING'
              AND f.expires_at > now()
              AND o.status = 'READY'
              AND o.rider_id IS NULL
            ORDER BY f.created_at ASC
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
                riderPollStates.remove(riderId, state);
                throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Rider not found");
            }
            verifiedRiders.add(riderId);
        }
        synchronized (state) {
            if (state.gen == genBefore) {
                state.knownEmpty = true;
            }
        }
        return new RiderOffersResponse(offers);
    }

    @Transactional
    public AcceptOfferResponse acceptOffer(UUID riderId, UUID offerId) {
        var offerRows = db.query("""
            SELECT id, order_id, rider_id, status, expires_at
            FROM offers
            WHERE id = ?
            """, (rs, i) -> new OfferRow(
            rs.getObject("id", UUID.class),
            rs.getObject("order_id", UUID.class),
            rs.getObject("rider_id", UUID.class),
            rs.getString("status"),
            rs.getObject("expires_at", OffsetDateTime.class).toInstant()
        ), offerId);

        if (offerRows.isEmpty()) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Offer not found");
        }
        OfferRow offer = offerRows.get(0);
        if (!offer.riderId().equals(riderId)) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "Offer does not belong to this rider");
        }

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
            SET status = 'ACCEPTED'
            WHERE id = ? AND order_id = ? AND rider_id = ? AND status = 'PENDING' AND expires_at > now()
            """, offerId, offer.orderId(), riderId);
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
        return new AcceptOfferResponse(offerId, offer.orderId(), riderId, "ACCEPTED");
    }

    @Scheduled(fixedDelayString = "${app.dispatch.expiry-sweep-ms:1000}")
    public void expirePendingOffers() {
        long genBefore;
        synchronized (offerLock) {
            if (!offerWorkPending) return;
            genBefore = offerGen;
        }

        List<ExpiryRow> rows = db.query("""
            WITH exp AS (
                UPDATE offers
                SET status = 'EXPIRED'
                WHERE status = 'PENDING' AND expires_at <= now()
                RETURNING order_id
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
            for (UUID orderId : expiredOrderIds) {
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

    private static final class RiderPollState {
        boolean knownEmpty;
        long gen;
    }

    private record ExpiryRow(UUID orderId, boolean anyRemaining) {}
    private record OrderDispatchInfo(
        String status, UUID riderId, Double restLat, Double restLng,
        boolean hasActiveOffer, boolean hasExpiredOffer
    ) {}
    private record OfferRow(UUID id, UUID orderId, UUID riderId, String status, java.time.Instant expiresAt) {}
}

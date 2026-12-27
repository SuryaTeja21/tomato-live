package com.tomato.dispatch;

import com.tomato.orders.OrderReadyEvent;
import com.tomato.orders.OrderUpdatedEvent;
import com.tomato.riders.RiderDtos.*;
import com.tomato.riders.RiderLocationService;
import com.tomato.riders.RiderLocationService.NearbyRider;
import java.sql.ResultSet;
import java.time.OffsetDateTime;
import java.util.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.event.EventListener;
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
            @Value("${app.dispatch.retry-cooldown-ms:5000}") long retryCooldownMs) {
        this.db = db;
        this.redis = redis;
        this.locations = locations;
        this.events = events;
        this.offerTtlMs = offerTtlMs;
        this.radiusKm = radiusKm;
        this.retryCooldownMs = retryCooldownMs;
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
                .ofMap(Map.of("order_id", orderId.toString()))
        );
    }

    public boolean tryAssignNextOffer(UUID orderId) {
        var orderRows = db.query("""
            SELECT o.status, o.rider_id, u.lat, u.lng
            FROM orders o
            JOIN users u ON u.id = o.restaurant_id
            WHERE o.id = ?
            """, (rs, i) -> new OrderDispatchInfo(
            rs.getString("status"),
            rs.getObject("rider_id", UUID.class),
            rs.getObject("lat", Double.class),
            rs.getObject("lng", Double.class)
        ), orderId);

        if (orderRows.isEmpty()) return false;
        OrderDispatchInfo order = orderRows.get(0);
        if (!"READY".equals(order.status()) || order.riderId() != null) return false;
        if (order.restLat() == null || order.restLng() == null) return false;

        Integer activeOffers = db.queryForObject("""
            SELECT count(*) FROM offers
            WHERE order_id = ? AND (status = 'ACCEPTED' OR (status = 'PENDING' AND expires_at > now()))
            """, Integer.class, orderId);
        if (activeOffers != null && activeOffers > 0) return false;

        List<NearbyRider> nearby = locations.findNearestOnlineRiders(order.restLat(), order.restLng(), radiusKm, 100);
        if (nearby.isEmpty()) {
            markReadyWorkPending();
            return false;
        }

        Set<UUID> freeRiders = findRidersWithSpareCapacity(nearby.stream().map(NearbyRider::riderId).toList());
        if (freeRiders.isEmpty()) {
            markReadyWorkPending();
            return false;
        }

        Map<UUID, Long> expiredAtByRider = new HashMap<>();
        db.query("""
            SELECT rider_id, MAX(expires_at) AS last_expired
            FROM offers
            WHERE order_id = ? AND status = 'EXPIRED'
            GROUP BY rider_id
            """, (ResultSet rs) -> {
            UUID rId = rs.getObject("rider_id", UUID.class);
            OffsetDateTime odt = rs.getObject("last_expired", OffsetDateTime.class);
            if (rId != null && odt != null) {
                expiredAtByRider.put(rId, odt.toInstant().toEpochMilli());
            }
        }, orderId);

        long nowMs = System.currentTimeMillis();
        List<UUID> freshCandidates = new ArrayList<>();
        List<Map.Entry<UUID, Long>> retryCandidates = new ArrayList<>();

        for (NearbyRider r : nearby) {
            if (!freeRiders.contains(r.riderId())) continue;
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

        for (UUID candidateId : orderedCandidates) {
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
            if (inserted == 1) {
                markOfferWorkPending();
                return true;
            }
            Integer stillNeedsOffer = db.queryForObject("""
                SELECT count(*) FROM orders o
                WHERE o.id = ? AND o.status = 'READY' AND o.rider_id IS NULL
                  AND NOT EXISTS (SELECT 1 FROM offers f WHERE f.order_id = o.id AND f.status IN ('PENDING','ACCEPTED'))
                """, Integer.class, orderId);
            if (stillNeedsOffer == null || stillNeedsOffer == 0) {
                return false;
            }
        }
        markReadyWorkPending();
        return false;
    }

    public RiderOffersResponse getOffersForRider(UUID riderId) {
        Integer riderExists = db.queryForObject("SELECT count(*) FROM riders WHERE user_id = ?", Integer.class, riderId);
        if (riderExists == null || riderExists == 0) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Rider not found");
        }
        List<OfferSummary> offers = db.query("""
            SELECT f.id AS offer_id, f.order_id, f.expires_at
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
            rs.getObject("order_id", UUID.class),
            rs.getObject("expires_at", OffsetDateTime.class).toInstant()
        ), riderId);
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
              AND o.ready_at <= now() - interval '2 seconds'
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
            LIMIT 100
            """, (rs, i) -> rs.getObject("id", UUID.class), retryCooldownMs);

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

    private Set<UUID> findRidersWithSpareCapacity(List<UUID> riderIds) {
        if (riderIds.isEmpty()) return Set.of();
        String placeholders = String.join(",", Collections.nCopies(riderIds.size(), "?"));
        String sql = """
            SELECT r.user_id
            FROM riders r
            LEFT JOIN offers f
              ON f.rider_id = r.user_id AND f.status = 'PENDING' AND f.expires_at > now()
            WHERE r.user_id IN (""" + placeholders + """
            )
            GROUP BY r.user_id, r.capacity, r.active_orders
            HAVING (r.active_orders + COUNT(f.id)) < r.capacity
            """;
        List<UUID> free = db.query(sql, (rs, i) -> rs.getObject("user_id", UUID.class), riderIds.toArray());
        return new HashSet<>(free);
    }

    private record ExpiryRow(UUID orderId, boolean anyRemaining) {}
    private record OrderDispatchInfo(String status, UUID riderId, Double restLat, Double restLng) {}
    private record OfferRow(UUID id, UUID orderId, UUID riderId, String status, java.time.Instant expiresAt) {}
}

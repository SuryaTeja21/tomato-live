package com.tomato.tracking;

import com.tomato.common.AuthUser;
import com.tomato.orders.DeliveryPinService;
import com.tomato.orders.OrderUpdatedEvent;
import com.tomato.riders.RiderLocationService;
import com.tomato.riders.RiderLocationService.RiderPoint;
import com.tomato.riders.RiderMovedEvent;
import com.tomato.tracking.EtaCalculator.EtaEstimate;
import com.tomato.tracking.TrackingDtos.*;
import java.io.IOException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArraySet;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.event.EventListener;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

@Service
public class TrackingService {
    private final JdbcTemplate db;
    private final RiderLocationService locations;
    private final DeliveryPinService pinService;
    private final long emitterTimeoutMs;

    private final ConcurrentHashMap<UUID, CopyOnWriteArraySet<TrackSession>> byOrder = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<UUID, CopyOnWriteArraySet<TrackSession>> byRider = new ConcurrentHashMap<>();

    private record TrackOrderRow(
        UUID orderId,
        UUID customerId,
        UUID riderId,
        String status,
        boolean paid,
        Double restLat,
        Double restLng,
        Double destLat,
        Double destLng,
        Instant pinExpiresAt,
        int pinAttempts
    ) {}

    private static final class TrackSession {
        final UUID orderId;
        final SseEmitter emitter;
        volatile TrackOrderRow snapshot;

        TrackSession(UUID orderId, SseEmitter emitter, TrackOrderRow snapshot) {
            this.orderId = orderId;
            this.emitter = emitter;
            this.snapshot = snapshot;
        }
    }

    public TrackingService(
            JdbcTemplate db,
            RiderLocationService locations,
            DeliveryPinService pinService,
            @Value("${app.tracking.emitter-timeout-ms:600000}") long emitterTimeoutMs) {
        this.db = db;
        this.locations = locations;
        this.pinService = pinService;
        this.emitterTimeoutMs = emitterTimeoutMs;
    }

    public SseEmitter subscribe(UUID orderId, AuthUser caller) {
        TrackOrderRow row = fetchOrderSnapshot(orderId)
            .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Order not found"));

        if (!"CUSTOMER".equals(caller.role()) || !caller.id().equals(row.customerId())) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "Only the order's customer can track this order");
        }

        RiderPoint riderLoc = row.riderId() != null ? locations.getOnlineLocation(row.riderId()).orElse(null) : null;
        TrackingEvent initialEvent = buildEvent(row, riderLoc);

        SseEmitter emitter = new SseEmitter(emitterTimeoutMs);
        TrackSession session = new TrackSession(orderId, emitter, row);

        if (!isTerminal(row.status())) {
            register(session);
        }

        try {
            synchronized (session) {
                emitter.send(SseEmitter.event().data(initialEvent, MediaType.APPLICATION_JSON));
                if (isTerminal(row.status())) {
                    emitter.complete();
                }
            }
        } catch (IOException e) {
            cleanup(session);
            emitter.completeWithError(e);
        }
        return emitter;
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void onOrderUpdated(OrderUpdatedEvent event) {
        Set<TrackSession> sessions = byOrder.get(event.orderId());
        if (sessions == null || sessions.isEmpty()) return;

        Optional<TrackOrderRow> latestOpt = fetchOrderSnapshot(event.orderId());
        if (latestOpt.isEmpty()) return;
        TrackOrderRow latest = latestOpt.get();

        RiderPoint riderLoc = latest.riderId() != null ? locations.getOnlineLocation(latest.riderId()).orElse(null) : null;
        TrackingEvent payload = buildEvent(latest, riderLoc);

        for (TrackSession session : sessions) {
            UUID prevRiderId = session.snapshot.riderId();
            session.snapshot = latest;
            if (!Objects.equals(prevRiderId, latest.riderId())) {
                if (prevRiderId != null) {
                    removeFromRiderMap(prevRiderId, session);
                }
                if (latest.riderId() != null && !isTerminal(latest.status())) {
                    byRider.computeIfAbsent(latest.riderId(), k -> new CopyOnWriteArraySet<>()).add(session);
                }
            }
            sendEvent(session, payload, isTerminal(latest.status()));
        }
    }

    @EventListener
    public void onRiderMoved(RiderMovedEvent event) {
        Set<TrackSession> sessions = byRider.get(event.riderId());
        if (sessions == null || sessions.isEmpty()) return;

        RiderPoint point = new RiderPoint(event.lat(), event.lng());
        for (TrackSession session : sessions) {
            TrackOrderRow row = session.snapshot;
            if (isTerminal(row.status()) || !event.riderId().equals(row.riderId())) continue;
            sendEvent(session, buildEvent(row, point), false);
        }
    }

    @Scheduled(fixedRateString = "${app.tracking.heartbeat-ms:15000}")
    public void sendHeartbeats() {
        for (CopyOnWriteArraySet<TrackSession> sessions : byOrder.values()) {
            for (TrackSession session : sessions) {
                try {
                    synchronized (session) {
                        session.emitter.send(SseEmitter.event().comment("heartbeat"));
                    }
                } catch (Exception e) {
                    cleanup(session);
                    safeComplete(session.emitter);
                }
            }
        }
    }

    private void register(TrackSession session) {
        byOrder.computeIfAbsent(session.orderId, k -> new CopyOnWriteArraySet<>()).add(session);
        UUID riderId = session.snapshot.riderId();
        if (riderId != null) {
            byRider.computeIfAbsent(riderId, k -> new CopyOnWriteArraySet<>()).add(session);
        }
        session.emitter.onCompletion(() -> cleanup(session));
        session.emitter.onTimeout(() -> {
            cleanup(session);
            safeComplete(session.emitter);
        });
        session.emitter.onError(ex -> cleanup(session));
    }

    private void sendEvent(TrackSession session, TrackingEvent payload, boolean completeAfter) {
        try {
            synchronized (session) {
                session.emitter.send(SseEmitter.event().data(payload, MediaType.APPLICATION_JSON));
                if (completeAfter) {
                    cleanup(session);
                    safeComplete(session.emitter);
                }
            }
        } catch (Exception e) {
            cleanup(session);
            safeComplete(session.emitter);
        }
    }

    private void cleanup(TrackSession session) {
        Set<TrackSession> orderSet = byOrder.get(session.orderId);
        if (orderSet != null) {
            orderSet.remove(session);
            if (orderSet.isEmpty()) {
                byOrder.remove(session.orderId, orderSet);
            }
        }
        UUID riderId = session.snapshot.riderId();
        if (riderId != null) {
            removeFromRiderMap(riderId, session);
        }
    }

    private void removeFromRiderMap(UUID riderId, TrackSession session) {
        Set<TrackSession> riderSet = byRider.get(riderId);
        if (riderSet != null) {
            riderSet.remove(session);
            if (riderSet.isEmpty()) {
                byRider.remove(riderId, riderSet);
            }
        }
    }

    private Optional<TrackOrderRow> fetchOrderSnapshot(UUID orderId) {
        var rows = db.query("""
            SELECT o.id, o.customer_id, o.rider_id, o.status, (o.paid_at IS NOT NULL) AS paid,
                   o.delivery_pin_expires_at, o.delivery_pin_attempts,
                   r.lat AS rest_lat, r.lng AS rest_lng,
                   COALESCE(o.delivery_lat, c.lat) AS dest_lat,
                   COALESCE(o.delivery_lng, c.lng) AS dest_lng
            FROM orders o
            JOIN users r ON r.id = o.restaurant_id
            JOIN users c ON c.id = o.customer_id
            WHERE o.id = ?
            """, (rs, i) -> {
            OffsetDateTime pinExp = rs.getObject("delivery_pin_expires_at", OffsetDateTime.class);
            return new TrackOrderRow(
                rs.getObject("id", UUID.class),
                rs.getObject("customer_id", UUID.class),
                rs.getObject("rider_id", UUID.class),
                rs.getString("status"),
                rs.getBoolean("paid"),
                rs.getObject("rest_lat", Double.class),
                rs.getObject("rest_lng", Double.class),
                rs.getObject("dest_lat", Double.class),
                rs.getObject("dest_lng", Double.class),
                pinExp == null ? null : pinExp.toInstant(),
                rs.getInt("delivery_pin_attempts")
            );
        }, orderId);
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }

    private TrackingEvent buildEvent(TrackOrderRow row, RiderPoint riderLoc) {
        EtaEstimate eta = EtaCalculator.compute(
            row.status(), row.restLat(), row.restLng(), row.destLat(), row.destLng(), riderLoc);
        String activePin = null;
        Instant pinExpiresAt = null;
        if ("PICKED_UP".equals(row.status())) {
            Optional<String> pin = pinService.getActivePin(row.orderId(), row.pinExpiresAt(), row.pinAttempts());
            if (pin.isPresent()) {
                activePin = pin.get();
                pinExpiresAt = row.pinExpiresAt();
            }
        }
        return new TrackingEvent(
            row.orderId(),
            row.status(),
            row.paid(),
            row.riderId(),
            riderLoc == null ? null : new LatLng(riderLoc.lat(), riderLoc.lng()),
            eta.distanceKm(),
            eta.etaSeconds(),
            eta.etaMinutes(),
            Instant.now(),
            activePin,
            pinExpiresAt
        );
    }

    private static boolean isTerminal(String status) {
        return "DELIVERED".equals(status) || "CANCELLED".equals(status);
    }

    private static void safeComplete(SseEmitter emitter) {
        try {
            emitter.complete();
        } catch (Exception ignored) {}
    }
}

package com.tomato;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.tomato.auth.UserService;
import com.tomato.dispatch.DispatchService;
import com.tomato.riders.RiderLocationService;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
        "app.jwt-secret=integration-test-jwt-secret-minimum-32-chars",
        "app.webhook-secret=whsec_idle_test_secret",
        "app.eval-enabled=true",
        "app.dispatch.offer-ttl-ms=1000",
        "app.dispatch.offline-after-ms=300",
        "app.dispatch.expiry-sweep-ms=60000",
        "app.dispatch.recovery-sweep-ms=60000",
        "app.dispatch.retry-cooldown-ms=100"
    }
)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class DispatchIdleAndScaleToZeroTest {

    @LocalServerPort
    int port;

    @MockitoSpyBean
    JdbcTemplate db;

    @Autowired
    DispatchService dispatchService;

    @Autowired
    RiderLocationService locations;

    @Autowired
    StringRedisTemplate redis;

    @Autowired
    UserService userService;

    private final HttpClient http = HttpClient.newHttpClient();
    private final List<UUID> createdRiders = new ArrayList<>();
    private final List<UUID> createdOrders = new ArrayList<>();

    @AfterEach
    void cleanup() {
        reset(db);
        if (!createdRiders.isEmpty()) {
            String[] members = createdRiders.stream().map(UUID::toString).toArray(String[]::new);
            redis.opsForGeo().remove(RiderLocationService.GEO_KEY, members);
            redis.opsForZSet().remove(RiderLocationService.LAST_SEEN_KEY, (Object[]) members);
            createdRiders.clear();
        }
        for (UUID oid : createdOrders) {
            db.update("UPDATE offers SET status = 'CANCELLED' WHERE order_id = ? AND status IN ('PENDING','ACCEPTED')", oid);
            db.update("UPDATE orders SET status = 'CANCELLED' WHERE id = ? AND status IN ('PLACED','ACCEPTED','READY','PICKED_UP')", oid);
        }
        createdOrders.clear();
    }

    @Test
    void idleSweepsHealthAndLocationOfflinePruneDoNotTouchPostgres() throws Exception {
        // Ensure clean DB baseline for active work, then run one startup sweep to clear flags
        db.update("UPDATE offers SET status = 'CANCELLED' WHERE status = 'PENDING'");
        db.update("UPDATE orders SET status = 'CANCELLED' WHERE status = 'READY' AND rider_id IS NULL");

        UUID riderId = userService.create("RIDER", null, null, 15.0, 75.0, 2);
        createdRiders.add(riderId);
        // Prime rider location & in-memory verified cache, then let it go offline (>300ms)
        locations.recordPing(riderId, 15.0, 75.0);
        Thread.sleep(360);

        dispatchService.runStartupRecoverySweep();
        assertThat(dispatchService.isOfferWorkPending()).isFalse();
        assertThat(dispatchService.isReadyWorkPending()).isFalse();

        // Reset Mockito invocation count; from here on, idle operations MUST NOT hit JdbcTemplate/Postgres
        clearInvocations(db);

        dispatchService.expirePendingOffers();
        dispatchService.recoveryAndPruneSweep();
        int pruned = locations.pruneOfflineRiders();
        assertThat(pruned).isGreaterThanOrEqualTo(0);

        var healthRes = http.send(
            HttpRequest.newBuilder().uri(URI.create("http://localhost:" + port + "/health")).GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertThat(healthRes.statusCode()).isEqualTo(200);
        assertThat(healthRes.body()).contains("ok");

        verifyNoInteractions(db);
    }

    @Test
    void startupRecoveryProcessesPreExistingReadyOrdersAndExpiredOffers() throws Exception {
        double lat = 15.5000, lng = 75.5000;
        UUID custId = userService.create("CUSTOMER", null, null, lat, lng, 0);
        UUID restId = userService.create("RESTAURANT", null, null, lat, lng, 0);
        UUID rider1Id = userService.create("RIDER", null, null, lat, lng, 2);
        UUID rider2Id = userService.create("RIDER", null, null, lat + 0.01, lng + 0.01, 2);
        createdRiders.addAll(List.of(rider1Id, rider2Id));

        locations.recordPing(rider1Id, lat, lng);
        locations.recordPing(rider2Id, lat + 0.01, lng + 0.01);

        // Pre-existing missed READY order (no offers yet) + pre-existing expired PENDING offer on another order
        UUID missedOrderId = UUID.randomUUID();
        UUID expiredOrderId = UUID.randomUUID();
        UUID expiredOfferId = UUID.randomUUID();
        createdOrders.addAll(List.of(missedOrderId, expiredOrderId));

        db.update("""
            INSERT INTO orders (id, customer_id, restaurant_id, status, total, paid_at, idempotency_key, request_hash, ready_at)
            VALUES (?, ?, ?, 'READY', 100.00, now(), ?, 'h1', now() - interval '10 seconds')
            """, missedOrderId, custId, restId, "startup-missed-" + missedOrderId);

        db.update("""
            INSERT INTO orders (id, customer_id, restaurant_id, status, total, paid_at, idempotency_key, request_hash, ready_at)
            VALUES (?, ?, ?, 'READY', 120.00, now(), ?, 'h2', now() - interval '15 seconds')
            """, expiredOrderId, custId, restId, "startup-exp-" + expiredOrderId);

        db.update("""
            INSERT INTO offers (id, order_id, rider_id, status, expires_at)
            VALUES (?, ?, ?, 'PENDING', now() - interval '5 seconds')
            """, expiredOfferId, expiredOrderId, rider1Id);

        // One startup sweep recovers both without needing any new HTTP request
        dispatchService.runStartupRecoverySweep();

        assertThat(db.queryForObject("SELECT status FROM offers WHERE id = ?", String.class, expiredOfferId))
            .isEqualTo("EXPIRED");

        long deadline = System.currentTimeMillis() + 5000;
        Integer offerCount = 0;
        while (System.currentTimeMillis() < deadline) {
            offerCount = db.queryForObject("""
                SELECT count(*) FROM offers
                WHERE order_id IN (?, ?) AND status = 'PENDING' AND expires_at > now()
                """, Integer.class, missedOrderId, expiredOrderId);
            if (offerCount != null && offerCount == 2) break;
            Thread.sleep(50);
        }
        assertThat(offerCount).isEqualTo(2);
    }

    @Test
    void concurrentWorkArrivalPreventsSweepFromClearingPendingFlags() {
        db.update("UPDATE offers SET status = 'CANCELLED' WHERE status = 'PENDING'");
        db.update("UPDATE orders SET status = 'CANCELLED' WHERE status = 'READY' AND rider_id IS NULL");

        // 1. Race during recoveryAndPruneSweep: new READY work arrives while Postgres EXISTS check executes
        dispatchService.markReadyWorkPending();
        AtomicBoolean readyRaceTriggered = new AtomicBoolean(false);
        doAnswer(inv -> {
            Object result = inv.callRealMethod();
            if (readyRaceTriggered.compareAndSet(false, true)) {
                dispatchService.markReadyWorkPending();
            }
            return result;
        }).when(db).queryForObject(contains("SELECT EXISTS (SELECT 1 FROM orders WHERE status = 'READY'"), eq(Boolean.class));

        dispatchService.recoveryAndPruneSweep();
        assertThat(dispatchService.isReadyWorkPending()).isTrue();

        // Next sweep without concurrent arrival clears flag cleanly
        dispatchService.recoveryAndPruneSweep();
        assertThat(dispatchService.isReadyWorkPending()).isFalse();

        // 2. Race during expirePendingOffers: new PENDING offer arrives while Postgres sweep executes
        dispatchService.markOfferWorkPending();
        AtomicBoolean offerRaceTriggered = new AtomicBoolean(false);
        doAnswer(inv -> {
            Object result = inv.callRealMethod();
            if (offerRaceTriggered.compareAndSet(false, true)) {
                dispatchService.markOfferWorkPending();
            }
            return result;
        }).when(db).query(contains("UPDATE offers"), any(RowMapper.class));

        dispatchService.expirePendingOffers();
        assertThat(dispatchService.isOfferWorkPending()).isTrue();

        // Next sweep without concurrent arrival clears flag cleanly
        dispatchService.expirePendingOffers();
        assertThat(dispatchService.isOfferWorkPending()).isFalse();
    }

    @Test
    void emptyOfferPollsSkipDbAfterVerificationWhileRestartAndConcurrentOffersQueryDb() {
        UUID riderId = userService.create("RIDER", null, null, 15.1, 75.1, 2);
        createdRiders.add(riderId);

        // Startup/restart state is unknown, so first poll must query DB
        dispatchService.runStartupRecoverySweep();
        clearInvocations(db);
        assertThat(dispatchService.getOffersForRider(riderId).offers()).isEmpty();
        verify(db, atLeastOnce()).query(contains("FROM offers f"), any(RowMapper.class), eq(riderId));

        // Subsequent empty polls skip DB completely
        clearInvocations(db);
        assertThat(dispatchService.getOffersForRider(riderId).offers()).isEmpty();
        assertThat(dispatchService.getOffersForRider(riderId).offers()).isEmpty();
        verifyNoInteractions(db);

        // Unknown state after another restart clears cache and queries DB again
        dispatchService.runStartupRecoverySweep();
        clearInvocations(db);
        assertThat(dispatchService.getOffersForRider(riderId).offers()).isEmpty();
        verify(db, atLeastOnce()).query(contains("FROM offers f"), any(RowMapper.class), eq(riderId));

        // Race: a concurrent offer arrives while an empty SELECT runs -> must NOT cache knownEmpty=true
        dispatchService.runStartupRecoverySweep();
        AtomicBoolean offerRaceFired = new AtomicBoolean(false);
        doAnswer(inv -> {
            Object res = inv.callRealMethod();
            if (offerRaceFired.compareAndSet(false, true)) {
                dispatchService.markRiderOfferPending(riderId);
            }
            return res;
        }).when(db).query(contains("FROM offers f"), any(RowMapper.class), eq(riderId));

        assertThat(dispatchService.getOffersForRider(riderId).offers()).isEmpty();
        reset(db);
        clearInvocations(db);
        // Next poll MUST still query DB instead of hiding the concurrent new offer
        assertThat(dispatchService.getOffersForRider(riderId).offers()).isEmpty();
        verify(db, atLeastOnce()).query(contains("FROM offers f"), any(RowMapper.class), eq(riderId));
    }
}

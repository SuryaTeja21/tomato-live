package com.tomato;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tomato.auth.UserService;
import com.tomato.riders.RiderLocationService;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.test.annotation.DirtiesContext;

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
        "app.jwt-secret=integration-test-jwt-secret-minimum-32-chars",
        "app.webhook-secret=whsec_dispatch_test_secret",
        "app.eval-enabled=true",
        "app.dispatch.offer-ttl-ms=1000",
        "app.dispatch.offline-after-ms=1200",
        "app.dispatch.expiry-sweep-ms=250",
        "app.dispatch.recovery-sweep-ms=500",
        "app.dispatch.retry-cooldown-ms=1500",
        "app.dispatch.radius-km=10.0"
    }
)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class DispatchIntegrationTest {

    private static final String WEBHOOK_SECRET = "whsec_dispatch_test_secret";

    @LocalServerPort
    int port;

    @Autowired
    ObjectMapper mapper;

    @Autowired
    JdbcTemplate db;

    @Autowired
    StringRedisTemplate redis;

    @Autowired
    UserService userService;

    @Autowired
    PasswordEncoder passwordEncoder;

    private final HttpClient http = HttpClient.newHttpClient();
    private final List<UUID> createdTestRiders = new ArrayList<>();
    private final List<UUID> createdTestOrders = new ArrayList<>();

    @AfterEach
    void cleanupRedisAndOpenOrders() {
        if (!createdTestRiders.isEmpty()) {
            String[] members = createdTestRiders.stream().map(UUID::toString).toArray(String[]::new);
            redis.opsForGeo().remove(RiderLocationService.GEO_KEY, members);
            redis.opsForZSet().remove(RiderLocationService.LAST_SEEN_KEY, (Object[]) members);
            for (UUID riderId : createdTestRiders) {
                db.update("UPDATE riders SET active_orders = 0 WHERE user_id = ?", riderId);
            }
            createdTestRiders.clear();
        }
        if (!createdTestOrders.isEmpty()) {
            for (UUID orderId : createdTestOrders) {
                db.update("UPDATE offers SET status = 'CANCELLED' WHERE order_id = ? AND status IN ('PENDING','ACCEPTED')", orderId);
                db.update("UPDATE orders SET status = 'CANCELLED' WHERE id = ? AND status IN ('PLACED','ACCEPTED','READY','PICKED_UP')", orderId);
            }
            createdTestOrders.clear();
        }
    }

    record Actor(UUID id, String token) {}

    private Actor createActor(String role, double lat, double lng, int capacity) {
        UUID id = userService.create(role, null, null, lat, lng, capacity);
        if ("RIDER".equals(role)) {
            createdTestRiders.add(id);
        }
        return new Actor(id, userService.token(id, role));
    }

    private Actor createAdmin() {
        UUID id = userService.create("ADMIN", "admin-" + UUID.randomUUID() + "@dispatch.local",
            passwordEncoder.encode("adminpass123"), null, null, 0);
        return new Actor(id, userService.token(id, "ADMIN"));
    }

    private UUID createPaidAcceptedAndReadyOrder(Actor customer, Actor restaurant, double total) throws Exception {
        UUID orderId = createPaidAcceptedOrder(customer, restaurant, total);
        var readyRes = post("/api/orders/" + orderId + "/status", restaurant.token(), "{\"status\":\"READY\"}", Map.of());
        assertThat(readyRes.statusCode()).isEqualTo(200);
        return orderId;
    }

    private UUID createPaidAcceptedOrder(Actor customer, Actor restaurant, double total) throws Exception {
        String orderBody = """
            {"restaurant_id":"%s","total":%.2f}
            """.formatted(restaurant.id(), total);
        var createRes = post("/api/orders", customer.token(), orderBody,
            Map.of("Idempotency-Key", "disp-" + UUID.randomUUID()));
        assertThat(createRes.statusCode()).isEqualTo(201);
        UUID orderId = UUID.fromString(mapper.readTree(createRes.body()).get("id").asText());
        createdTestOrders.add(orderId);

        String whBody = """
            {"id":"evt_%s","type":"payment.succeeded","data":{"order_id":"%s","amount":%.2f}}
            """.formatted(UUID.randomUUID(), orderId, total);
        var whRes = post("/api/payments/webhook", null, whBody,
            Map.of("X-Signature", signWebhook(Instant.now().getEpochSecond(), whBody)));
        assertThat(whRes.statusCode()).isEqualTo(200);

        var accRes = post("/api/orders/" + orderId + "/status", restaurant.token(), "{\"status\":\"ACCEPTED\"}", Map.of());
        assertThat(accRes.statusCode()).isEqualTo(200);
        return orderId;
    }

    private void ping(Actor rider, double lat, double lng) throws Exception {
        var res = post("/api/riders/" + rider.id() + "/location", rider.token(),
            "{\"lat\":" + lat + ",\"lng\":" + lng + "}", Map.of());
        assertThat(res.statusCode()).isEqualTo(200);
    }

    private List<JsonNode> waitForOffers(Actor rider, int minCount, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            var res = get("/api/riders/" + rider.id() + "/offers", rider.token());
            assertThat(res.statusCode()).isEqualTo(200);
            JsonNode offersNode = mapper.readTree(res.body()).get("offers");
            if (offersNode != null && offersNode.size() >= minCount) {
                List<JsonNode> list = new ArrayList<>();
                offersNode.forEach(list::add);
                return list;
            }
            Thread.sleep(60);
        }
        return List.of();
    }

    private static UUID offerIdForOrder(List<JsonNode> offers, UUID orderId) {
        return offers.stream()
            .filter(o -> o.get("order_id").asText().equals(orderId.toString()))
            .findFirst()
            .map(o -> UUID.fromString(o.get("offer_id").asText()))
            .orElseThrow();
    }

    private UUID waitForOfferForOrder(Actor rider, UUID orderId, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            var res = get("/api/riders/" + rider.id() + "/offers", rider.token());
            assertThat(res.statusCode()).isEqualTo(200);
            JsonNode offersNode = mapper.readTree(res.body()).get("offers");
            if (offersNode != null) {
                for (JsonNode o : offersNode) {
                    if (o.get("order_id").asText().equals(orderId.toString())) {
                        return UUID.fromString(o.get("offer_id").asText());
                    }
                }
            }
            Thread.sleep(50);
        }
        throw new AssertionError("Timed out waiting for offer for order " + orderId);
    }

    private HttpResponse<String> post(String path, String bearerToken, String body, Map<String, String> headers)
            throws Exception {
        var builder = HttpRequest.newBuilder()
            .uri(URI.create("http://localhost:" + port + path))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body));
        if (bearerToken != null) {
            builder.header("Authorization", "Bearer " + bearerToken);
        }
        headers.forEach(builder::header);
        return http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(String path, String bearerToken) throws Exception {
        var builder = HttpRequest.newBuilder()
            .uri(URI.create("http://localhost:" + port + path))
            .GET();
        if (bearerToken != null) {
            builder.header("Authorization", "Bearer " + bearerToken);
        }
        return http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private static String signWebhook(long timestamp, String rawBody) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(WEBHOOK_SECRET.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        byte[] sig = mac.doFinal((timestamp + "." + rawBody).getBytes(StandardCharsets.UTF_8));
        return "t=" + timestamp + ",v1=" + HexFormat.of().formatHex(sig);
    }

    @Test
    void locationPingsOfflineDetectionAndNearestOnlineDispatch() throws Exception {
        double lat = 19.0760, lng = 72.8777;
        Actor customer = createActor("CUSTOMER", lat, lng, 0);
        Actor restaurant = createActor("RESTAURANT", lat, lng, 0);
        Actor riderNearOffline = createActor("RIDER", lat, lng, 2);
        Actor riderFartherOnline = createActor("RIDER", lat, lng, 2);
        Actor riderTooFar = createActor("RIDER", lat + 0.5, lng + 0.5, 2); // >50 km away

        assertThat(post("/api/riders/" + riderNearOffline.id() + "/location", customer.token(),
            "{\"lat\":19.0760,\"lng\":72.8777}", Map.of()).statusCode()).isEqualTo(403);
        assertThat(post("/api/riders/" + riderNearOffline.id() + "/location", riderFartherOnline.token(),
            "{\"lat\":19.0760,\"lng\":72.8777}", Map.of()).statusCode()).isEqualTo(403);

        ping(riderNearOffline, lat + 0.001, lng + 0.001);
        ping(riderFartherOnline, lat + 0.015, lng + 0.015);
        ping(riderTooFar, lat + 0.5, lng + 0.5);

        Thread.sleep(700);
        ping(riderFartherOnline, lat + 0.015, lng + 0.015);
        Thread.sleep(650); // riderNearOffline is silent > 1200ms -> offline

        UUID orderId = createPaidAcceptedAndReadyOrder(customer, restaurant, 199.00);

        List<JsonNode> offers = waitForOffers(riderFartherOnline, 1, 5000);
        assertThat(offers).hasSize(1);
        assertThat(offers.get(0).get("order_id").asText()).isEqualTo(orderId.toString());
        List<String> offerFields = new ArrayList<>();
        offers.get(0).fieldNames().forEachRemaining(offerFields::add);
        assertThat(offerFields).containsExactlyInAnyOrder("offer_id", "order_id");

        assertThat(mapper.readTree(get("/api/riders/" + riderNearOffline.id() + "/offers", riderNearOffline.token()).body())
            .get("offers")).isEmpty();
        assertThat(mapper.readTree(get("/api/riders/" + riderTooFar.id() + "/offers", riderTooFar.token()).body())
            .get("offers")).isEmpty();
        assertThat(get("/api/riders/" + riderFartherOnline.id() + "/offers", riderNearOffline.token()).statusCode())
            .isEqualTo(403);
    }

    @Test
    void offerExpiryMovesToNextRiderLateAcceptRejectedAndRecoverySweep() throws Exception {
        double lat = 22.5726, lng = 88.3639;
        Actor customer = createActor("CUSTOMER", lat, lng, 0);
        Actor restaurant = createActor("RESTAURANT", lat, lng, 0);
        Actor rider1 = createActor("RIDER", lat, lng, 2);
        Actor rider2 = createActor("RIDER", lat, lng, 2);

        ping(rider1, lat + 0.001, lng + 0.001);
        ping(rider2, lat + 0.010, lng + 0.010);

        UUID orderId = createPaidAcceptedAndReadyOrder(customer, restaurant, 220.00);

        List<JsonNode> r1Offers = waitForOffers(rider1, 1, 5000);
        assertThat(r1Offers).hasSize(1);
        UUID expiredOfferId = UUID.fromString(r1Offers.get(0).get("offer_id").asText());

        Thread.sleep(450);
        ping(rider1, lat + 0.001, lng + 0.001);
        ping(rider2, lat + 0.010, lng + 0.010);
        Thread.sleep(450);
        ping(rider1, lat + 0.001, lng + 0.001);
        ping(rider2, lat + 0.010, lng + 0.010);

        // Expiry sweep marks rider1's offer EXPIRED and moves to rider2
        List<JsonNode> r2Offers = waitForOffers(rider2, 1, 5000);
        assertThat(r2Offers).hasSize(1);
        assertThat(r2Offers.get(0).get("order_id").asText()).isEqualTo(orderId.toString());

        // Late accept by rider1 on expired offer -> 409
        assertThat(post("/api/riders/" + rider1.id() + "/offers/" + expiredOfferId + "/accept",
            rider1.token(), "", Map.of()).statusCode()).isEqualTo(409);

        // Even if an offer row is still status='PENDING' in DB with expires_at <= now() before sweep runs, accept rejects it
        UUID orderLate = createPaidAcceptedAndReadyOrder(customer, restaurant, 130.00);
        List<JsonNode> lateOffers = waitForOffers(rider1, 1, 5000);
        assertThat(lateOffers).hasSize(1);
        UUID preSweepOfferId = UUID.fromString(lateOffers.get(0).get("offer_id").asText());
        db.update("UPDATE offers SET expires_at = now() - interval '1 second' WHERE id = ?", preSweepOfferId);
        assertThat(post("/api/riders/" + rider1.id() + "/offers/" + preSweepOfferId + "/accept",
            rider1.token(), "", Map.of()).statusCode()).isEqualTo(409);
        assertThat(db.queryForObject("SELECT rider_id FROM orders WHERE id = ?", UUID.class, orderLate)).isNull();

        // Rider2 accepts original order cleanly
        UUID r2OfferId = UUID.fromString(r2Offers.get(0).get("offer_id").asText());
        assertThat(post("/api/riders/" + rider2.id() + "/offers/" + r2OfferId + "/accept",
            rider2.token(), "", Map.of()).statusCode()).isEqualTo(200);
        assertThat(db.queryForObject("SELECT rider_id FROM orders WHERE id = ?", UUID.class, orderId))
            .isEqualTo(rider2.id());
        assertThat(db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?", Integer.class, rider1.id()))
            .isZero();
        assertThat(db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?", Integer.class, rider2.id()))
            .isEqualTo(1);

        // Recovery sweep: READY order created with no online riders yet, wait > 2s, then ping a new rider
        double latRec = 25.4358, lngRec = 81.8463;
        Actor recCustomer = createActor("CUSTOMER", latRec, lngRec, 0);
        Actor recRestaurant = createActor("RESTAURANT", latRec, lngRec, 0);
        UUID missedOrderId = createPaidAcceptedAndReadyOrder(recCustomer, recRestaurant, 150.00);
        Thread.sleep(2200);

        Actor recRider = createActor("RIDER", latRec, lngRec, 2);
        ping(recRider, latRec, lngRec);

        List<JsonNode> recoveredOffers = waitForOffers(recRider, 1, 5000);
        assertThat(recoveredOffers).hasSize(1);
        assertThat(recoveredOffers.get(0).get("order_id").asText()).isEqualTo(missedOrderId.toString());
    }

    @Test
    void parallelAcceptsCapacityLimitAndCapacityRelease() throws Exception {
        double lat = 26.8467, lng = 80.9462;
        Actor customer = createActor("CUSTOMER", lat, lng, 0);
        Actor restaurant = createActor("RESTAURANT", lat, lng, 0);
        Actor admin = createAdmin();
        Actor rider = createActor("RIDER", lat, lng, 2);
        ping(rider, lat, lng);

        UUID order1 = createPaidAcceptedAndReadyOrder(customer, restaurant, 100.00);
        UUID order2 = createPaidAcceptedAndReadyOrder(customer, restaurant, 110.00);

        List<JsonNode> offers = waitForOffers(rider, 2, 5000);
        assertThat(offers).hasSize(2);
        UUID offer1 = offerIdForOrder(offers, order1);
        UUID offer2 = offerIdForOrder(offers, order2);

        // 1. Parallel accept on the exact same offer (10 threads): strictly 1 succeeds, 9 get 409
        int threads = 10;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Integer>> futures = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                ready.countDown();
                start.await();
                return post("/api/riders/" + rider.id() + "/offers/" + offer1 + "/accept",
                    rider.token(), "", Map.of()).statusCode();
            }));
        }
        ready.await();
        start.countDown();

        int ok = 0, conflicts = 0;
        for (var f : futures) {
            int code = f.get(15, TimeUnit.SECONDS);
            if (code == 200) ok++;
            else if (code == 409) conflicts++;
        }
        pool.shutdown();
        assertThat(ok).isEqualTo(1);
        assertThat(conflicts).isEqualTo(9);
        assertThat(db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?", Integer.class, rider.id()))
            .isEqualTo(1);

        // 2. Parallel accept across 2 different offers when rider only has 1 spare slot remaining (capacity=2, active=1)
        UUID order3 = createPaidAcceptedOrder(customer, restaurant, 120.00);
        db.update("UPDATE orders SET status = 'READY', ready_at = now() WHERE id = ?", order3);
        UUID offer3 = UUID.randomUUID();
        db.update("INSERT INTO offers (id, order_id, rider_id, status, expires_at) VALUES (?, ?, ?, 'PENDING', now() + interval '30 seconds')",
            offer3, order3, rider.id());

        ExecutorService capPool = Executors.newFixedThreadPool(2);
        CountDownLatch capReady = new CountDownLatch(2);
        CountDownLatch capStart = new CountDownLatch(1);
        Future<Integer> f2 = capPool.submit(() -> {
            capReady.countDown();
            capStart.await();
            return post("/api/riders/" + rider.id() + "/offers/" + offer2 + "/accept",
                rider.token(), "", Map.of()).statusCode();
        });
        Future<Integer> f3 = capPool.submit(() -> {
            capReady.countDown();
            capStart.await();
            return post("/api/riders/" + rider.id() + "/offers/" + offer3 + "/accept",
                rider.token(), "", Map.of()).statusCode();
        });
        capReady.await();
        capStart.countDown();
        int c2 = f2.get(10, TimeUnit.SECONDS);
        int c3 = f3.get(10, TimeUnit.SECONDS);
        capPool.shutdown();

        assertThat(List.of(c2, c3)).containsExactlyInAnyOrder(200, 409);
        assertThat(db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?", Integer.class, rider.id()))
            .isEqualTo(2);

        UUID acceptedSecondOrder = (c2 == 200) ? order2 : order3;
        UUID rejectedOrder = (c2 == 200) ? order3 : order2;
        assertThat(db.queryForObject("SELECT rider_id FROM orders WHERE id = ?", UUID.class, rejectedOrder)).isNull();

        // 3. Capacity release on delivery (order1)
        assertThat(post("/api/orders/" + order1 + "/status", rider.token(), "{\"status\":\"PICKED_UP\"}", Map.of())
            .statusCode()).isEqualTo(200);
        assertThat(post("/api/orders/" + order1 + "/status", rider.token(), "{\"status\":\"DELIVERED\"}", Map.of())
            .statusCode()).isEqualTo(200);
        assertThat(db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?", Integer.class, rider.id()))
            .isEqualTo(1);

        // 4. Capacity release on restaurant cancellation of READY order with assigned rider (acceptedSecondOrder)
        assertThat(post("/api/orders/" + acceptedSecondOrder + "/status", restaurant.token(),
            "{\"status\":\"CANCELLED\",\"reason\":\"Kitchen closed\"}", Map.of()).statusCode()).isEqualTo(200);
        assertThat(db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?", Integer.class, rider.id()))
            .isZero();

        // 5. Capacity release on admin cancellation of PICKED_UP order
        UUID order4 = createPaidAcceptedAndReadyOrder(customer, restaurant, 140.00);
        ping(rider, lat, lng);
        UUID offer4 = waitForOfferForOrder(rider, order4, 5000);
        assertThat(post("/api/riders/" + rider.id() + "/offers/" + offer4 + "/accept",
            rider.token(), "", Map.of()).statusCode()).isEqualTo(200);
        assertThat(post("/api/orders/" + order4 + "/status", rider.token(), "{\"status\":\"PICKED_UP\"}", Map.of())
            .statusCode()).isEqualTo(200);
        assertThat(db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?", Integer.class, rider.id()))
            .isEqualTo(1);

        assertThat(post("/api/orders/" + order4 + "/status", admin.token(),
            "{\"status\":\"CANCELLED\",\"reason\":\"Ops cancel\"}", Map.of()).statusCode()).isEqualTo(200);
        assertThat(db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?", Integer.class, rider.id()))
            .isZero();
    }

    @Test
    void cancelDuringAcceptConcurrencyRace() throws Exception {
        double lat = 28.6139, lng = 77.2090;
        Actor customer = createActor("CUSTOMER", lat, lng, 0);
        Actor restaurant = createActor("RESTAURANT", lat, lng, 0);
        Actor admin = createAdmin();
        Actor rider = createActor("RIDER", lat, lng, 2);

        for (int round = 0; round < 6; round++) {
            ping(rider, lat, lng);
            UUID orderId = createPaidAcceptedAndReadyOrder(customer, restaurant, 175.00);
            UUID offerId = waitForOfferForOrder(rider, orderId, 5000);

            String cancellerToken = (round % 2 == 0) ? restaurant.token() : admin.token();

            ExecutorService pool = Executors.newFixedThreadPool(2);
            CountDownLatch ready = new CountDownLatch(2);
            CountDownLatch start = new CountDownLatch(1);
            Future<Integer> acceptFuture = pool.submit(() -> {
                ready.countDown();
                start.await();
                return post("/api/riders/" + rider.id() + "/offers/" + offerId + "/accept",
                    rider.token(), "", Map.of()).statusCode();
            });
            Future<Integer> cancelFuture = pool.submit(() -> {
                ready.countDown();
                start.await();
                return post("/api/orders/" + orderId + "/status", cancellerToken,
                    "{\"status\":\"CANCELLED\",\"reason\":\"Race cancel\"}", Map.of()).statusCode();
            });
            ready.await();
            start.countDown();

            int acceptStatus = acceptFuture.get(10, TimeUnit.SECONDS);
            int cancelStatus = cancelFuture.get(10, TimeUnit.SECONDS);
            pool.shutdown();

            assertThat(cancelStatus).isEqualTo(200);
            assertThat(acceptStatus).isIn(200, 409);

            assertThat(db.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, orderId))
                .isEqualTo("CANCELLED");
            assertThat(db.queryForObject("SELECT status FROM offers WHERE id = ?", String.class, offerId))
                .isEqualTo("CANCELLED");
            assertThat(db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?", Integer.class, rider.id()))
                .isZero();
        }

        // Verify OpenAPI docs include Step 3 rider & dispatch endpoints
        var docs = get("/v3/api-docs", null);
        assertThat(docs.statusCode()).isEqualTo(200);
        JsonNode paths = mapper.readTree(docs.body()).get("paths");
        assertThat(paths.has("/api/riders/{id}/location")).isTrue();
        assertThat(paths.has("/api/riders/{id}/offers")).isTrue();
        assertThat(paths.has("/api/riders/{id}/offers/{offerId}/accept")).isTrue();
    }

    @Test
    void parallelDispatchNeverOverOffersAndDrainsBurst() throws Exception {
        double lat = 19.0760, lng = 72.8777;
        Actor customer = createActor("CUSTOMER", lat, lng, 0);
        Actor restaurant = createActor("RESTAURANT", lat, lng, 0);
        List<Actor> riders = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            Actor r = createActor("RIDER", lat, lng, 2);
            riders.add(r);
            ping(r, lat, lng);
        }

        long streamBefore = Optional.ofNullable(
            redis.opsForStream().size(com.tomato.dispatch.DispatchService.STREAM_KEY)).orElse(0L);
        int totalOrders = 16;
        ExecutorService orderPool = Executors.newFixedThreadPool(8);
        List<Future<UUID>> createdFutures = new ArrayList<>();
        for (int i = 0; i < totalOrders; i++) {
            createdFutures.add(orderPool.submit(() -> createPaidAcceptedAndReadyOrder(customer, restaurant, 120.00)));
        }
        List<UUID> orderIds = new ArrayList<>();
        for (Future<UUID> f : createdFutures) {
            orderIds.add(f.get(15, TimeUnit.SECONDS));
        }
        orderPool.shutdown();

        Set<UUID> delivered = ConcurrentHashMap.newKeySet();
        ExecutorService riderPool = Executors.newFixedThreadPool(4);
        long deadline = System.currentTimeMillis() + 15_000;
        List<Future<?>> riderLoops = new ArrayList<>();
        for (Actor rider : riders) {
            riderLoops.add(riderPool.submit(() -> {
                while (delivered.size() < totalOrders && System.currentTimeMillis() < deadline) {
                    try {
                        ping(rider, lat, lng);
                        var res = get("/api/riders/" + rider.id() + "/offers", rider.token());
                        if (res.statusCode() != 200) continue;
                        JsonNode offers = mapper.readTree(res.body()).get("offers");
                        // Parallel workers must never issue more pending offers than capacity=2
                        assertThat(offers.size()).isLessThanOrEqualTo(2);
                        for (JsonNode off : offers) {
                            UUID offerId = UUID.fromString(off.get("offer_id").asText());
                            UUID orderId = UUID.fromString(off.get("order_id").asText());
                            var acc = post("/api/riders/" + rider.id() + "/offers/" + offerId + "/accept",
                                rider.token(), "", Map.of());
                            if (acc.statusCode() == 200) {
                                post("/api/orders/" + orderId + "/status", rider.token(),
                                    "{\"status\":\"PICKED_UP\"}", Map.of());
                                var del = post("/api/orders/" + orderId + "/status", rider.token(),
                                    "{\"status\":\"DELIVERED\"}", Map.of());
                                if (del.statusCode() == 200) {
                                    delivered.add(orderId);
                                }
                            }
                        }
                        Thread.sleep(50);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        break;
                    } catch (Exception ignored) {}
                }
            }));
        }
        for (Future<?> f : riderLoops) {
            f.get(20, TimeUnit.SECONDS);
        }
        riderPool.shutdown();

        assertThat(delivered).containsExactlyInAnyOrderElementsOf(orderIds);
        for (Actor r : riders) {
            assertThat(db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?", Integer.class, r.id()))
                .isZero();
        }
        // Processed stream entries are XACK + XDEL'd so stream size does not grow
        long streamDeadline = System.currentTimeMillis() + 3000;
        Long streamSize = redis.opsForStream().size(com.tomato.dispatch.DispatchService.STREAM_KEY);
        while (streamSize != null && streamSize > streamBefore && System.currentTimeMillis() < streamDeadline) {
            Thread.sleep(50);
            streamSize = redis.opsForStream().size(com.tomato.dispatch.DispatchService.STREAM_KEY);
        }
        assertThat(streamSize).isLessThanOrEqualTo(streamBefore);
    }

    @Test
    void fallsBackBeyondPrimaryNearestCandidatesWhenClosest25AreFull() throws Exception {
        double lat = 13.0827, lng = 80.2707;
        Actor customer = createActor("CUSTOMER", lat, lng, 0);
        Actor restaurant = createActor("RESTAURANT", lat, lng, 0);

        List<Actor> closeRiders = new ArrayList<>();
        for (int i = 0; i < 25; i++) {
            Actor r = createActor("RIDER", lat, lng, 1);
            closeRiders.add(r);
            ping(r, lat + 0.0005, lng);
            // Saturate all 25 nearest riders at full capacity (1/1)
            db.update("UPDATE riders SET active_orders = 1 WHERE user_id = ?", r.id());
        }
        Actor farFreeRider = createActor("RIDER", lat, lng, 1);
        ping(farFreeRider, lat + 0.02, lng);

        UUID orderId = createPaidAcceptedAndReadyOrder(customer, restaurant, 140.00);
        UUID offerId = waitForOfferForOrder(farFreeRider, orderId, 5000);
        assertThat(offerId).isNotNull();

        assertThat(post("/api/riders/" + farFreeRider.id() + "/offers/" + offerId + "/accept",
            farFreeRider.token(), "", Map.of()).statusCode()).isEqualTo(200);
        assertThat(post("/api/orders/" + orderId + "/status", farFreeRider.token(),
            "{\"status\":\"PICKED_UP\"}", Map.of()).statusCode()).isEqualTo(200);
        assertThat(post("/api/orders/" + orderId + "/status", farFreeRider.token(),
            "{\"status\":\"DELIVERED\"}", Map.of()).statusCode()).isEqualTo(200);
        // Clean up active_orders set by test
        for (Actor r : closeRiders) {
            db.update("UPDATE riders SET active_orders = 0 WHERE user_id = ?", r.id());
        }
    }
}

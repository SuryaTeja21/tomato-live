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
        "app.webhook-secret=whsec_pin_test_secret",
        "app.eval-enabled=true",
        "app.delivery-pin.ttl-ms=1200",
        "app.delivery-pin.max-attempts=3",
        "app.dispatch.expiry-sweep-ms=60000",
        "app.dispatch.recovery-sweep-ms=60000"
    }
)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class DeliveryPinIntegrationTest {

    private static final String WEBHOOK_SECRET = "whsec_pin_test_secret";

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
    private final List<UUID> createdRiders = new ArrayList<>();
    private final List<UUID> createdOrders = new ArrayList<>();

    @AfterEach
    void cleanup() {
        if (!createdRiders.isEmpty()) {
            String[] members = createdRiders.stream().map(UUID::toString).toArray(String[]::new);
            redis.opsForGeo().remove(RiderLocationService.GEO_KEY, members);
            redis.opsForZSet().remove(RiderLocationService.LAST_SEEN_KEY, (Object[]) members);
            for (UUID rId : createdRiders) {
                db.update("UPDATE riders SET active_orders = 0 WHERE user_id = ?", rId);
            }
            createdRiders.clear();
        }
        if (!createdOrders.isEmpty()) {
            for (UUID orderId : createdOrders) {
                db.update("UPDATE offers SET status = 'CANCELLED' WHERE order_id = ? AND status IN ('PENDING','ACCEPTED')", orderId);
                db.update("UPDATE orders SET status = 'CANCELLED' WHERE id = ? AND status IN ('PLACED','ACCEPTED','READY','PICKED_UP')", orderId);
            }
            createdOrders.clear();
        }
    }

    record Actor(UUID id, String token) {}

    private Actor createActor(String role, double lat, double lng, int capacity) {
        UUID id = userService.create(role, null, null, lat, lng, capacity);
        if ("RIDER".equals(role)) createdRiders.add(id);
        return new Actor(id, userService.token(id, role));
    }

    private Actor createAdmin() {
        UUID id = userService.create("ADMIN", "admin-" + UUID.randomUUID() + "@pin.local",
            passwordEncoder.encode("adminpass123"), null, null, 0);
        return new Actor(id, userService.token(id, "ADMIN"));
    }

    private UUID createOrderPaidAcceptedReady(Actor customer, Actor restaurant, double total) throws Exception {
        String body = """
            {"restaurant_id":"%s","total":%.2f}
            """.formatted(restaurant.id(), total);
        var cr = post("/api/orders", customer.token(), body, Map.of("Idempotency-Key", "pin-" + UUID.randomUUID()));
        assertThat(cr.statusCode()).isEqualTo(201);
        UUID orderId = UUID.fromString(mapper.readTree(cr.body()).get("id").asText());
        createdOrders.add(orderId);

        String whBody = """
            {"id":"evt_%s","type":"payment.succeeded","data":{"order_id":"%s","amount":%.2f}}
            """.formatted(UUID.randomUUID(), orderId, total);
        assertThat(post("/api/payments/webhook", null, whBody,
            Map.of("X-Signature", signWebhook(Instant.now().getEpochSecond(), whBody))).statusCode()).isEqualTo(200);
        assertThat(post("/api/orders/" + orderId + "/status", restaurant.token(), "{\"status\":\"ACCEPTED\"}", Map.of())
            .statusCode()).isEqualTo(200);
        assertThat(post("/api/orders/" + orderId + "/status", restaurant.token(), "{\"status\":\"READY\"}", Map.of())
            .statusCode()).isEqualTo(200);
        return orderId;
    }

    private void assignOfferAndAccept(Actor rider, UUID orderId) throws Exception {
        UUID offerId = UUID.randomUUID();
        db.update("""
            INSERT INTO offers (id, order_id, rider_id, status, expires_at)
            VALUES (?, ?, ?, 'PENDING', now() + interval '30 seconds')
            """, offerId, orderId, rider.id());
        // Offer response must strictly stay {offer_id, order_id} with no delivery_pin
        var listRes = get("/api/riders/" + rider.id() + "/offers", rider.token());
        assertThat(listRes.statusCode()).isEqualTo(200);
        assertThat(listRes.body()).doesNotContain("delivery_pin");
        assertThat(post("/api/riders/" + rider.id() + "/offers/" + offerId + "/accept", rider.token(), "", Map.of())
            .statusCode()).isEqualTo(200);
    }

    private HttpResponse<String> post(String path, String bearerToken, String body, Map<String, String> headers)
            throws Exception {
        var builder = HttpRequest.newBuilder()
            .uri(URI.create("http://localhost:" + port + path))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body));
        if (bearerToken != null) builder.header("Authorization", "Bearer " + bearerToken);
        headers.forEach(builder::header);
        return http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(String path, String bearerToken) throws Exception {
        var builder = HttpRequest.newBuilder()
            .uri(URI.create("http://localhost:" + port + path))
            .GET();
        if (bearerToken != null) builder.header("Authorization", "Bearer " + bearerToken);
        return http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private static String signWebhook(long timestamp, String rawBody) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(WEBHOOK_SECRET.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        byte[] sig = mac.doFinal((timestamp + "." + rawBody).getBytes(StandardCharsets.UTF_8));
        return "t=" + timestamp + ",v1=" + HexFormat.of().formatHex(sig);
    }

    private static String distinctWrongPin(String actualPin) {
        int val = (Integer.parseInt(actualPin) + 123457) % 1_000_000;
        return String.format(Locale.ROOT, "%06d", val);
    }

    @Test
    void pinVisibilityByRoleAndLifecycleAndSecureStorage() throws Exception {
        double lat = 12.9716, lng = 77.5946;
        Actor customer = createActor("CUSTOMER", lat, lng, 0);
        Actor otherCustomer = createActor("CUSTOMER", lat, lng, 0);
        Actor restaurant = createActor("RESTAURANT", lat, lng, 0);
        Actor rider = createActor("RIDER", lat, lng, 2);
        Actor admin = createAdmin();

        UUID orderId = createOrderPaidAcceptedReady(customer, restaurant, 250.00);

        // Before pickup (READY): PIN must NOT exist or appear for customer or anyone
        JsonNode readyView = mapper.readTree(get("/api/orders/" + orderId, customer.token()).body());
        assertThat(readyView.has("delivery_pin")).isFalse();

        assignOfferAndAccept(rider, orderId);

        // Subscribe owning customer SSE before PICKED_UP
        ExecutorService ssePool = Executors.newSingleThreadExecutor();
        List<JsonNode> sseEvents = new CopyOnWriteArrayList<>();
        CountDownLatch gotInitial = new CountDownLatch(1);
        CountDownLatch gotPickedUpPin = new CountDownLatch(1);
        CountDownLatch streamClosed = new CountDownLatch(1);
        HttpClient sseClient = HttpClient.newHttpClient();
        ssePool.submit(() -> {
            try {
                var req = HttpRequest.newBuilder()
                    .uri(URI.create("http://localhost:" + port + "/api/orders/" + orderId + "/track"))
                    .header("Authorization", "Bearer " + customer.token())
                    .GET().build();
                sseClient.send(req, HttpResponse.BodyHandlers.ofLines()).body().forEach(line -> {
                    if (line.startsWith("data:")) {
                        try {
                            JsonNode n = mapper.readTree(line.substring(5).trim());
                            sseEvents.add(n);
                            gotInitial.countDown();
                            if ("PICKED_UP".equals(n.path("status").asText()) && n.hasNonNull("delivery_pin")) {
                                gotPickedUpPin.countDown();
                            }
                        } catch (Exception ignored) {}
                    }
                });
                streamClosed.countDown();
            } catch (Exception ignored) {}
        });

        assertThat(gotInitial.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(sseEvents.get(0).has("delivery_pin")).isFalse();

        // Transition READY -> PICKED_UP by assigned rider
        var pickupRes = post("/api/orders/" + orderId + "/status", rider.token(), "{\"status\":\"PICKED_UP\"}", Map.of());
        assertThat(pickupRes.statusCode()).isEqualTo(200);
        // Rider's PICKED_UP response MUST NOT expose PIN
        assertThat(mapper.readTree(pickupRes.body()).has("delivery_pin")).isFalse();

        // SSE pushes 6-digit PIN to owning customer while PICKED_UP
        assertThat(gotPickedUpPin.await(5, TimeUnit.SECONDS)).isTrue();

        // GET /api/orders/:id exposes exact 6-digit PIN + expiry ONLY to owning customer while PICKED_UP
        JsonNode customerView = mapper.readTree(get("/api/orders/" + orderId, customer.token()).body());
        String pin = customerView.get("delivery_pin").asText();
        assertThat(pin).matches("^\\d{6}$");
        assertThat(customerView.hasNonNull("delivery_pin_expires_at")).isTrue();

        JsonNode ssePickedUp = sseEvents.stream()
            .filter(n -> "PICKED_UP".equals(n.path("status").asText()) && n.hasNonNull("delivery_pin"))
            .findFirst().orElseThrow();
        assertThat(ssePickedUp.get("delivery_pin").asText()).isEqualTo(pin);

        // Non-customer roles & wrong customer MUST NEVER see PIN
        JsonNode riderView = mapper.readTree(get("/api/orders/" + orderId, rider.token()).body());
        JsonNode restView = mapper.readTree(get("/api/orders/" + orderId, restaurant.token()).body());
        JsonNode adminView = mapper.readTree(get("/api/orders/" + orderId, admin.token()).body());
        assertThat(riderView.has("delivery_pin")).isFalse();
        assertThat(restView.has("delivery_pin")).isFalse();
        assertThat(adminView.has("delivery_pin")).isFalse();
        assertThat(get("/api/orders/" + orderId, otherCustomer.token()).statusCode()).isEqualTo(403);
        assertThat(get("/api/ops/orders/" + orderId + "/delay", admin.token()).body()).doesNotContain(pin);

        // Database stores ONLY salted hash — never plaintext PIN
        Map<String, Object> dbPinRow = db.queryForMap("""
            SELECT delivery_pin_hash, delivery_pin_salt, delivery_pin_attempts, delivery_pin_expires_at
            FROM orders WHERE id = ?
            """, orderId);
        assertThat((String) dbPinRow.get("delivery_pin_hash")).isNotBlank().doesNotContain(pin);
        assertThat((String) dbPinRow.get("delivery_pin_salt")).isNotBlank().doesNotContain(pin);
        assertThat(dbPinRow.get("delivery_pin_attempts")).isEqualTo(0);
        assertThat(dbPinRow.get("delivery_pin_expires_at")).isNotNull();

        // Deliver using camelCase deliveryPin alias too
        var deliverRes = post("/api/orders/" + orderId + "/status", rider.token(),
            "{\"status\":\"DELIVERED\",\"deliveryPin\":\"" + pin + "\"}", Map.of());
        assertThat(deliverRes.statusCode()).isEqualTo(200);
        assertThat(mapper.readTree(deliverRes.body()).has("delivery_pin")).isFalse();

        // After DELIVERED: PIN cleared from order response, SSE terminal event, DB hash/salt/expiry, and capacity=0
        assertThat(streamClosed.await(5, TimeUnit.SECONDS)).isTrue();
        ssePool.shutdownNow();
        JsonNode deliveredSse = sseEvents.get(sseEvents.size() - 1);
        assertThat(deliveredSse.get("status").asText()).isEqualTo("DELIVERED");
        assertThat(deliveredSse.has("delivery_pin")).isFalse();

        JsonNode postDeliverCustView = mapper.readTree(get("/api/orders/" + orderId, customer.token()).body());
        assertThat(postDeliverCustView.get("status").asText()).isEqualTo("DELIVERED");
        assertThat(postDeliverCustView.has("delivery_pin")).isFalse();
        assertThat(postDeliverCustView.has("delivery_pin_expires_at")).isFalse();

        Map<String, Object> postDb = db.queryForMap("""
            SELECT delivery_pin_hash, delivery_pin_salt, delivery_pin_expires_at
            FROM orders WHERE id = ?
            """, orderId);
        assertThat(postDb.get("delivery_pin_hash")).isNull();
        assertThat(postDb.get("delivery_pin_salt")).isNull();
        assertThat(postDb.get("delivery_pin_expires_at")).isNull();
        assertThat(db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?", Integer.class, rider.id()))
            .isZero();

        // OpenAPI docs reflect delivery_pin schema
        JsonNode apiDocs = mapper.readTree(get("/v3/api-docs", null).body());
        assertThat(apiDocs.toString()).contains("delivery_pin");
    }

    @Test
    void invalidExhaustedAndExpiredPinsFailWithoutChangingStatusOrReleasingCapacity() throws Exception {
        double lat = 13.0827, lng = 80.2707;
        Actor customer = createActor("CUSTOMER", lat, lng, 0);
        Actor restaurant = createActor("RESTAURANT", lat, lng, 0);
        Actor rider = createActor("RIDER", lat, lng, 2);

        // Order 1: malformed, wrong attempts, and exhaustion (max-attempts=3)
        UUID o1 = createOrderPaidAcceptedReady(customer, restaurant, 150.00);
        assignOfferAndAccept(rider, o1);
        assertThat(post("/api/orders/" + o1 + "/status", rider.token(), "{\"status\":\"PICKED_UP\"}", Map.of())
            .statusCode()).isEqualTo(200);
        String pin1 = mapper.readTree(get("/api/orders/" + o1, customer.token()).body()).get("delivery_pin").asText();
        String wrong1 = distinctWrongPin(pin1);

        // Missing or non-6-digit format -> 400 BAD_REQUEST, zero attempts burned
        assertThat(post("/api/orders/" + o1 + "/status", rider.token(), "{\"status\":\"DELIVERED\"}", Map.of())
            .statusCode()).isEqualTo(400);
        assertThat(post("/api/orders/" + o1 + "/status", rider.token(), "{\"status\":\"DELIVERED\",\"delivery_pin\":\"12345\"}", Map.of())
            .statusCode()).isEqualTo(400);
        assertThat(db.queryForObject("SELECT delivery_pin_attempts FROM orders WHERE id = ?", Integer.class, o1))
            .isZero();

        // 3 wrong 6-digit guesses fail 403 without leaking PIN in response and without touching status or capacity
        for (int i = 1; i <= 3; i++) {
            var bad = post("/api/orders/" + o1 + "/status", rider.token(),
                "{\"status\":\"DELIVERED\",\"delivery_pin\":\"" + wrong1 + "\"}", Map.of());
            assertThat(bad.statusCode()).isEqualTo(403);
            assertThat(bad.body()).doesNotContain(pin1).doesNotContain(wrong1);
            assertThat(db.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, o1)).isEqualTo("PICKED_UP");
            assertThat(db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?", Integer.class, rider.id()))
                .isEqualTo(1);
        }
        assertThat(db.queryForObject("SELECT delivery_pin_attempts FROM orders WHERE id = ?", Integer.class, o1))
            .isEqualTo(3);

        // Exhausted: even submitting the REAL PIN fails 409, status stays PICKED_UP, capacity stays 1, customer PIN hidden
        var afterExhausted = post("/api/orders/" + o1 + "/status", rider.token(),
            "{\"status\":\"DELIVERED\",\"delivery_pin\":\"" + pin1 + "\"}", Map.of());
        assertThat(afterExhausted.statusCode()).isEqualTo(409);
        assertThat(db.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, o1)).isEqualTo("PICKED_UP");
        assertThat(db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?", Integer.class, rider.id()))
            .isEqualTo(1);
        assertThat(mapper.readTree(get("/api/orders/" + o1, customer.token()).body()).has("delivery_pin")).isFalse();

        // Order 2: expired PIN (ttl-ms=1200) -> rejected 409 cleanly
        UUID o2 = createOrderPaidAcceptedReady(customer, restaurant, 180.00);
        assignOfferAndAccept(rider, o2);
        assertThat(post("/api/orders/" + o2 + "/status", rider.token(), "{\"status\":\"PICKED_UP\"}", Map.of())
            .statusCode()).isEqualTo(200);
        String pin2 = mapper.readTree(get("/api/orders/" + o2, customer.token()).body()).get("delivery_pin").asText();

        Thread.sleep(1350);
        var expRes = post("/api/orders/" + o2 + "/status", rider.token(),
            "{\"status\":\"DELIVERED\",\"delivery_pin\":\"" + pin2 + "\"}", Map.of());
        assertThat(expRes.statusCode()).isEqualTo(409);
        assertThat(db.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, o2)).isEqualTo("PICKED_UP");
        assertThat(db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?", Integer.class, rider.id()))
            .isEqualTo(2);
        assertThat(mapper.readTree(get("/api/orders/" + o2, customer.token()).body()).has("delivery_pin")).isFalse();
    }

    @Test
    void unauthorizedRidersNoAdminDeliveryBypassAndCancelClearsPin() throws Exception {
        double lat = 19.0760, lng = 72.8777;
        Actor customer = createActor("CUSTOMER", lat, lng, 0);
        Actor restaurant = createActor("RESTAURANT", lat, lng, 0);
        Actor assignedRider = createActor("RIDER", lat, lng, 2);
        Actor wrongRider = createActor("RIDER", lat, lng, 2);
        Actor admin = createAdmin();

        UUID orderId = createOrderPaidAcceptedReady(customer, restaurant, 220.00);
        assignOfferAndAccept(assignedRider, orderId);
        assertThat(post("/api/orders/" + orderId + "/status", assignedRider.token(), "{\"status\":\"PICKED_UP\"}", Map.of())
            .statusCode()).isEqualTo(200);
        String pin = mapper.readTree(get("/api/orders/" + orderId, customer.token()).body()).get("delivery_pin").asText();

        // Unauthorized rider, admin, restaurant, and customer CANNOT bypass or call DELIVERED (even with valid PIN!)
        for (String badToken : List.of(wrongRider.token(), admin.token(), restaurant.token(), customer.token())) {
            assertThat(post("/api/orders/" + orderId + "/status", badToken,
                "{\"status\":\"DELIVERED\",\"delivery_pin\":\"" + pin + "\"}", Map.of()).statusCode())
                .isEqualTo(403);
        }
        assertThat(db.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, orderId)).isEqualTo("PICKED_UP");
        assertThat(db.queryForObject("SELECT delivery_pin_attempts FROM orders WHERE id = ?", Integer.class, orderId))
            .isZero();
        assertThat(db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?", Integer.class, assignedRider.id()))
            .isEqualTo(1);

        // Explicit existing admin authorization policy (CANCELLED on PICKED_UP) continues working cleanly and wipes PIN + releases capacity
        assertThat(post("/api/orders/" + orderId + "/status", admin.token(),
            "{\"status\":\"CANCELLED\",\"reason\":\"Ops cancel\"}", Map.of()).statusCode()).isEqualTo(200);
        assertThat(mapper.readTree(get("/api/orders/" + orderId, customer.token()).body()).has("delivery_pin")).isFalse();
        Map<String, Object> dbAfterCancel = db.queryForMap("""
            SELECT delivery_pin_hash, delivery_pin_salt, delivery_pin_expires_at
            FROM orders WHERE id = ?
            """, orderId);
        assertThat(dbAfterCancel.get("delivery_pin_hash")).isNull();
        assertThat(dbAfterCancel.get("delivery_pin_salt")).isNull();
        assertThat(dbAfterCancel.get("delivery_pin_expires_at")).isNull();
        assertThat(db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?", Integer.class, assignedRider.id()))
            .isZero();
    }

    @Test
    void parallelDeliveryAttemptsAndCancelRaceReleaseCapacityExactlyOnce() throws Exception {
        double lat = 28.6139, lng = 77.2090;
        Actor customer = createActor("CUSTOMER", lat, lng, 0);
        Actor restaurant = createActor("RESTAURANT", lat, lng, 0);
        Actor rider = createActor("RIDER", lat, lng, 2);
        Actor admin = createAdmin();

        // Give rider 2 active PICKED_UP orders (active_orders=2) so double-release bug on o1 would wrongly decrement to 0!
        UUID o1 = createOrderPaidAcceptedReady(customer, restaurant, 100.00);
        UUID o2 = createOrderPaidAcceptedReady(customer, restaurant, 110.00);
        assignOfferAndAccept(rider, o1);
        assignOfferAndAccept(rider, o2);
        assertThat(post("/api/orders/" + o1 + "/status", rider.token(), "{\"status\":\"PICKED_UP\"}", Map.of())
            .statusCode()).isEqualTo(200);
        assertThat(post("/api/orders/" + o2 + "/status", rider.token(), "{\"status\":\"PICKED_UP\"}", Map.of())
            .statusCode()).isEqualTo(200);
        assertThat(db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?", Integer.class, rider.id()))
            .isEqualTo(2);

        String pin1 = mapper.readTree(get("/api/orders/" + o1, customer.token()).body()).get("delivery_pin").asText();
        String pin2 = mapper.readTree(get("/api/orders/" + o2, customer.token()).body()).get("delivery_pin").asText();

        // 1. 8 parallel DELIVERED requests on o1 -> strictly 1 succeeds (200), 7 return 409, active_orders becomes 1 (exactly once!)
        ExecutorService pool = Executors.newFixedThreadPool(8);
        CountDownLatch ready = new CountDownLatch(8);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Integer>> futures = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            futures.add(pool.submit(() -> {
                ready.countDown();
                start.await();
                return post("/api/orders/" + o1 + "/status", rider.token(),
                    "{\"status\":\"DELIVERED\",\"delivery_pin\":\"" + pin1 + "\"}", Map.of()).statusCode();
            }));
        }
        ready.await();
        start.countDown();

        int ok = 0, conflicts = 0;
        for (Future<Integer> f : futures) {
            int code = f.get(10, TimeUnit.SECONDS);
            if (code == 200) ok++;
            else if (code == 409) conflicts++;
        }
        pool.shutdown();

        assertThat(ok).isEqualTo(1);
        assertThat(conflicts).isEqualTo(7);
        assertThat(db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?", Integer.class, rider.id()))
            .isEqualTo(1);

        // 2. Parallel DELIVERED (valid PIN) vs ADMIN CANCELLED on o2 -> mutually exclusive (one 200, one 409), active_orders=0!
        ExecutorService racePool = Executors.newFixedThreadPool(2);
        CountDownLatch rReady = new CountDownLatch(2);
        CountDownLatch rStart = new CountDownLatch(1);
        Future<Integer> delF = racePool.submit(() -> {
            rReady.countDown();
            rStart.await();
            return post("/api/orders/" + o2 + "/status", rider.token(),
                "{\"status\":\"DELIVERED\",\"delivery_pin\":\"" + pin2 + "\"}", Map.of()).statusCode();
        });
        Future<Integer> canF = racePool.submit(() -> {
            rReady.countDown();
            rStart.await();
            return post("/api/orders/" + o2 + "/status", admin.token(),
                "{\"status\":\"CANCELLED\",\"reason\":\"Concurrent ops cancel\"}", Map.of()).statusCode();
        });
        rReady.await();
        rStart.countDown();

        int delStatus = delF.get(10, TimeUnit.SECONDS);
        int canStatus = canF.get(10, TimeUnit.SECONDS);
        racePool.shutdown();

        assertThat(List.of(delStatus, canStatus)).containsExactlyInAnyOrder(200, 409);
        assertThat(db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?", Integer.class, rider.id()))
            .isZero();
        assertThat(mapper.readTree(get("/api/orders/" + o2, customer.token()).body()).has("delivery_pin")).isFalse();
    }
}

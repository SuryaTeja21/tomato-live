package com.tomato;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tomato.auth.UserService;
import java.math.BigDecimal;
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
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.test.annotation.DirtiesContext;

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
        "app.jwt-secret=integration-test-jwt-secret-minimum-32-chars",
        "app.webhook-secret=whsec_integration_test_secret",
        "app.eval-enabled=true"
    }
)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class OrderAndPaymentIntegrationTest {

    private static final String WEBHOOK_SECRET = "whsec_integration_test_secret";

    @LocalServerPort
    int port;

    @Autowired
    ObjectMapper mapper;

    @Autowired
    JdbcTemplate db;

    @Autowired
    UserService userService;

    @Autowired
    PasswordEncoder passwordEncoder;

    private final HttpClient http = HttpClient.newHttpClient();

    record Actors(
        UUID customer1Id, String customer1Token,
        UUID customer2Id, String customer2Token,
        UUID restaurant1Id, String restaurant1Token,
        UUID restaurant2Id, String restaurant2Token,
        UUID rider1Id, String rider1Token,
        UUID rider2Id, String rider2Token,
        String adminToken
    ) {}

    private Actors createActors() throws Exception {
        String body = """
            {"riders":2,"restaurants":2,"customers":2,"near":{"lat":12.9716,"lng":77.5946},"rider_capacity":2}
            """;
        var res = post("/api/eval/actors", null, body, Map.of());
        assertThat(res.statusCode()).isEqualTo(200);
        JsonNode json = mapper.readTree(res.body());

        UUID adminId = userService.create("ADMIN", "admin-" + UUID.randomUUID() + "@test.local",
            passwordEncoder.encode("adminpass123"), null, null, 0);
        String adminToken = userService.token(adminId, "ADMIN");

        return new Actors(
            UUID.fromString(json.get("customers").get(0).get("id").asText()),
            json.get("customers").get(0).get("token").asText(),
            UUID.fromString(json.get("customers").get(1).get("id").asText()),
            json.get("customers").get(1).get("token").asText(),
            UUID.fromString(json.get("restaurants").get(0).get("id").asText()),
            json.get("restaurants").get(0).get("token").asText(),
            UUID.fromString(json.get("restaurants").get(1).get("id").asText()),
            json.get("restaurants").get(1).get("token").asText(),
            UUID.fromString(json.get("riders").get(0).get("id").asText()),
            json.get("riders").get(0).get("token").asText(),
            UUID.fromString(json.get("riders").get(1).get("id").asText()),
            json.get("riders").get(1).get("token").asText(),
            adminToken
        );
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
    void idempotencySameAndDifferentBodiesAndParallelRequests() throws Exception {
        Actors a = createActors();
        String key1 = "idem-" + UUID.randomUUID();
        String orderBody1 = """
            {"restaurant_id":"%s","total":250.5,"items":[{"name":"Dosa","quantity":2,"price":125.25}]}
            """.formatted(a.restaurant1Id());

        // Missing Idempotency-Key -> 400
        var missingKey = post("/api/orders", a.customer1Token(), orderBody1, Map.of());
        assertThat(missingKey.statusCode()).isEqualTo(400);

        // Wrong role -> 403
        var riderCreate = post("/api/orders", a.rider1Token(), orderBody1, Map.of("Idempotency-Key", key1));
        assertThat(riderCreate.statusCode()).isEqualTo(403);

        // First create -> 201
        var created = post("/api/orders", a.customer1Token(), orderBody1, Map.of("Idempotency-Key", key1));
        assertThat(created.statusCode()).isEqualTo(201);
        JsonNode createdJson = mapper.readTree(created.body());
        String orderId = createdJson.get("id").asText();
        assertThat(createdJson.get("status").asText()).isEqualTo("PLACED");
        assertThat(createdJson.get("total").decimalValue()).isEqualByComparingTo("250.50");
        assertThat(createdJson.get("paid").asBoolean()).isFalse();

        // Same key, equivalent body (250.50 vs 250.5) -> returns same order
        String orderBodyEquivalent = """
            {"restaurant_id":"%s","total":250.50,"items":[{"name":"Dosa","quantity":2,"price":125.25}]}
            """.formatted(a.restaurant1Id());
        var replayed = post("/api/orders", a.customer1Token(), orderBodyEquivalent, Map.of("Idempotency-Key", key1));
        assertThat(replayed.statusCode()).isEqualTo(200);
        assertThat(mapper.readTree(replayed.body()).get("id").asText()).isEqualTo(orderId);

        // Same key, different body -> 409
        String differentBody = """
            {"restaurant_id":"%s","total":299.00}
            """.formatted(a.restaurant1Id());
        var conflict = post("/api/orders", a.customer1Token(), differentBody, Map.of("Idempotency-Key", key1));
        assertThat(conflict.statusCode()).isEqualTo(409);

        // Different customer using same key -> succeeds with a new order
        var otherCustomer = post("/api/orders", a.customer2Token(), orderBody1, Map.of("Idempotency-Key", key1));
        assertThat(otherCustomer.statusCode()).isEqualTo(201);
        assertThat(mapper.readTree(otherCustomer.body()).get("id").asText()).isNotEqualTo(orderId);

        // Parallel idempotent requests with same key and body
        String parallelKey = "parallel-" + UUID.randomUUID();
        String parallelBody = """
            {"restaurant_id":"%s","total":150.00}
            """.formatted(a.restaurant1Id());
        int threads = 16;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<HttpResponse<String>>> futures = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                ready.countDown();
                start.await();
                return post("/api/orders", a.customer1Token(), parallelBody, Map.of("Idempotency-Key", parallelKey));
            }));
        }
        ready.await();
        start.countDown();

        Set<String> returnedIds = new HashSet<>();
        int createdCount = 0;
        for (var f : futures) {
            var r = f.get(15, TimeUnit.SECONDS);
            assertThat(r.statusCode()).isIn(200, 201);
            if (r.statusCode() == 201) createdCount++;
            returnedIds.add(mapper.readTree(r.body()).get("id").asText());
        }
        pool.shutdown();
        assertThat(createdCount).isEqualTo(1);
        assertThat(returnedIds).hasSize(1);
        Integer dbCount = db.queryForObject(
            "SELECT count(*) FROM orders WHERE customer_id = ? AND idempotency_key = ?",
            Integer.class, a.customer1Id(), parallelKey);
        assertThat(dbCount).isEqualTo(1);

        // Parallel race with mixed bodies under same Idempotency-Key
        String raceKey = "race-" + UUID.randomUUID();
        ExecutorService racePool = Executors.newFixedThreadPool(8);
        CountDownLatch raceReady = new CountDownLatch(8);
        CountDownLatch raceStart = new CountDownLatch(1);
        List<Future<Integer>> raceStatuses = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            final BigDecimal total = (i % 2 == 0) ? new BigDecimal("100.00") : new BigDecimal("200.00");
            final String body = """
                {"restaurant_id":"%s","total":%s}
                """.formatted(a.restaurant1Id(), total);
            raceStatuses.add(racePool.submit(() -> {
                raceReady.countDown();
                raceStart.await();
                return post("/api/orders", a.customer1Token(), body, Map.of("Idempotency-Key", raceKey)).statusCode();
            }));
        }
        raceReady.await();
        raceStart.countDown();
        int okCount = 0;
        int conflictCount = 0;
        for (var f : raceStatuses) {
            int code = f.get(15, TimeUnit.SECONDS);
            if (code == 200 || code == 201) okCount++;
            else if (code == 409) conflictCount++;
        }
        racePool.shutdown();
        assertThat(okCount).isEqualTo(4);
        assertThat(conflictCount).isEqualTo(4);
    }

    @Test
    void orderLifecyclePermissionsAndConditionalUpdates() throws Exception {
        Actors a = createActors();
        String key = "flow-" + UUID.randomUUID();
        var createRes = post("/api/orders", a.customer1Token(),
            """
            {"restaurant_id":"%s","total":180.00}
            """.formatted(a.restaurant1Id()),
            Map.of("Idempotency-Key", key));
        assertThat(createRes.statusCode()).isEqualTo(201);
        UUID orderId = UUID.fromString(mapper.readTree(createRes.body()).get("id").asText());

        // GET /api/orders/:id authorization
        assertThat(get("/api/orders/" + orderId, a.customer1Token()).statusCode()).isEqualTo(200);
        assertThat(get("/api/orders/" + orderId, a.restaurant1Token()).statusCode()).isEqualTo(200);
        assertThat(get("/api/orders/" + orderId, a.adminToken()).statusCode()).isEqualTo(200);
        assertThat(get("/api/orders/" + orderId, a.customer2Token()).statusCode()).isEqualTo(403);
        assertThat(get("/api/orders/" + orderId, a.restaurant2Token()).statusCode()).isEqualTo(403);
        assertThat(get("/api/orders/" + orderId, a.rider1Token()).statusCode()).isEqualTo(403);
        assertThat(get("/api/orders/" + UUID.randomUUID(), a.adminToken()).statusCode()).isEqualTo(404);

        // Restaurant cannot accept unpaid order -> 409
        var acceptUnpaid = post("/api/orders/" + orderId + "/status", a.restaurant1Token(),
            """
            {"status":"ACCEPTED"}
            """, Map.of());
        assertThat(acceptUnpaid.statusCode()).isEqualTo(409);

        // Wrong restaurant or customer cannot accept -> 403
        assertThat(post("/api/orders/" + orderId + "/status", a.restaurant2Token(),
            """
            {"status":"ACCEPTED"}
            """, Map.of()).statusCode()).isEqualTo(403);
        assertThat(post("/api/orders/" + orderId + "/status", a.customer1Token(),
            """
            {"status":"ACCEPTED"}
            """, Map.of()).statusCode()).isEqualTo(403);

        // Pay order via webhook
        String webhookBody = """
            {"id":"evt_%s","type":"payment.succeeded","data":{"order_id":"%s","amount":180.0}}
            """.formatted(UUID.randomUUID(), orderId);
        var payRes = post("/api/payments/webhook", null, webhookBody,
            Map.of("X-Signature", signWebhook(Instant.now().getEpochSecond(), webhookBody)));
        assertThat(payRes.statusCode()).isEqualTo(200);

        // Illegal skip PLACED -> READY -> 409
        assertThat(post("/api/orders/" + orderId + "/status", a.restaurant1Token(),
            """
            {"status":"READY"}
            """, Map.of()).statusCode()).isEqualTo(409);

        // Legal: PLACED -> ACCEPTED -> READY
        var accepted = post("/api/orders/" + orderId + "/status", a.restaurant1Token(),
            """
            {"status":"ACCEPTED"}
            """, Map.of());
        assertThat(accepted.statusCode()).isEqualTo(200);
        assertThat(mapper.readTree(accepted.body()).get("status").asText()).isEqualTo("ACCEPTED");

        // Concurrent ACCEPTED -> READY vs ACCEPTED -> CANCELLED: strictly one succeeds
        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        Future<Integer> readyFuture = pool.submit(() -> {
            ready.countDown();
            start.await();
            return post("/api/orders/" + orderId + "/status", a.restaurant1Token(),
                """
                {"status":"READY"}
                """, Map.of()).statusCode();
        });
        Future<Integer> cancelFuture = pool.submit(() -> {
            ready.countDown();
            start.await();
            return post("/api/orders/" + orderId + "/status", a.customer1Token(),
                """
                {"status":"CANCELLED"}
                """, Map.of()).statusCode();
        });
        ready.await();
        start.countDown();
        int s1 = readyFuture.get(10, TimeUnit.SECONDS);
        int s2 = cancelFuture.get(10, TimeUnit.SECONDS);
        pool.shutdown();
        assertThat(List.of(s1, s2)).containsExactlyInAnyOrder(200, 409);

        // Create a second paid order and walk full happy path to DELIVERED
        var o2Res = post("/api/orders", a.customer1Token(),
            """
            {"restaurant_id":"%s","total":99.00}
            """.formatted(a.restaurant1Id()),
            Map.of("Idempotency-Key", "full-" + UUID.randomUUID()));
        UUID o2Id = UUID.fromString(mapper.readTree(o2Res.body()).get("id").asText());
        String w2 = """
            {"id":"evt_%s","type":"payment.succeeded","data":{"order_id":"%s","amount":99.00}}
            """.formatted(UUID.randomUUID(), o2Id);
        assertThat(post("/api/payments/webhook", null, w2,
            Map.of("X-Signature", signWebhook(Instant.now().getEpochSecond(), w2))).statusCode()).isEqualTo(200);
        assertThat(post("/api/orders/" + o2Id + "/status", a.restaurant1Token(),
            """
            {"status":"ACCEPTED"}
            """, Map.of()).statusCode()).isEqualTo(200);
        assertThat(post("/api/orders/" + o2Id + "/status", a.restaurant1Token(),
            """
            {"status":"READY"}
            """, Map.of()).statusCode()).isEqualTo(200);

        // Customer cannot cancel once READY -> 409
        assertThat(post("/api/orders/" + o2Id + "/status", a.customer1Token(),
            """
            {"status":"CANCELLED"}
            """, Map.of()).statusCode()).isEqualTo(409);

        // Simulate dispatch assigning rider1
        db.update("UPDATE orders SET rider_id = ? WHERE id = ?", a.rider1Id(), o2Id);
        assertThat(get("/api/orders/" + o2Id, a.rider1Token()).statusCode()).isEqualTo(200);
        assertThat(get("/api/orders/" + o2Id, a.rider2Token()).statusCode()).isEqualTo(403);

        // Wrong rider cannot pick up -> 403
        assertThat(post("/api/orders/" + o2Id + "/status", a.rider2Token(),
            """
            {"status":"PICKED_UP"}
            """, Map.of()).statusCode()).isEqualTo(403);
        // Rider cannot cancel -> 403
        assertThat(post("/api/orders/" + o2Id + "/status", a.rider1Token(),
            """
            {"status":"CANCELLED"}
            """, Map.of()).statusCode()).isEqualTo(403);

        // Assigned rider picks up and delivers using customer's one-time delivery PIN
        assertThat(post("/api/orders/" + o2Id + "/status", a.rider1Token(),
            """
            {"status":"PICKED_UP"}
            """, Map.of()).statusCode()).isEqualTo(200);
        // Restaurant cannot cancel once PICKED_UP -> 409
        assertThat(post("/api/orders/" + o2Id + "/status", a.restaurant1Token(),
            """
            {"status":"CANCELLED"}
            """, Map.of()).statusCode()).isEqualTo(409);
        String deliveryPin = mapper.readTree(get("/api/orders/" + o2Id, a.customer1Token()).body())
            .get("delivery_pin").asText();
        assertThat(post("/api/orders/" + o2Id + "/status", a.rider1Token(),
            """
            {"status":"DELIVERED","delivery_pin":"%s"}
            """.formatted(deliveryPin), Map.of()).statusCode()).isEqualTo(200);

        // Terminal state cannot be cancelled even by admin -> 409
        assertThat(post("/api/orders/" + o2Id + "/status", a.adminToken(),
            """
            {"status":"CANCELLED"}
            """, Map.of()).statusCode()).isEqualTo(409);
    }

    @Test
    void paymentWebhookVerificationAmountAndAtomicReplayProtection() throws Exception {
        Actors a = createActors();
        var orderRes = post("/api/orders", a.customer1Token(),
            """
            {"restaurant_id":"%s","total":320.50}
            """.formatted(a.restaurant1Id()),
            Map.of("Idempotency-Key", "pay-" + UUID.randomUUID()));
        assertThat(orderRes.statusCode()).isEqualTo(201);
        UUID orderId = UUID.fromString(mapper.readTree(orderRes.body()).get("id").asText());

        long now = Instant.now().getEpochSecond();
        String prettyRawBody = "{\n  \"id\": \"evt_bad_1\",\n  \"type\": \"payment.succeeded\",\n  \"data\": {\n    \"order_id\": \"" + orderId + "\",\n    \"amount\": 320.50\n  }\n}";

        // Missing signature -> 401
        assertThat(post("/api/payments/webhook", null, prettyRawBody, Map.of()).statusCode()).isEqualTo(401);

        // Invalid signature -> 401
        assertThat(post("/api/payments/webhook", null, prettyRawBody,
            Map.of("X-Signature", "t=" + now + ",v1=" + "0".repeat(64))).statusCode()).isEqualTo(401);

        // Expired timestamp (> 5 minutes old) -> 401
        long oldTs = now - 301;
        assertThat(post("/api/payments/webhook", null, prettyRawBody,
            Map.of("X-Signature", signWebhook(oldTs, prettyRawBody))).statusCode()).isEqualTo(401);

        // Future timestamp (> 5 minutes ahead) -> 401
        long futureTs = now + 301;
        assertThat(post("/api/payments/webhook", null, prettyRawBody,
            Map.of("X-Signature", signWebhook(futureTs, prettyRawBody))).statusCode()).isEqualTo(401);

        // Tampered raw body (different whitespace after signing) -> 401
        String compactBody = "{\"id\":\"evt_bad_1\",\"type\":\"payment.succeeded\",\"data\":{\"order_id\":\"" + orderId + "\",\"amount\":320.50}}";
        assertThat(post("/api/payments/webhook", null, compactBody,
            Map.of("X-Signature", signWebhook(now, prettyRawBody))).statusCode()).isEqualTo(401);

        // Wrong amount -> 400 and webhook_events must roll back (not recorded)
        String wrongAmtEventId = "evt_wrong_amt_" + UUID.randomUUID();
        String wrongAmtBody = """
            {"id":"%s","type":"payment.succeeded","data":{"order_id":"%s","amount":320.49}}
            """.formatted(wrongAmtEventId, orderId);
        assertThat(post("/api/payments/webhook", null, wrongAmtBody,
            Map.of("X-Signature", signWebhook(now, wrongAmtBody))).statusCode()).isEqualTo(400);
        assertThat(db.queryForObject("SELECT count(*) FROM webhook_events WHERE id = ?", Integer.class, wrongAmtEventId))
            .isZero();

        // Unknown order -> 404 and webhook_events rolled back
        String unknownOrderEventId = "evt_unknown_" + UUID.randomUUID();
        String unknownOrderBody = """
            {"id":"%s","type":"payment.succeeded","data":{"order_id":"%s","amount":320.50}}
            """.formatted(unknownOrderEventId, UUID.randomUUID());
        assertThat(post("/api/payments/webhook", null, unknownOrderBody,
            Map.of("X-Signature", signWebhook(now, unknownOrderBody))).statusCode()).isEqualTo(404);
        assertThat(db.queryForObject("SELECT count(*) FROM webhook_events WHERE id = ?", Integer.class, unknownOrderEventId))
            .isZero();

        // Valid webhook with exact raw formatting -> 200
        String validEventId = "evt_valid_" + UUID.randomUUID();
        String validRawBody = "{\n  \"id\": \"" + validEventId + "\",\n  \"type\": \"payment.succeeded\",\n  \"data\": {\n    \"order_id\": \"" + orderId + "\",\n    \"amount\": 320.5\n  }\n}";
        var validRes = post("/api/payments/webhook", null, validRawBody,
            Map.of("X-Signature", signWebhook(now, validRawBody)));
        assertThat(validRes.statusCode()).isEqualTo(200);

        JsonNode orderAfterPay = mapper.readTree(get("/api/orders/" + orderId, a.customer1Token()).body());
        assertThat(orderAfterPay.get("paid").asBoolean()).isTrue();
        assertThat(orderAfterPay.get("paid_at").isNull()).isFalse();
        assertThat(db.queryForObject("SELECT count(*) FROM webhook_events WHERE id = ?", Integer.class, validEventId))
            .isEqualTo(1);

        // Replay same event id -> 409
        var replayRes = post("/api/payments/webhook", null, validRawBody,
            Map.of("X-Signature", signWebhook(Instant.now().getEpochSecond(), validRawBody)));
        assertThat(replayRes.statusCode()).isEqualTo(409);

        // New event id for already-paid order -> 409 and rolled back
        String secondEvtId = "evt_second_" + UUID.randomUUID();
        String secondBody = """
            {"id":"%s","type":"payment.succeeded","data":{"order_id":"%s","amount":320.50}}
            """.formatted(secondEvtId, orderId);
        assertThat(post("/api/payments/webhook", null, secondBody,
            Map.of("X-Signature", signWebhook(Instant.now().getEpochSecond(), secondBody))).statusCode()).isEqualTo(409);
        assertThat(db.queryForObject("SELECT count(*) FROM webhook_events WHERE id = ?", Integer.class, secondEvtId))
            .isZero();

        // Parallel duplicate webhook replay on a fresh order
        var o2Res = post("/api/orders", a.customer1Token(),
            """
            {"restaurant_id":"%s","total":55.00}
            """.formatted(a.restaurant1Id()),
            Map.of("Idempotency-Key", "pay-par-" + UUID.randomUUID()));
        UUID o2Id = UUID.fromString(mapper.readTree(o2Res.body()).get("id").asText());
        String parEvtId = "evt_par_" + UUID.randomUUID();
        String parBody = """
            {"id":"%s","type":"payment.succeeded","data":{"order_id":"%s","amount":55.00}}
            """.formatted(parEvtId, o2Id);
        String parSig = signWebhook(Instant.now().getEpochSecond(), parBody);

        ExecutorService pool = Executors.newFixedThreadPool(8);
        CountDownLatch ready = new CountDownLatch(8);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Integer>> results = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            results.add(pool.submit(() -> {
                ready.countDown();
                start.await();
                return post("/api/payments/webhook", null, parBody, Map.of("X-Signature", parSig)).statusCode();
            }));
        }
        ready.await();
        start.countDown();
        int ok = 0;
        int dup = 0;
        for (var f : results) {
            int code = f.get(15, TimeUnit.SECONDS);
            if (code == 200) ok++;
            else if (code == 409) dup++;
        }
        pool.shutdown();
        assertThat(ok).isEqualTo(1);
        assertThat(dup).isEqualTo(7);
    }

    @Test
    void edgeCasesValidationAndOpenApiDocs() throws Exception {
        Actors a = createActors();

        // Unknown restaurant -> 404; customer id as restaurant -> 400
        assertThat(post("/api/orders", a.customer1Token(),
            """
            {"restaurant_id":"%s","total":50.00}
            """.formatted(UUID.randomUUID()),
            Map.of("Idempotency-Key", "nf-" + UUID.randomUUID())).statusCode()).isEqualTo(404);

        assertThat(post("/api/orders", a.customer1Token(),
            """
            {"restaurant_id":"%s","total":50.00}
            """.formatted(a.customer2Id()),
            Map.of("Idempotency-Key", "wr-" + UUID.randomUUID())).statusCode()).isEqualTo(400);

        // More than 2 decimal places -> 400
        assertThat(post("/api/orders", a.customer1Token(),
            """
            {"restaurant_id":"%s","total":50.123}
            """.formatted(a.restaurant1Id()),
            Map.of("Idempotency-Key", "scale-" + UUID.randomUUID())).statusCode()).isEqualTo(400);

        // Unsupported webhook event type -> 400
        String badTypeBody = """
            {"id":"evt_badtype_%s","type":"payment.failed","data":{"order_id":"%s","amount":50.00}}
            """.formatted(UUID.randomUUID(), UUID.randomUUID());
        assertThat(post("/api/payments/webhook", null, badTypeBody,
            Map.of("X-Signature", signWebhook(Instant.now().getEpochSecond(), badTypeBody))).statusCode())
            .isEqualTo(400);

        // Root redirect & public health check
        var health = get("/health", null);
        assertThat(health.statusCode()).isEqualTo(200);
        assertThat(mapper.readTree(health.body()).get("status").asText()).isEqualTo("ok");
        var root = get("/", null);
        assertThat(root.statusCode()).isEqualTo(302);
        assertThat(root.headers().firstValue("Location")).contains("/docs");

        // OpenAPI /v3/api-docs works and exposes Step 2 paths
        var docs = get("/v3/api-docs", null);
        assertThat(docs.statusCode()).isEqualTo(200);
        JsonNode apiJson = mapper.readTree(docs.body());
        assertThat(apiJson.get("paths").has("/api/orders")).isTrue();
        assertThat(apiJson.get("paths").has("/api/orders/{id}")).isTrue();
        assertThat(apiJson.get("paths").has("/api/orders/{id}/status")).isTrue();
        assertThat(apiJson.get("paths").has("/api/payments/webhook")).isTrue();
    }

    @Test
    void requestFlexibilityComputedTotalAliasesAndCaseInsensitiveStatus() throws Exception {
        Actors a = createActors();

        // Reject when neither total nor items is supplied, or empty items without total
        assertThat(post("/api/orders", a.customer1Token(),
            "{\"restaurant_id\":\"" + a.restaurant1Id() + "\"}",
            Map.of("Idempotency-Key", "notot-" + UUID.randomUUID())).statusCode()).isEqualTo(400);
        assertThat(post("/api/orders", a.customer1Token(),
            "{\"restaurant_id\":\"" + a.restaurant1Id() + "\",\"items\":[]}",
            Map.of("Idempotency-Key", "emptyit-" + UUID.randomUUID())).statusCode()).isEqualTo(400);

        // Compute total with BigDecimal from items + accept camelCase & item aliases + idempotency
        String idem = "flex-" + UUID.randomUUID();
        String itemsBody = """
            {
              "restaurantId": "%s",
              "deliveryLat": 12.9800,
              "deliveryLng": 77.6100,
              "items": [
                {"title": "Masala Dosa", "qty": 2, "unit_price": 75.25},
                {"name": "Filter Coffee", "quantity": 1, "price": 49.50}
              ]
            }
            """.formatted(a.restaurant1Id());
        var createdRes = post("/api/orders", a.customer1Token(), itemsBody, Map.of("Idempotency-Key", idem));
        assertThat(createdRes.statusCode()).isEqualTo(201);
        JsonNode created = mapper.readTree(createdRes.body());
        UUID orderId = UUID.fromString(created.get("id").asText());
        assertThat(created.get("total").decimalValue()).isEqualByComparingTo("200.00");
        assertThat(created.get("delivery_lat").asDouble()).isEqualTo(12.9800);
        assertThat(created.get("delivery_lng").asDouble()).isEqualTo(77.6100);

        // Same key & body -> 200 same order; different quantity -> 409
        var replay = post("/api/orders", a.customer1Token(), itemsBody, Map.of("Idempotency-Key", idem));
        assertThat(replay.statusCode()).isEqualTo(200);
        assertThat(mapper.readTree(replay.body()).get("id").asText()).isEqualTo(orderId.toString());

        String diffBody = itemsBody.replace("\"qty\": 2", "\"qty\": 3");
        assertThat(post("/api/orders", a.customer1Token(), diffBody, Map.of("Idempotency-Key", idem)).statusCode())
            .isEqualTo(409);

        // Pay order, then transition with lowercase status
        String wh = """
            {"id":"evt_flex_%s","type":"payment.succeeded","data":{"order_id":"%s","amount":200.00}}
            """.formatted(UUID.randomUUID(), orderId);
        assertThat(post("/api/payments/webhook", null, wh,
            Map.of("X-Signature", signWebhook(Instant.now().getEpochSecond(), wh))).statusCode()).isEqualTo(200);

        var acc = post("/api/orders/" + orderId + "/status", a.restaurant1Token(),
            "{\"status\":\"accepted\"}", Map.of());
        assertThat(acc.statusCode()).isEqualTo(200);
        assertThat(mapper.readTree(acc.body()).get("status").asText()).isEqualTo("ACCEPTED");

        // Rider location aliases (latitude/longitude & lat/lon) + eval riderCapacity alias & max 10 limit preserved
        var evalOk = post("/api/eval/actors", null,
            "{\"riders\":1,\"restaurants\":0,\"customers\":0,\"near\":{\"lat\":12.97,\"lng\":77.59},\"riderCapacity\":3}",
            Map.of());
        assertThat(evalOk.statusCode()).isEqualTo(200);
        JsonNode riderJson = mapper.readTree(evalOk.body()).get("riders").get(0);
        assertThat(riderJson.get("capacity").asInt()).isEqualTo(3);

        assertThat(post("/api/eval/actors", null,
            "{\"riders\":1,\"near\":{\"lat\":12.97,\"lng\":77.59},\"rider_capacity\":20}",
            Map.of()).statusCode()).isEqualTo(400);

        String rId = riderJson.get("id").asText();
        String rTok = riderJson.get("token").asText();
        assertThat(post("/api/riders/" + rId + "/location", rTok,
            "{\"latitude\":12.9716,\"longitude\":77.5946}", Map.of()).statusCode()).isEqualTo(200);
        assertThat(post("/api/riders/" + rId + "/location", rTok,
            "{\"lat\":12.9720,\"lon\":77.5950}", Map.of()).statusCode()).isEqualTo(200);
    }
}

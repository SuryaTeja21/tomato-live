package com.tomato;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tomato.auth.UserService;
import com.tomato.dispatch.DispatchService;
import com.tomato.dispatch.SurgeCalculator;
import com.tomato.dispatch.SurgeCalculator.PrioritizedOrder;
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
        "app.webhook-secret=whsec_bonus_test_secret",
        "app.eval-enabled=true",
        "app.dispatch.offer-ttl-ms=1500",
        "app.dispatch.offline-after-ms=5000",
        "app.dispatch.expiry-sweep-ms=250",
        "app.dispatch.recovery-sweep-ms=400",
        "app.dispatch.retry-cooldown-ms=1500",
        "app.dispatch.radius-km=15.0",
        "app.dispatch.batch-enabled=true",
        "app.dispatch.batch-max-delivery-km=1.0",
        "app.dispatch.surge-radius-km=3.0",
        "app.dispatch.surge-threshold-ratio=1.0",
        "app.dispatch.surge-slope=0.5",
        "app.dispatch.surge-max-multiplier=3.0",
        "app.dispatch.surge-age-boost-per-sec=0.005",
        "app.dispatch.surge-rider-penalty-km=1.5"
    }
)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class RouteBatchingAndSurgeIntegrationTest {

    private static final String WEBHOOK_SECRET = "whsec_bonus_test_secret";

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

    @Autowired
    DispatchService dispatchService;

    @Autowired
    SurgeCalculator surgeCalculator;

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
        db.update("UPDATE dispatch_batches SET status = 'CANCELLED' WHERE status = 'PENDING'");
    }

    record Actor(UUID id, String token) {}

    private Actor createActor(String role, double lat, double lng, int capacity) {
        UUID id = userService.create(role, null, null, lat, lng, capacity);
        if ("RIDER".equals(role)) createdRiders.add(id);
        return new Actor(id, userService.token(id, role));
    }

    private Actor createAdmin() {
        UUID id = userService.create("ADMIN", "admin-" + UUID.randomUUID() + "@bonus.local",
            passwordEncoder.encode("adminpass123"), null, null, 0);
        return new Actor(id, userService.token(id, "ADMIN"));
    }

    private UUID createPaidAcceptedOrder(Actor customer, Actor restaurant, double total, double destLat, double destLng)
            throws Exception {
        String body = """
            {"restaurant_id":"%s","total":%.2f,"delivery_lat":%.6f,"delivery_lng":%.6f}
            """.formatted(restaurant.id(), total, destLat, destLng);
        var cr = post("/api/orders", customer.token(), body, Map.of("Idempotency-Key", "b-" + UUID.randomUUID()));
        assertThat(cr.statusCode()).isEqualTo(201);
        UUID orderId = UUID.fromString(mapper.readTree(cr.body()).get("id").asText());
        createdOrders.add(orderId);

        String whBody = """
            {"id":"evt_%s","type":"payment.succeeded","data":{"order_id":"%s","amount":%.2f}}
            """.formatted(UUID.randomUUID(), orderId, total);
        var wh = post("/api/payments/webhook", null, whBody,
            Map.of("X-Signature", signWebhook(Instant.now().getEpochSecond(), whBody)));
        assertThat(wh.statusCode()).isEqualTo(200);

        var ac = post("/api/orders/" + orderId + "/status", restaurant.token(), "{\"status\":\"ACCEPTED\"}", Map.of());
        assertThat(ac.statusCode()).isEqualTo(200);
        return orderId;
    }

    private UUID createPaidAcceptedAndReadyOrder(
            Actor customer, Actor restaurant, double total, double destLat, double destLng) throws Exception {
        UUID orderId = createPaidAcceptedOrder(customer, restaurant, total, destLat, destLng);
        var rd = post("/api/orders/" + orderId + "/status", restaurant.token(), "{\"status\":\"READY\"}", Map.of());
        assertThat(rd.statusCode()).isEqualTo(200);
        return orderId;
    }

    private void markReadyViaHttp(Actor restaurant, UUID orderId) throws Exception {
        var rd = post("/api/orders/" + orderId + "/status", restaurant.token(), "{\"status\":\"READY\"}", Map.of());
        assertThat(rd.statusCode()).isEqualTo(200);
    }

    private void ping(Actor rider, double lat, double lng) throws Exception {
        var res = post("/api/riders/" + rider.id() + "/location", rider.token(),
            "{\"lat\":" + lat + ",\"lng\":" + lng + "}", Map.of());
        assertThat(res.statusCode()).isEqualTo(200);
    }

    private List<JsonNode> waitForOffers(Actor rider, int exactOrMinCount, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            var res = get("/api/riders/" + rider.id() + "/offers", rider.token());
            assertThat(res.statusCode()).isEqualTo(200);
            JsonNode arr = mapper.readTree(res.body()).get("offers");
            if (arr != null && arr.size() >= exactOrMinCount) {
                List<JsonNode> out = new ArrayList<>();
                arr.forEach(out::add);
                return out;
            }
            Thread.sleep(40);
        }
        String diagOffers = db.queryForList("SELECT id, order_id, status, expires_at, batch_id FROM offers WHERE rider_id = ?", rider.id()).toString();
        String diagRider = db.queryForMap("SELECT capacity, active_orders FROM riders WHERE user_id = ?", rider.id()).toString();
        String diagReady = db.queryForList("SELECT id, status, rider_id FROM orders WHERE status = 'READY'").toString();
        throw new AssertionError("Timed out waiting for " + exactOrMinCount + " offers on rider " + rider.id()
            + " | rider=" + diagRider + " | riderOffers=" + diagOffers + " | readyOrders=" + diagReady);
    }

    private List<JsonNode> getOffers(Actor rider) throws Exception {
        var res = get("/api/riders/" + rider.id() + "/offers", rider.token());
        assertThat(res.statusCode()).isEqualTo(200);
        List<JsonNode> out = new ArrayList<>();
        mapper.readTree(res.body()).get("offers").forEach(out::add);
        return out;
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

    @Test
    void twoNearbyReadyOrdersAssignedAsDurableBatchAndReconsideredWhenSecondArrives() throws Exception {
        double restLat = 14.5000, restLng = 74.5000;
        Actor c1 = createActor("CUSTOMER", restLat + 0.002, restLng, 0);
        Actor c2 = createActor("CUSTOMER", restLat + 0.004, restLng, 0); // ~0.22 km from c1 (within 1 km)
        Actor restaurant = createActor("RESTAURANT", restLat, restLng, 0);
        Actor rider = createActor("RIDER", restLat, restLng, 2);

        // No rider online yet -> order1 waits eligible READY unassigned with no active offer
        UUID order1 = createPaidAcceptedAndReadyOrder(c1, restaurant, 150.00, restLat + 0.002, restLng);
        // Bring order2 to ACCEPTED before rider joins so batch pairing happens on order2->READY reconsideration
        UUID order2 = createPaidAcceptedOrder(c2, restaurant, 180.00, restLat + 0.004, restLng);

        ping(rider, restLat + 0.001, restLng);
        // Wait briefly for order1 or trigger order2 becoming READY together — test explicitly reconsidering waiting READY orders:
        // Put order1 fresh without active offer right before order2 transitions READY:
        db.update("UPDATE offers SET status = 'EXPIRED' WHERE order_id = ? AND status = 'PENDING'", order1);
        markReadyViaHttp(restaurant, order2);

        List<JsonNode> offers = waitForOffers(rider, 2, 5000);
        assertThat(offers).hasSize(2);
        Set<String> offeredOrderIds = new HashSet<>();
        for (JsonNode off : offers) {
            List<String> keys = new ArrayList<>();
            off.fieldNames().forEachRemaining(keys::add);
            assertThat(keys).containsExactlyInAnyOrder("offer_id", "order_id");
            offeredOrderIds.add(off.get("order_id").asText());
        }
        assertThat(offeredOrderIds).containsExactlyInAnyOrder(order1.toString(), order2.toString());

        UUID batch1 = db.queryForObject(
            "SELECT batch_id FROM offers WHERE order_id = ? AND status = 'PENDING'", UUID.class, order1);
        UUID batch2 = db.queryForObject(
            "SELECT batch_id FROM offers WHERE order_id = ? AND status = 'PENDING'", UUID.class, order2);
        assertThat(batch1).isNotNull().isEqualTo(batch2);
        assertThat(db.queryForObject("SELECT status FROM dispatch_batches WHERE id = ?", String.class, batch1))
            .isEqualTo("PENDING");
    }

    @Test
    void ordersOutsideBatchingRadiusRemainSeparate() throws Exception {
        double restLat = 15.2000, restLng = 76.2000;
        Actor c1 = createActor("CUSTOMER", restLat + 0.001, restLng, 0);
        Actor c2 = createActor("CUSTOMER", restLat + 0.030, restLng, 0); // ~3.2 km separation (> 1 km batch limit)
        Actor restaurant = createActor("RESTAURANT", restLat, restLng, 0);
        Actor rider = createActor("RIDER", restLat, restLng, 2);

        UUID order1 = createPaidAcceptedOrder(c1, restaurant, 120.00, restLat + 0.001, restLng);
        UUID order2 = createPaidAcceptedOrder(c2, restaurant, 130.00, restLat + 0.030, restLng);

        ping(rider, restLat, restLng);
        // Set both READY while rider pings so dispatch inspects both together
        db.update("UPDATE orders SET status = 'READY', ready_at = now() - interval '3 seconds' WHERE id IN (?, ?)", order1, order2);
        dispatchService.markReadyWorkPending();
        dispatchService.enqueueReadyOrder(order1);
        dispatchService.enqueueReadyOrder(order2);

        List<JsonNode> offers = waitForOffers(rider, 2, 5000);
        assertThat(offers).hasSize(2);
        assertThat(db.queryForObject(
            "SELECT count(*) FROM offers WHERE order_id IN (?, ?) AND batch_id IS NOT NULL",
            Integer.class, order1, order2)).isZero();
    }

    @Test
    void riderWithoutTwoFreeSlotsDoesNotReceiveTwoOrderBatch() throws Exception {
        double restLat = 16.4000, restLng = 78.4000;
        Actor c1 = createActor("CUSTOMER", restLat + 0.002, restLng, 0);
        Actor c2 = createActor("CUSTOMER", restLat + 0.003, restLng, 0);
        Actor restaurant = createActor("RESTAURANT", restLat, restLng, 0);

        // Case A: capacity=1 rider must only ever get 1 single non-batched offer
        Actor singleCapRider = createActor("RIDER", restLat, restLng, 1);
        ping(singleCapRider, restLat, restLng);

        UUID o1 = createPaidAcceptedOrder(c1, restaurant, 100.00, restLat + 0.002, restLng);
        UUID o2 = createPaidAcceptedOrder(c2, restaurant, 110.00, restLat + 0.003, restLng);
        db.update("UPDATE orders SET status = 'READY', ready_at = now() - interval '3 seconds' WHERE id IN (?, ?)", o1, o2);
        dispatchService.markReadyWorkPending();
        dispatchService.enqueueReadyOrder(o1);
        dispatchService.enqueueReadyOrder(o2);

        List<JsonNode> offersCap1 = waitForOffers(singleCapRider, 1, 5000);
        assertThat(offersCap1).hasSize(1);
        assertThat(db.queryForObject("SELECT count(*) FROM offers WHERE order_id IN (?, ?) AND batch_id IS NOT NULL",
            Integer.class, o1, o2)).isZero();
        assertThat(db.queryForObject("SELECT count(*) FROM offers WHERE rider_id = ? AND status = 'PENDING'",
            Integer.class, singleCapRider.id())).isEqualTo(1);

        // Cleanup Case A offers
        db.update("UPDATE offers SET status = 'CANCELLED' WHERE order_id IN (?, ?)", o1, o2);
        db.update("UPDATE orders SET status = 'CANCELLED' WHERE id IN (?, ?)", o1, o2);
        redis.opsForGeo().remove(RiderLocationService.GEO_KEY, singleCapRider.id().toString());
        redis.opsForZSet().remove(RiderLocationService.LAST_SEEN_KEY, singleCapRider.id().toString());

        // Case B: capacity=2 rider who already has 1 active order (1 free slot left) must not receive a 2-order batch
        Actor nearOneSlotRider = createActor("RIDER", restLat, restLng, 2);
        UUID activeOrd = createPaidAcceptedAndReadyOrder(c1, restaurant, 90.00, restLat + 0.002, restLng);
        ping(nearOneSlotRider, restLat + 0.0005, restLng);
        UUID activeOfferId = UUID.fromString(waitForOffers(nearOneSlotRider, 1, 5000).get(0).get("offer_id").asText());
        assertThat(post("/api/riders/" + nearOneSlotRider.id() + "/offers/" + activeOfferId + "/accept",
            nearOneSlotRider.token(), "", Map.of()).statusCode()).isEqualTo(200);
        assertThat(db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?",
            Integer.class, nearOneSlotRider.id())).isEqualTo(1);

        Actor twoSlotRider = createActor("RIDER", restLat, restLng, 2);
        ping(twoSlotRider, restLat + 0.005, restLng);

        UUID o3 = createPaidAcceptedOrder(c1, restaurant, 140.00, restLat + 0.002, restLng);
        UUID o4 = createPaidAcceptedOrder(c2, restaurant, 145.00, restLat + 0.003, restLng);
        db.update("UPDATE orders SET status = 'READY', ready_at = now() - interval '3 seconds' WHERE id IN (?, ?)", o3, o4);
        dispatchService.markReadyWorkPending();
        dispatchService.enqueueReadyOrder(o3);
        dispatchService.enqueueReadyOrder(o4);

        List<JsonNode> batchOnTwoSlot = waitForOffers(twoSlotRider, 2, 5000);
        assertThat(batchOnTwoSlot).hasSize(2);
        assertThat(getOffers(nearOneSlotRider)).isEmpty();
        assertThat(db.queryForObject("SELECT count(*) FROM offers WHERE order_id IN (?, ?) AND batch_id IS NOT NULL",
            Integer.class, o3, o4)).isEqualTo(2);
    }

    @Test
    void acceptingEitherOfferAtomicallyAcceptsEntireBatchAndUpdatesCapacityOnce() throws Exception {
        double restLat = 17.3850, restLng = 78.4867;
        Actor c1 = createActor("CUSTOMER", restLat + 0.001, restLng, 0);
        Actor c2 = createActor("CUSTOMER", restLat + 0.002, restLng, 0);
        Actor restaurant = createActor("RESTAURANT", restLat, restLng, 0);
        Actor rider = createActor("RIDER", restLat, restLng, 2);
        ping(rider, restLat, restLng);

        UUID o1 = createPaidAcceptedOrder(c1, restaurant, 200.00, restLat + 0.001, restLng);
        UUID o2 = createPaidAcceptedOrder(c2, restaurant, 210.00, restLat + 0.002, restLng);
        db.update("UPDATE orders SET status = 'READY', ready_at = now() - interval '3 seconds' WHERE id IN (?, ?)", o1, o2);
        dispatchService.markReadyWorkPending();
        dispatchService.enqueueReadyOrder(o1);
        dispatchService.enqueueReadyOrder(o2);

        List<JsonNode> offers = waitForOffers(rider, 2, 5000);
        UUID secondOfferId = UUID.fromString(offers.get(1).get("offer_id").asText());
        UUID firstOfferId = UUID.fromString(offers.get(0).get("offer_id").asText());

        // Accept ONLY the second offer in the pair -> BOTH orders must atomically be assigned & accepted!
        var acceptRes = post("/api/riders/" + rider.id() + "/offers/" + secondOfferId + "/accept",
            rider.token(), "", Map.of());
        assertThat(acceptRes.statusCode()).isEqualTo(200);
        JsonNode acceptJson = mapper.readTree(acceptRes.body());
        assertThat(acceptJson.get("status").asText()).isEqualTo("ACCEPTED");
        assertThat(acceptJson.get("order_ids").size()).isEqualTo(2);

        assertThat(db.queryForObject("SELECT rider_id FROM orders WHERE id = ?", UUID.class, o1)).isEqualTo(rider.id());
        assertThat(db.queryForObject("SELECT rider_id FROM orders WHERE id = ?", UUID.class, o2)).isEqualTo(rider.id());
        assertThat(db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?", Integer.class, rider.id()))
            .isEqualTo(2);
        assertThat(db.queryForObject("SELECT status FROM offers WHERE id = ?", String.class, firstOfferId))
            .isEqualTo("ACCEPTED");
        assertThat(db.queryForObject("SELECT status FROM offers WHERE id = ?", String.class, secondOfferId))
            .isEqualTo("ACCEPTED");

        // GET /offers immediately shows no remaining PENDING offers
        assertThat(getOffers(rider)).isEmpty();

        // Standard simulator flow calling accept on the cached firstOfferId succeeds once without double-charging capacity
        var siblingConfirm = post("/api/riders/" + rider.id() + "/offers/" + firstOfferId + "/accept",
            rider.token(), "", Map.of());
        assertThat(siblingConfirm.statusCode()).isEqualTo(200);
        assertThat(db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?", Integer.class, rider.id()))
            .isEqualTo(2);

        // Repeat accept on either offer is rejected 409
        assertThat(post("/api/riders/" + rider.id() + "/offers/" + secondOfferId + "/accept",
            rider.token(), "", Map.of()).statusCode()).isEqualTo(409);
        assertThat(post("/api/riders/" + rider.id() + "/offers/" + firstOfferId + "/accept",
            rider.token(), "", Map.of()).statusCode()).isEqualTo(409);

        // Order GET keeps required fields + batch_id
        JsonNode getOrderJson = mapper.readTree(get("/api/orders/" + o1, c1.token()).body());
        assertThat(getOrderJson.get("id").asText()).isEqualTo(o1.toString());
        assertThat(getOrderJson.get("status").asText()).isEqualTo("READY");
        assertThat(getOrderJson.has("batch_id")).isTrue();

        // Deliver both -> active_orders returns to 0
        for (UUID oid : List.of(o1, o2)) {
            assertThat(post("/api/orders/" + oid + "/status", rider.token(), "{\"status\":\"PICKED_UP\"}", Map.of())
                .statusCode()).isEqualTo(200);
            String custToken = oid.equals(o1) ? c1.token() : c2.token();
            String pin = mapper.readTree(get("/api/orders/" + oid, custToken).body()).get("delivery_pin").asText();
            assertThat(post("/api/orders/" + oid + "/status", rider.token(),
                "{\"status\":\"DELIVERED\",\"delivery_pin\":\"" + pin + "\"}", Map.of())
                .statusCode()).isEqualTo(200);
        }
        assertThat(db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?", Integer.class, rider.id()))
            .isZero();
    }

    @Test
    void batchExpiryCancellationAndRecoveryLeaveNoPartialBatchOrCapacityLeak() throws Exception {
        double restLat = 18.5204, restLng = 73.8567;
        Actor c1 = createActor("CUSTOMER", restLat + 0.001, restLng, 0);
        Actor c2 = createActor("CUSTOMER", restLat + 0.002, restLng, 0);
        Actor restaurant = createActor("RESTAURANT", restLat, restLng, 0);
        Actor admin = createAdmin();
        Actor rider1 = createActor("RIDER", restLat, restLng, 2);
        Actor rider2 = createActor("RIDER", restLat, restLng, 2);

        ping(rider1, restLat, restLng);
        ping(rider2, restLat + 0.02, restLng + 0.02);

        UUID o1 = createPaidAcceptedOrder(c1, restaurant, 120.00, restLat + 0.001, restLng);
        UUID o2 = createPaidAcceptedOrder(c2, restaurant, 125.00, restLat + 0.002, restLng);
        db.update("UPDATE orders SET status = 'READY', ready_at = now() - interval '3 seconds' WHERE id IN (?, ?)", o1, o2);
        dispatchService.markReadyWorkPending();
        dispatchService.enqueueReadyOrder(o1);
        dispatchService.enqueueReadyOrder(o2);

        List<JsonNode> r1Offers = waitForOffers(rider1, 2, 5000);
        UUID r1Off1 = UUID.fromString(r1Offers.get(0).get("offer_id").asText());
        UUID r1Off2 = UUID.fromString(r1Offers.get(1).get("offer_id").asText());
        UUID batchId = db.queryForObject("SELECT batch_id FROM offers WHERE id = ?", UUID.class, r1Off1);

        // 1. Half-expired batch: expire ONLY offer1 timestamp -> accept on offer2 MUST reject whole batch cleanly!
        db.update("UPDATE offers SET expires_at = now() - interval '2 seconds' WHERE id = ?", r1Off1);
        db.update("UPDATE offers SET expires_at = now() + interval '20 seconds' WHERE id = ?", r1Off2);
        assertThat(post("/api/riders/" + rider1.id() + "/offers/" + r1Off2 + "/accept",
            rider1.token(), "", Map.of()).statusCode()).isEqualTo(409);
        assertThat(db.queryForObject("SELECT rider_id FROM orders WHERE id = ?", UUID.class, o1)).isNull();
        assertThat(db.queryForObject("SELECT rider_id FROM orders WHERE id = ?", UUID.class, o2)).isNull();
        assertThat(db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?", Integer.class, rider1.id()))
            .isZero();

        // Sweep expires BOTH offers in the batch & transitions batch -> EXPIRED -> re-offers cleanly to rider2!
        dispatchService.expirePendingOffers();
        assertThat(db.queryForObject("SELECT status FROM offers WHERE id = ?", String.class, r1Off1)).isEqualTo("EXPIRED");
        assertThat(db.queryForObject("SELECT status FROM offers WHERE id = ?", String.class, r1Off2)).isEqualTo("EXPIRED");
        assertThat(db.queryForObject("SELECT status FROM dispatch_batches WHERE id = ?", String.class, batchId))
            .isEqualTo("EXPIRED");

        List<JsonNode> r2Offers = waitForOffers(rider2, 2, 5000);
        UUID r2Off1 = UUID.fromString(r2Offers.get(0).get("offer_id").asText());
        UUID r2Off2 = UUID.fromString(r2Offers.get(1).get("offer_id").asText());
        UUID batch2Id = db.queryForObject("SELECT batch_id FROM offers WHERE id = ?", UUID.class, r2Off1);
        assertThat(batch2Id).isNotNull().isNotEqualTo(batchId);

        // 2. Pre-accept cancellation of o1 cancels entire PENDING batch AND frees o2 for immediate redispatch!
        assertThat(post("/api/orders/" + o1 + "/status", restaurant.token(),
            "{\"status\":\"CANCELLED\",\"reason\":\"Item out\"}", Map.of()).statusCode()).isEqualTo(200);
        assertThat(db.queryForObject("SELECT status FROM offers WHERE id = ?", String.class, r2Off1)).isEqualTo("CANCELLED");
        assertThat(db.queryForObject("SELECT status FROM offers WHERE id = ?", String.class, r2Off2)).isEqualTo("CANCELLED");
        assertThat(db.queryForObject("SELECT status FROM dispatch_batches WHERE id = ?", String.class, batch2Id))
            .isEqualTo("CANCELLED");
        assertThat(post("/api/riders/" + rider2.id() + "/offers/" + r2Off2 + "/accept",
            rider2.token(), "", Map.of()).statusCode()).isEqualTo(409);

        // Surviving o2 immediately gets offered as a single offer without waiting 30s
        long singleDeadline = System.currentTimeMillis() + 5000;
        UUID singleOfferForO2 = null;
        while (System.currentTimeMillis() < singleDeadline) {
            for (Actor candidate : List.of(rider2, rider1)) {
                for (JsonNode off : getOffers(candidate)) {
                    if (off.get("order_id").asText().equals(o2.toString())) {
                        singleOfferForO2 = UUID.fromString(off.get("offer_id").asText());
                        assertThat(post("/api/riders/" + candidate.id() + "/offers/" + singleOfferForO2 + "/accept",
                            candidate.token(), "", Map.of()).statusCode()).isEqualTo(200);
                        assertThat(post("/api/orders/" + o2 + "/status", candidate.token(),
                            "{\"status\":\"PICKED_UP\"}", Map.of()).statusCode()).isEqualTo(200);
                        assertThat(post("/api/orders/" + o2 + "/status", admin.token(),
                            "{\"status\":\"CANCELLED\",\"reason\":\"Ops cleanup\"}", Map.of()).statusCode()).isEqualTo(200);
                        assertThat(db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?",
                            Integer.class, candidate.id())).isZero();
                        return;
                    }
                }
            }
            Thread.sleep(50);
        }
        throw new AssertionError("Surviving order o2 was never re-offered after pre-accept batch cancel");
    }

    @Test
    void parallelBatchAcceptAndBurstRacesPreserveZeroDoubleAssignmentAndCapacity() throws Exception {
        double restLat = 21.1458, restLng = 79.0882;
        Actor customer = createActor("CUSTOMER", restLat + 0.001, restLng, 0);
        Actor restaurant = createActor("RESTAURANT", restLat, restLng, 0);
        Actor rider = createActor("RIDER", restLat, restLng, 2);
        ping(rider, restLat, restLng);

        // 1. Concurrent accept race across BOTH offers of the SAME batch + repeat accept threads
        UUID o1 = createPaidAcceptedOrder(customer, restaurant, 100.00, restLat + 0.001, restLng);
        UUID o2 = createPaidAcceptedOrder(customer, restaurant, 105.00, restLat + 0.002, restLng);
        db.update("UPDATE orders SET status = 'READY', ready_at = now() - interval '3 seconds' WHERE id IN (?, ?)", o1, o2);
        dispatchService.markReadyWorkPending();
        dispatchService.enqueueReadyOrder(o1);
        dispatchService.enqueueReadyOrder(o2);

        List<JsonNode> offers = waitForOffers(rider, 2, 5000);
        UUID offA = UUID.fromString(offers.get(0).get("offer_id").asText());
        UUID offB = UUID.fromString(offers.get(1).get("offer_id").asText());

        ExecutorService pool = Executors.newFixedThreadPool(8);
        CountDownLatch ready = new CountDownLatch(8);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Integer>> futures = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            UUID chosenOffer = (i % 2 == 0) ? offA : offB;
            futures.add(pool.submit(() -> {
                ready.countDown();
                start.await();
                return post("/api/riders/" + rider.id() + "/offers/" + chosenOffer + "/accept",
                    rider.token(), "", Map.of()).statusCode();
            }));
        }
        ready.await();
        start.countDown();

        int okCount = 0;
        for (Future<Integer> f : futures) {
            int code = f.get(10, TimeUnit.SECONDS);
            assertThat(code).isIn(200, 409);
            if (code == 200) okCount++;
        }
        pool.shutdown();
        assertThat(okCount).isBetween(1, 2); // At most once per offer_id; never duplicate per offer_id!
        assertThat(db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?", Integer.class, rider.id()))
            .isEqualTo(2);
        assertThat(db.queryForObject("SELECT rider_id FROM orders WHERE id = ?", UUID.class, o1)).isEqualTo(rider.id());
        assertThat(db.queryForObject("SELECT rider_id FROM orders WHERE id = ?", UUID.class, o2)).isEqualTo(rider.id());

        for (UUID oid : List.of(o1, o2)) {
            post("/api/orders/" + oid + "/status", rider.token(), "{\"status\":\"PICKED_UP\"}", Map.of());
            String pin = mapper.readTree(get("/api/orders/" + oid, customer.token()).body()).get("delivery_pin").asText();
            post("/api/orders/" + oid + "/status", rider.token(),
                "{\"status\":\"DELIVERED\",\"delivery_pin\":\"" + pin + "\"}", Map.of());
        }
        assertThat(db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?", Integer.class, rider.id()))
            .isZero();

        // 2. Concurrent batch cancel-during-accept race (4 rounds): accept on one offer vs restaurant cancel on peer
        for (int round = 0; round < 4; round++) {
            ping(rider, restLat, restLng);
            UUID bo1 = createPaidAcceptedOrder(customer, restaurant, 120.0 + round, restLat + 0.001, restLng);
            UUID bo2 = createPaidAcceptedOrder(customer, restaurant, 125.0 + round, restLat + 0.002, restLng);
            db.update("UPDATE orders SET status = 'READY', ready_at = now() - interval '3 seconds' WHERE id IN (?, ?)", bo1, bo2);
            dispatchService.markReadyWorkPending();
            dispatchService.enqueueReadyOrder(bo1);
            dispatchService.enqueueReadyOrder(bo2);

            List<JsonNode> pairOffers = waitForOffers(rider, 2, 5000);
            UUID off0 = UUID.fromString(pairOffers.get(0).get("offer_id").asText());
            UUID off1 = UUID.fromString(pairOffers.get(1).get("offer_id").asText());
            UUID b0 = db.queryForObject("SELECT batch_id FROM offers WHERE id = ?", UUID.class, off0);
            UUID b1 = db.queryForObject("SELECT batch_id FROM offers WHERE id = ?", UUID.class, off1);
            assertThat(b0).withFailMessage("round=%d expected batched offers, got b0=%s b1=%s offers=%s", round, b0, b1, pairOffers)
                .isNotNull().isEqualTo(b1);
            UUID targetAcceptOffer = off0;
            UUID cancelledOrderId = bo2;
            UUID survivingOrderId = bo1;

            ExecutorService racePool = Executors.newFixedThreadPool(2);
            CountDownLatch raceReady = new CountDownLatch(2);
            CountDownLatch raceStart = new CountDownLatch(1);
            Future<Integer> acceptF = racePool.submit(() -> {
                raceReady.countDown();
                raceStart.await();
                return post("/api/riders/" + rider.id() + "/offers/" + targetAcceptOffer + "/accept",
                    rider.token(), "", Map.of()).statusCode();
            });
            Future<Integer> cancelF = racePool.submit(() -> {
                raceReady.countDown();
                raceStart.await();
                return post("/api/orders/" + cancelledOrderId + "/status", restaurant.token(),
                    "{\"status\":\"CANCELLED\",\"reason\":\"Race cancel\"}", Map.of()).statusCode();
            });
            raceReady.await();
            raceStart.countDown();

            int acceptStatus = acceptF.get(10, TimeUnit.SECONDS);
            int cancelStatus = cancelF.get(10, TimeUnit.SECONDS);
            racePool.shutdown();

            assertThat(cancelStatus).isEqualTo(200);
            assertThat(acceptStatus).isIn(200, 409);
            assertThat(db.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, cancelledOrderId))
                .isEqualTo("CANCELLED");

            Integer activeNow = db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?", Integer.class, rider.id());
            if (acceptStatus == 409) {
                assertThat(activeNow).isZero();
                assertThat(db.queryForObject("SELECT rider_id FROM orders WHERE id = ?", UUID.class, survivingOrderId)).isNull();
                post("/api/orders/" + survivingOrderId + "/status", restaurant.token(), "{\"status\":\"CANCELLED\"}", Map.of());
            } else {
                // Accept won first, then cancel of cancelledOrderId released 1 slot leaving survivingOrderId assigned!
                assertThat(activeNow).withFailMessage(
                    "round=%d accept=200 cancel=200 but activeNow=%s; off0=%s off1=%s b0=%s o1Status=%s o1Rider=%s o2Status=%s o2Rider=%s",
                    round, activeNow, off0, off1, b0,
                    db.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, survivingOrderId),
                    db.queryForObject("SELECT rider_id FROM orders WHERE id = ?", UUID.class, survivingOrderId),
                    db.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, cancelledOrderId),
                    db.queryForObject("SELECT rider_id FROM orders WHERE id = ?", UUID.class, cancelledOrderId)
                ).isEqualTo(1);
                assertThat(db.queryForObject("SELECT rider_id FROM orders WHERE id = ?", UUID.class, survivingOrderId))
                    .isEqualTo(rider.id());
                assertThat(post("/api/orders/" + survivingOrderId + "/status", rider.token(),
                    "{\"status\":\"PICKED_UP\"}", Map.of()).statusCode()).isEqualTo(200);
                String pin = mapper.readTree(get("/api/orders/" + survivingOrderId, customer.token()).body())
                    .get("delivery_pin").asText();
                assertThat(post("/api/orders/" + survivingOrderId + "/status", rider.token(),
                    "{\"status\":\"DELIVERED\",\"delivery_pin\":\"" + pin + "\"}", Map.of()).statusCode()).isEqualTo(200);
                assertThat(db.queryForObject("SELECT active_orders FROM riders WHERE user_id = ?", Integer.class, rider.id()))
                    .isZero();
            }
        }

        // 3. Concurrent burst of 12 nearby orders across 3 capacity=2 riders: verify batches formed & zero over-capacity
        List<Actor> fleet = new ArrayList<>(List.of(rider));
        fleet.add(createActor("RIDER", restLat, restLng, 2));
        fleet.add(createActor("RIDER", restLat, restLng, 2));
        for (Actor r : fleet) ping(r, restLat, restLng);

        List<UUID> burstOrders = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            burstOrders.add(createPaidAcceptedOrder(customer, restaurant, 110.0 + i, restLat + 0.001, restLng));
        }
        db.update("""
            UPDATE orders SET status = 'READY', ready_at = now() - interval '3 seconds'
            WHERE id = ANY(?)
            """, (Object) burstOrders.toArray(UUID[]::new));
        dispatchService.markReadyWorkPending();
        for (UUID oid : burstOrders) dispatchService.enqueueReadyOrder(oid);

        Set<UUID> delivered = ConcurrentHashMap.newKeySet();
        ExecutorService riderExec = Executors.newFixedThreadPool(3);
        long deadline = System.currentTimeMillis() + 15_000;
        List<Future<?>> loops = new ArrayList<>();
        for (Actor r : fleet) {
            loops.add(riderExec.submit(() -> {
                while (delivered.size() < 12 && System.currentTimeMillis() < deadline) {
                    try {
                        ping(r, restLat, restLng);
                        for (JsonNode off : getOffers(r)) {
                            UUID oid = UUID.fromString(off.get("order_id").asText());
                            UUID fid = UUID.fromString(off.get("offer_id").asText());
                            if (post("/api/riders/" + r.id() + "/offers/" + fid + "/accept", r.token(), "", Map.of())
                                    .statusCode() == 200) {
                                Integer active = db.queryForObject(
                                    "SELECT active_orders FROM riders WHERE user_id = ?", Integer.class, r.id());
                                assertThat(active).isLessThanOrEqualTo(2);
                                post("/api/orders/" + oid + "/status", r.token(), "{\"status\":\"PICKED_UP\"}", Map.of());
                                String pin = mapper.readTree(get("/api/orders/" + oid, customer.token()).body())
                                    .get("delivery_pin").asText();
                                if (post("/api/orders/" + oid + "/status", r.token(),
                                        "{\"status\":\"DELIVERED\",\"delivery_pin\":\"" + pin + "\"}", Map.of())
                                        .statusCode() == 200) {
                                    delivered.add(oid);
                                }
                            }
                        }
                        Thread.sleep(40);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        break;
                    } catch (Exception ignored) {}
                }
            }));
        }
        for (Future<?> f : loops) f.get(20, TimeUnit.SECONDS);
        riderExec.shutdown();

        assertThat(delivered).containsExactlyInAnyOrderElementsOf(burstOrders);
        Integer batchesFormed = db.queryForObject("""
            SELECT count(DISTINCT batch_id) FROM offers
            WHERE order_id = ANY(?) AND batch_id IS NOT NULL
            """, Integer.class, (Object) burstOrders.toArray(UUID[]::new));
        assertThat(batchesFormed).isGreaterThan(0);
    }

    @Test
    void surgeAwarePriorityAndRiderSelectionWithDeterministicTieAndNoSupply() throws Exception {
        // 1. Unit-level deterministic SurgeCalculator boundary checks:
        assertThat(surgeCalculator.calculatePressure(0, 0)).isEqualTo(1.0); // no demand, zero supply
        assertThat(surgeCalculator.calculatePressure(0, 5)).isEqualTo(1.0); // no demand
        assertThat(surgeCalculator.calculatePressure(4, 0)).isEqualTo(3.0); // zero supply -> capped finite multiplier
        assertThat(surgeCalculator.calculatePressure(2, 2)).isEqualTo(1.0); // at threshold ratio 1.0 -> 1.0
        assertThat(surgeCalculator.calculatePressure(4, 2)).isEqualTo(1.5); // 2.0 ratio -> 1.0 + (2-1)*0.5

        // 2. Surge prioritization: High-demand Zone H beats older Low-demand Zone L for 1 shared scarce rider
        // Zone Low: 22.9000, 77.0000; Zone High: 22.9900, 77.0000 (~10 km north); Bridge Rider: 22.9450, 77.0000 (~5 km from both)
        double lowLat = 22.9000, lowLng = 77.0000;
        double highLat = 22.9900, highLng = 77.0000;
        double bridgeLat = 22.9450, bridgeLng = 77.0000;

        Actor cLow = createActor("CUSTOMER", lowLat + 0.02, lowLng, 0);
        Actor rLow = createActor("RESTAURANT", lowLat, lowLng, 0);
        Actor cHigh = createActor("CUSTOMER", highLat + 0.02, highLng, 0);
        Actor rHigh = createActor("RESTAURANT", highLat, highLng, 0);

        UUID lowOrder = createPaidAcceptedOrder(cLow, rLow, 100.00, lowLat + 0.02, lowLng);
        UUID high1 = createPaidAcceptedOrder(cHigh, rHigh, 100.00, highLat + 0.02, highLng);
        UUID high2 = createPaidAcceptedOrder(cHigh, rHigh, 110.00, highLat + 0.04, highLng);
        UUID high3 = createPaidAcceptedOrder(cHigh, rHigh, 120.00, highLat + 0.06, highLng);

        // Low order became READY earlier than High orders; 0 riders available yet (tests zero-supply graceful no-op too)
        db.update("UPDATE orders SET status = 'READY', ready_at = now() - interval '6 seconds' WHERE id = ?", lowOrder);
        db.update("UPDATE orders SET status = 'READY', ready_at = now() - interval '3 seconds' WHERE id IN (?, ?, ?)",
            high1, high2, high3);
        assertThat(dispatchService.tryAssignNextOffer(high1)).isFalse(); // zero riders online -> stays unassigned cleanly

        Actor bridgeRider = createActor("RIDER", bridgeLat, bridgeLng, 1);
        ping(bridgeRider, bridgeLat, bridgeLng);

        List<PrioritizedOrder> ranked = dispatchService.prioritizeReadyOrders(List.of(lowOrder, high1, high2, high3));
        assertThat(ranked).hasSize(4);
        assertThat(ranked.get(0).orderId()).isIn(high1, high2, high3);
        assertThat(ranked.get(3).orderId()).isEqualTo(lowOrder);

        // Equal-score determinism: permutation invariance & tie-break consistency across identical input sets
        List<PrioritizedOrder> rankedRepeat = dispatchService.prioritizeReadyOrders(List.of(high3, lowOrder, high2, high1));
        assertThat(rankedRepeat.stream().map(PrioritizedOrder::orderId).toList())
            .containsExactlyElementsOf(ranked.stream().map(PrioritizedOrder::orderId).toList());
        // Direct tie-break test with fixed clock: equal score -> oldest readyAt wins -> UUID ASC wins
        Instant fixedNow = Instant.parse("2026-12-27T12:00:00Z");
        UUID idSmall = UUID.fromString("00000000-0000-0000-0000-000000000001");
        UUID idLarge = UUID.fromString("00000000-0000-0000-0000-000000000002");
        List<PrioritizedOrder> ties = new ArrayList<>(List.of(
            new PrioritizedOrder(idLarge, SurgeCalculator.quantize(1.0), SurgeCalculator.quantize(1.0), 1, fixedNow),
            new PrioritizedOrder(idSmall, SurgeCalculator.quantize(1.0), SurgeCalculator.quantize(1.0), 1, fixedNow)
        ));
        ties.sort(SurgeCalculator.ORDER_PRIORITY_COMPARATOR);
        assertThat(ties.stream().map(PrioritizedOrder::orderId).toList()).containsExactly(idSmall, idLarge);

        // Clear all, enqueue through recovery sweep / worker tiering: scarce capacity=1 bridge rider MUST get a High Zone order
        dispatchService.markReadyWorkPending();
        List<JsonNode> scarceOffers = waitForOffers(bridgeRider, 1, 5000);
        assertThat(scarceOffers).hasSize(1);
        UUID wonOrderId = UUID.fromString(scarceOffers.get(0).get("order_id").asText());
        assertThat(wonOrderId)
            .withFailMessage("Expected high zone order %s.. but won %s; ranked=%s; low=%s",
                high1, wonOrderId, ranked, lowOrder)
            .isIn(high1, high2, high3);

        // Cleanup before rider selection scenario
        db.update("UPDATE offers SET status = 'CANCELLED' WHERE order_id IN (?, ?, ?, ?)", lowOrder, high1, high2, high3);
        db.update("UPDATE orders SET status = 'CANCELLED' WHERE id IN (?, ?, ?, ?)", lowOrder, high1, high2, high3);
        redis.opsForGeo().remove(RiderLocationService.GEO_KEY, bridgeRider.id().toString());
        redis.opsForZSet().remove(RiderLocationService.LAST_SEEN_KEY, bridgeRider.id().toString());
        dispatchService.recoveryAndPruneSweep(); // Reset idle readyWorkPending flag cleanly before phase 3

        // 3. Surge-aware rider selection: preserve RiderHot inside hot cluster (4 READY orders) when RiderQuiet sits nearby
        // QuietRest (24.0000, 77.0000), RiderHot (~1.55 km east at 24.0000, 77.0150), RiderQuiet (~1.95 km west at 24.0000, 76.9810)
        // HotClusterRest (~2.35 km east of QuietRest at 24.0000, 77.0230 -> ~0.8 km from RiderHot, ~4.2 km from RiderQuiet (>3 km))
        double baseLat = 24.0000;
        Actor cQuiet = createActor("CUSTOMER", baseLat + 0.01, 77.0000, 0);
        Actor rQuietCluster = createActor("RESTAURANT", baseLat, 77.0000, 0);
        Actor rHotCluster = createActor("RESTAURANT", baseLat, 77.0230, 0);
        Actor riderHot = createActor("RIDER", baseLat, 77.0150, 1);
        Actor riderQuiet = createActor("RIDER", baseLat, 76.9810, 1);
        ping(riderHot, baseLat, 77.0150);
        ping(riderQuiet, baseLat, 76.9810);

        // Create 4 waiting READY orders inside HotCluster (>3 km from RiderQuiet, <1 km from RiderHot)
        List<UUID> hotOrders = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            UUID ho = createPaidAcceptedOrder(cQuiet, rHotCluster, 150.0 + i, baseLat + 0.01, 77.0230);
            db.update("UPDATE orders SET status = 'READY', ready_at = now() WHERE id = ?", ho);
            hotOrders.add(ho);
        }

        // Dispatch single QuietRest order synchronously via tryAssignNextOffer:
        // RiderHot is 1.52 km from QuietRest (inside hotspot -> penalized); RiderQuiet is 1.93 km (0 competing demand -> selected!)
        UUID quietOrder = createPaidAcceptedOrder(cQuiet, rQuietCluster, 160.00, baseLat + 0.01, 77.0000);
        db.update("UPDATE orders SET status = 'READY', ready_at = now() WHERE id = ?", quietOrder);

        assertThat(dispatchService.tryAssignNextOffer(quietOrder)).isTrue();
        UUID offeredRider = db.queryForObject(
            "SELECT rider_id FROM offers WHERE order_id = ? AND status = 'PENDING'", UUID.class, quietOrder);
        assertThat(offeredRider).isEqualTo(riderQuiet.id());

        // Still considers distance: if RiderQuiet is replaced by RiderTooFar (~10.2 km away vs RiderHot 1.52 km + 2.25 penalty = 3.77 km),
        // RiderHot still wins because physical proximity beats excessive detour.
        db.update("UPDATE offers SET status = 'CANCELLED' WHERE order_id = ?", quietOrder);
        redis.opsForGeo().remove(RiderLocationService.GEO_KEY, riderQuiet.id().toString());
        redis.opsForZSet().remove(RiderLocationService.LAST_SEEN_KEY, riderQuiet.id().toString());
        Actor riderTooFar = createActor("RIDER", baseLat, 76.9000, 1); // ~10.16 km west
        ping(riderTooFar, baseLat, 76.9000);
        assertThat(dispatchService.tryAssignNextOffer(quietOrder)).isTrue();
        UUID offeredRiderWithFarAlt = db.queryForObject(
            "SELECT rider_id FROM offers WHERE order_id = ? AND status = 'PENDING'", UUID.class, quietOrder);
        assertThat(offeredRiderWithFarAlt).isEqualTo(riderHot.id());
    }
}

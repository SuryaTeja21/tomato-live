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
import java.util.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.annotation.DirtiesContext;

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
        "app.jwt-secret=integration-test-jwt-secret-minimum-32-chars",
        "app.webhook-secret=whsec_ratelimit_test_secret",
        "app.eval-enabled=true",
        "app.rate-limit.auth-per-minute=30",
        "app.rate-limit.support-per-minute=20"
    }
)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class RateLimitIntegrationTest {

    @LocalServerPort
    int port;

    @Autowired
    ObjectMapper mapper;

    @Autowired
    UserService userService;

    @Autowired
    StringRedisTemplate redis;

    private final HttpClient http = HttpClient.newHttpClient();
    private final List<UUID> createdRiders = new ArrayList<>();

    @AfterEach
    void cleanup() {
        if (!createdRiders.isEmpty()) {
            String[] members = createdRiders.stream().map(UUID::toString).toArray(String[]::new);
            redis.opsForGeo().remove(RiderLocationService.GEO_KEY, members);
            redis.opsForZSet().remove(RiderLocationService.LAST_SEEN_KEY, (Object[]) members);
            createdRiders.clear();
        }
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

    private HttpResponse<String> get(String path) throws Exception {
        return http.send(
            HttpRequest.newBuilder().uri(URI.create("http://localhost:" + port + path)).GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );
    }

    @Test
    void authRateLimitPerClientIpBehindProxyHeaders() throws Exception {
        // 30 requests allowed via CF-Connecting-IP; 31st gets 429 with Retry-After and ApiError JSON
        for (int i = 0; i < 30; i++) {
            var res = post("/api/auth/login", null, "{}", Map.of("CF-Connecting-IP", "198.51.100.10"));
            assertThat(res.statusCode()).isNotEqualTo(429);
        }

        var blockedCf = post("/api/auth/login", null, "{}", Map.of("CF-Connecting-IP", "198.51.100.10"));
        assertThat(blockedCf.statusCode()).isEqualTo(429);
        assertThat(blockedCf.headers().firstValue("Retry-After")).isPresent();
        assertThat(Long.parseLong(blockedCf.headers().firstValue("Retry-After").orElseThrow())).isBetween(1L, 60L);
        JsonNode err = mapper.readTree(blockedCf.body());
        assertThat(err.get("error").get("code").asText()).isEqualTo("TOO_MANY_REQUESTS");
        assertThat(err.get("error").get("message").asText()).isNotBlank();

        // Different IP is unaffected
        var otherIp = post("/api/auth/login", null, "{}", Map.of("CF-Connecting-IP", "198.51.100.11"));
        assertThat(otherIp.statusCode()).isNotEqualTo(429);

        // X-Forwarded-For fallback parses first client IP behind proxy chain
        for (int i = 0; i < 30; i++) {
            var res = post("/api/auth/register", null, "{}", Map.of("X-Forwarded-For", "203.0.113.5, 10.0.0.1"));
            assertThat(res.statusCode()).isNotEqualTo(429);
        }
        var blockedXff = post("/api/auth/register", null, "{}", Map.of("X-Forwarded-For", "203.0.113.5, 10.0.0.2"));
        assertThat(blockedXff.statusCode()).isEqualTo(429);
        assertThat(blockedXff.headers().firstValue("Retry-After")).isPresent();
    }

    @Test
    void supportAskRateLimitPerUserAndOtherRoutesNotLimited() throws Exception {
        UUID cust1Id = userService.create("CUSTOMER", null, null, 12.97, 77.59, 0);
        UUID cust2Id = userService.create("CUSTOMER", null, null, 12.97, 77.59, 0);
        UUID riderId = userService.create("RIDER", null, null, 12.97, 77.59, 2);
        createdRiders.add(riderId);

        String cust1Token = userService.token(cust1Id, "CUSTOMER");
        String cust2Token = userService.token(cust2Id, "CUSTOMER");
        String riderToken = userService.token(riderId, "RIDER");

        // 20 support calls for customer 1 succeed
        for (int i = 0; i < 20; i++) {
            var res = post("/api/support/ask", cust1Token, "{\"question\":\"Where is my order?\"}",
                Map.of("CF-Connecting-IP", "198.51.100.50"));
            assertThat(res.statusCode()).isEqualTo(200);
        }

        // 21st call for customer 1 is 429 even if client IP changes (per-user limit!)
        var blockedSupport = post("/api/support/ask", cust1Token, "{\"question\":\"Where is my order?\"}",
            Map.of("CF-Connecting-IP", "198.51.100.51"));
        assertThat(blockedSupport.statusCode()).isEqualTo(429);
        assertThat(blockedSupport.headers().firstValue("Retry-After")).isPresent();
        JsonNode err = mapper.readTree(blockedSupport.body());
        assertThat(err.get("error").get("code").asText()).isEqualTo("TOO_MANY_REQUESTS");

        // Customer 2 from the same IP still succeeds
        var cust2Support = post("/api/support/ask", cust2Token, "{\"question\":\"Where is my order?\"}",
            Map.of("CF-Connecting-IP", "198.51.100.50"));
        assertThat(cust2Support.statusCode()).isEqualTo(200);

        // Other routes (/health, /api/riders/:id/location) are NOT rate-limited
        for (int i = 0; i < 35; i++) {
            assertThat(get("/health").statusCode()).isEqualTo(200);
            assertThat(post("/api/riders/" + riderId + "/location", riderToken,
                "{\"lat\":12.9716,\"lng\":77.5946}", Map.of()).statusCode()).isEqualTo(200);
        }
    }
}

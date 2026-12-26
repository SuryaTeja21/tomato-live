package com.tomato.payments;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tomato.orders.OrderUpdatedEvent;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validator;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.*;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

@Service
public class PaymentWebhookService {
    private static final long TOLERANCE_SECONDS = 300;

    private final JdbcTemplate db;
    private final ObjectMapper mapper;
    private final Validator validator;
    private final String webhookSecret;
    private final ApplicationEventPublisher events;

    public PaymentWebhookService(
            JdbcTemplate db,
            ObjectMapper mapper,
            Validator validator,
            ApplicationEventPublisher events,
            @Value("${app.webhook-secret:}") String webhookSecret) {
        this.db = db;
        this.mapper = mapper;
        this.validator = validator;
        this.events = events;
        this.webhookSecret = webhookSecret;
    }

    public record WebhookEvent(
        @NotBlank String id,
        @NotBlank String type,
        @NotNull EventData data
    ) {}

    public record EventData(
        @NotNull @JsonProperty("order_id") UUID orderId,
        @NotNull @DecimalMin("0.01") BigDecimal amount
    ) {}

    @Transactional
    public Map<String, Object> process(String signatureHeader, byte[] rawBody) {
        if (webhookSecret == null || webhookSecret.isBlank()) {
            throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR, "Webhook secret is not configured");
        }
        if (rawBody == null || rawBody.length == 0) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Empty webhook body");
        }

        verifySignature(signatureHeader, rawBody);
        WebhookEvent event = parseAndValidate(rawBody);

        if (!"payment.succeeded".equals(event.type())) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Unsupported webhook event type: " + event.type());
        }

        int inserted = db.update(
            "INSERT INTO webhook_events (id) VALUES (?) ON CONFLICT (id) DO NOTHING",
            event.id());
        if (inserted == 0) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Duplicate webhook event");
        }

        UUID orderId = event.data().orderId();
        var orders = db.queryForList("SELECT total, paid_at, status FROM orders WHERE id = ?", orderId);
        if (orders.isEmpty()) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Order not found");
        }

        BigDecimal orderTotal = (BigDecimal) orders.get(0).get("total");
        if (event.data().amount().compareTo(orderTotal) != 0) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Payment amount does not match order total");
        }

        int updated = db.update(
            "UPDATE orders SET paid_at = now() WHERE id = ? AND paid_at IS NULL AND status <> 'CANCELLED'",
            orderId);
        if (updated == 0) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Order is already paid or cancelled");
        }

        events.publishEvent(new OrderUpdatedEvent(orderId));
        return Map.of("received", true, "event_id", event.id(), "order_id", orderId);
    }

    private void verifySignature(String header, byte[] rawBody) {
        if (header == null || header.isBlank()) {
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "Missing X-Signature header");
        }

        String timestampStr = null;
        List<String> signatures = new ArrayList<>();
        for (String part : header.split(",")) {
            String trimmed = part.trim();
            int eq = trimmed.indexOf('=');
            if (eq <= 0 || eq == trimmed.length() - 1) continue;
            String key = trimmed.substring(0, eq).trim();
            String val = trimmed.substring(eq + 1).trim();
            if ("t".equals(key)) {
                timestampStr = val;
            } else if ("v1".equals(key)) {
                signatures.add(val);
            }
        }

        if (timestampStr == null || signatures.isEmpty()) {
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "Malformed X-Signature header");
        }

        long timestamp;
        try {
            timestamp = Long.parseLong(timestampStr);
        } catch (NumberFormatException e) {
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "Invalid signature timestamp");
        }

        long now = Instant.now().getEpochSecond();
        if (Math.abs(now - timestamp) > TOLERANCE_SECONDS) {
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "Webhook timestamp outside tolerance");
        }

        byte[] expectedMac = computeHmacSha256(timestampStr, rawBody);
        boolean matched = false;
        for (String sig : signatures) {
            byte[] provided;
            try {
                provided = HexFormat.of().parseHex(sig);
            } catch (IllegalArgumentException e) {
                continue;
            }
            if (provided.length == expectedMac.length && MessageDigest.isEqual(expectedMac, provided)) {
                matched = true;
                break;
            }
        }
        if (!matched) {
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "Invalid webhook signature");
        }
    }

    private byte[] computeHmacSha256(String timestampStr, byte[] rawBody) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(webhookSecret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            mac.update((timestampStr + ".").getBytes(StandardCharsets.UTF_8));
            return mac.doFinal(rawBody);
        } catch (NoSuchAlgorithmException | InvalidKeyException e) {
            throw new IllegalStateException("Failed to compute HMAC-SHA256", e);
        }
    }

    private WebhookEvent parseAndValidate(byte[] rawBody) {
        WebhookEvent event;
        try {
            event = mapper.readValue(rawBody, WebhookEvent.class);
        } catch (IOException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid webhook JSON");
        }

        Set<ConstraintViolation<WebhookEvent>> violations = validator.validate(event);
        if (!violations.isEmpty() || event.data() == null || !validator.validate(event.data()).isEmpty()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Missing or invalid webhook fields");
        }
        return event;
    }
}

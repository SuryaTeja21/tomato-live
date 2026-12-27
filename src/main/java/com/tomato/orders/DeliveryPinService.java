package com.tomato.orders;

import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/**
 * Generates one-time 6-digit delivery handoff PINs, computes per-order salted HMAC-SHA256 hashes,
 * and keeps volatile customer-display copies strictly in memory without persisting or logging plaintext.
 */
@Service
public class DeliveryPinService {
    private static final Pattern PIN_PATTERN = Pattern.compile("^\\d{6}$");
    private static final HexFormat HEX = HexFormat.of();

    private final SecureRandom random = new SecureRandom();
    private final byte[] serverKey;
    private final long ttlMs;
    private final int maxAttempts;
    private final ConcurrentHashMap<UUID, EphemeralPin> customerDisplayCache = new ConcurrentHashMap<>();

    public record GeneratedPin(String pin, String salt, String hash, Instant expiresAt) {}
    private record EphemeralPin(String pin, Instant expiresAt) {}

    public DeliveryPinService(
            @Value("${app.jwt-secret}") String secret,
            @Value("${app.delivery-pin.ttl-ms:900000}") long ttlMs,
            @Value("${app.delivery-pin.max-attempts:5}") int maxAttempts) {
        this.serverKey = deriveKey(secret);
        this.ttlMs = Math.max(100, ttlMs);
        this.maxAttempts = Math.max(1, maxAttempts);
    }

    public long ttlMs() {
        return ttlMs;
    }

    public int maxAttempts() {
        return maxAttempts;
    }

    public boolean isValidFormat(String rawPin) {
        return rawPin != null && PIN_PATTERN.matcher(rawPin).matches();
    }

    public GeneratedPin generate(UUID orderId) {
        String pin = String.format(Locale.ROOT, "%06d", random.nextInt(1_000_000));
        byte[] saltBytes = new byte[16];
        random.nextBytes(saltBytes);
        String salt = HEX.formatHex(saltBytes);
        String hash = computeHash(orderId, salt, pin);
        Instant expiresAt = Instant.now().plusMillis(ttlMs);
        return new GeneratedPin(pin, salt, hash, expiresAt);
    }

    public boolean matches(UUID orderId, String salt, String expectedHashHex, String rawPin) {
        if (salt == null || expectedHashHex == null || !isValidFormat(rawPin)) {
            return false;
        }
        String candidateHash = computeHash(orderId, salt, rawPin);
        return MessageDigest.isEqual(
            expectedHashHex.getBytes(StandardCharsets.UTF_8),
            candidateHash.getBytes(StandardCharsets.UTF_8)
        );
    }

    public void putActivePin(UUID orderId, String pin, Instant expiresAt) {
        if (orderId == null || pin == null || expiresAt == null) return;
        customerDisplayCache.put(orderId, new EphemeralPin(pin, expiresAt));
    }

    public Optional<String> getActivePin(UUID orderId, Instant dbExpiresAt, int attempts) {
        if (orderId == null || attempts >= maxAttempts) {
            evict(orderId);
            return Optional.empty();
        }
        EphemeralPin entry = customerDisplayCache.get(orderId);
        if (entry == null) {
            return Optional.empty();
        }
        Instant effectiveExpiry = dbExpiresAt != null ? dbExpiresAt : entry.expiresAt();
        if (effectiveExpiry == null || !effectiveExpiry.isAfter(Instant.now())) {
            customerDisplayCache.remove(orderId, entry);
            return Optional.empty();
        }
        return Optional.of(entry.pin());
    }

    public void evict(UUID orderId) {
        if (orderId != null) {
            customerDisplayCache.remove(orderId);
        }
    }

    private String computeHash(UUID orderId, String salt, String pin) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(serverKey, "HmacSHA256"));
            String payload = "delivery-pin:" + salt + ":" + orderId + ":" + pin;
            return HEX.formatHex(mac.doFinal(payload.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException | InvalidKeyException e) {
            throw new IllegalStateException("HMAC-SHA256 unavailable", e);
        }
    }

    private static byte[] deriveKey(String secret) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return md.digest(("delivery-pin-pepper:" + secret).getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}

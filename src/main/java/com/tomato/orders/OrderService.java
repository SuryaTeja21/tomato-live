package com.tomato.orders;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tomato.common.AuthUser;
import com.tomato.orders.DeliveryPinService.GeneratedPin;
import com.tomato.orders.OrderDtos.*;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.*;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

@Service
public class OrderService {
    private static final TypeReference<List<OrderItem>> ITEM_LIST_TYPE = new TypeReference<>() {};

    private final JdbcTemplate db;
    private final ObjectMapper mapper;
    private final ApplicationEventPublisher events;
    private final DeliveryPinService pinService;
    private final TransactionTemplate txTemplate;

    public OrderService(
            JdbcTemplate db,
            ObjectMapper mapper,
            ApplicationEventPublisher events,
            DeliveryPinService pinService,
            PlatformTransactionManager txManager) {
        this.db = db;
        this.mapper = mapper;
        this.events = events;
        this.pinService = pinService;
        this.txTemplate = new TransactionTemplate(txManager);
    }

    public record CreateOrderResult(OrderResponse order, boolean created) {}

    private record OrderRow(
        OrderResponse response,
        String requestHash,
        Instant pinExpiresAt,
        int pinAttempts
    ) {}

    private enum DeliveryOutcomeType {
        SUCCESS, NOT_FOUND, FORBIDDEN, ILLEGAL_TRANSITION, NO_ACTIVE_PIN, EXHAUSTED, EXPIRED, INVALID_PIN
    }

    private record DeliveryOutcome(DeliveryOutcomeType type, String currentStatus, int attemptsAfter) {}

    @Transactional
    public CreateOrderResult createOrder(UUID customerId, String idempotencyKey, CreateOrderRequest req) {
        if (idempotencyKey == null || idempotencyKey.isBlank() || idempotencyKey.length() > 255) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Idempotency-Key header is required and must be <= 255 characters");
        }
        if ((req.deliveryLat() == null) != (req.deliveryLng() == null)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "delivery_lat and delivery_lng must be provided together");
        }

        List<OrderItem> normalizedItems = normalizeItems(req.items());
        BigDecimal normalizedTotal;
        if (req.total() != null) {
            normalizedTotal = normalizeMoney(req.total(), "total");
        } else {
            if (normalizedItems == null || normalizedItems.isEmpty()) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "total or non-empty items with prices is required");
            }
            BigDecimal sum = BigDecimal.ZERO;
            for (OrderItem item : normalizedItems) {
                sum = sum.add(item.price().multiply(BigDecimal.valueOf(item.quantity())));
            }
            normalizedTotal = normalizeMoney(sum, "total");
        }
        String itemsJson = serializeItems(normalizedItems);
        String requestHash = hashRequest(req.restaurantId(), normalizedTotal, req.deliveryLat(), req.deliveryLng(), itemsJson);

        var restaurantRoles = db.queryForList("SELECT role FROM users WHERE id = ?", String.class, req.restaurantId());
        if (restaurantRoles.isEmpty()) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Restaurant not found");
        }
        if (!"RESTAURANT".equals(restaurantRoles.get(0))) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Target user is not a restaurant");
        }

        Double deliveryLat = req.deliveryLat();
        Double deliveryLng = req.deliveryLng();
        if (deliveryLat == null) {
            var customerRows = db.queryForList("SELECT lat, lng FROM users WHERE id = ?", customerId);
            if (customerRows.isEmpty()) {
                throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "Customer account not found");
            }
            deliveryLat = (Double) customerRows.get(0).get("lat");
            deliveryLng = (Double) customerRows.get(0).get("lng");
        }

        UUID newOrderId = UUID.randomUUID();
        int inserted = db.update("""
            INSERT INTO orders (id, customer_id, restaurant_id, status, total, idempotency_key, request_hash, delivery_lat, delivery_lng, items_json)
            VALUES (?, ?, ?, 'PLACED', ?, ?, ?, ?, ?, ?)
            ON CONFLICT (customer_id, idempotency_key) DO NOTHING
            """,
            newOrderId, customerId, req.restaurantId(), normalizedTotal, idempotencyKey,
            requestHash, deliveryLat, deliveryLng, itemsJson);

        OrderRow stored = findRowByCustomerAndIdempotencyKey(customerId, idempotencyKey)
            .orElseThrow(() -> new IllegalStateException("Order missing after idempotent insert"));

        if (inserted == 0) {
            if (!stored.requestHash().equals(requestHash)) {
                throw new ResponseStatusException(HttpStatus.CONFLICT, "Idempotency-Key already used with a different request body");
            }
            return new CreateOrderResult(stored.response(), false);
        }
        return new CreateOrderResult(stored.response(), true);
    }

    public OrderResponse getOrder(UUID orderId, AuthUser caller) {
        OrderRow row = findRowById(orderId)
            .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Order not found"));
        OrderResponse order = row.response();
        boolean allowed = switch (caller.role()) {
            case "ADMIN" -> true;
            case "CUSTOMER" -> caller.id().equals(order.customerId());
            case "RESTAURANT" -> caller.id().equals(order.restaurantId());
            case "RIDER" -> caller.id().equals(order.riderId()) || hasPendingOffer(orderId, caller.id());
            default -> false;
        };
        if (!allowed) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "Not allowed to access this order");
        }
        // Only expose active one-time PIN to the owning customer while status is PICKED_UP.
        if ("CUSTOMER".equals(caller.role())
                && caller.id().equals(order.customerId())
                && "PICKED_UP".equals(order.status())) {
            Optional<String> activePin = pinService.getActivePin(orderId, row.pinExpiresAt(), row.pinAttempts());
            if (activePin.isPresent()) {
                return withDeliveryPin(order, activePin.get(), row.pinExpiresAt());
            }
        }
        return order;
    }

    public OrderResponse updateStatus(UUID orderId, AuthUser caller, UpdateOrderStatusRequest req) {
        OrderStatus target = req.status();
        if (target == OrderStatus.PLACED) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Cannot transition order back to PLACED");
        }

        OrderResponse current = findById(orderId)
            .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Order not found"));

        checkRoleAndOwnership(current, caller, target);

        if (target == OrderStatus.DELIVERED) {
            if (!"PICKED_UP".equals(current.status())) {
                throw new ResponseStatusException(HttpStatus.CONFLICT,
                    "Illegal status transition from " + current.status() + " to DELIVERED");
            }
            if (req.deliveryPin() == null || req.deliveryPin().isBlank()) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "delivery_pin is required to mark order DELIVERED");
            }
            if (!pinService.isValidFormat(req.deliveryPin())) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "delivery_pin must be a 6-digit numeric PIN");
            }

            DeliveryOutcome outcome = deliverOrderWithPin(orderId, caller.id(), req.deliveryPin());
            switch (outcome.type()) {
                case NOT_FOUND -> throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Order not found");
                case FORBIDDEN -> throw new ResponseStatusException(HttpStatus.FORBIDDEN, "Not allowed to set status to DELIVERED");
                case ILLEGAL_TRANSITION -> throw new ResponseStatusException(HttpStatus.CONFLICT,
                    "Illegal status transition from " + outcome.currentStatus() + " to DELIVERED");
                case NO_ACTIVE_PIN -> throw new ResponseStatusException(HttpStatus.CONFLICT,
                    "Order does not have an active delivery verification PIN");
                case EXHAUSTED -> throw new ResponseStatusException(HttpStatus.CONFLICT,
                    "Delivery PIN verification attempts exhausted");
                case EXPIRED -> throw new ResponseStatusException(HttpStatus.CONFLICT,
                    "Delivery PIN has expired");
                case INVALID_PIN -> {
                    int remaining = Math.max(0, pinService.maxAttempts() - outcome.attemptsAfter());
                    if (remaining == 0) {
                        throw new ResponseStatusException(HttpStatus.FORBIDDEN,
                            "Invalid delivery PIN; verification attempts exhausted");
                    }
                    throw new ResponseStatusException(HttpStatus.FORBIDDEN,
                        "Invalid delivery PIN (" + remaining + " attempt" + (remaining == 1 ? "" : "s") + " remaining)");
                }
                case SUCCESS -> {
                    return findById(orderId)
                        .orElseThrow(() -> new IllegalStateException("Order missing after delivery"));
                }
            }
        }

        String cleanReason = req.reason() == null || req.reason().isBlank()
            ? null
            : req.reason().trim().substring(0, Math.min(req.reason().trim().length(), 500));

        Integer updated = txTemplate.execute(txStatus -> {
            int rowsUpdated = switch (target) {
                case ACCEPTED -> db.update("""
                    UPDATE orders
                    SET status = 'ACCEPTED', accepted_at = now()
                    WHERE id = ? AND restaurant_id = ? AND status = 'PLACED' AND paid_at IS NOT NULL
                    """, orderId, caller.id());
                case READY -> db.update("""
                    UPDATE orders
                    SET status = 'READY', ready_at = now()
                    WHERE id = ? AND restaurant_id = ? AND status = 'ACCEPTED'
                    """, orderId, caller.id());
                case PICKED_UP -> pickUpOrder(orderId, caller.id());
                case CANCELLED -> cancelOrder(orderId, caller, cleanReason);
                case PLACED, DELIVERED -> 0;
            };

            if (rowsUpdated > 0) {
                if (target == OrderStatus.READY) {
                    events.publishEvent(new OrderReadyEvent(orderId));
                }
                events.publishEvent(new OrderUpdatedEvent(orderId));
            }
            return rowsUpdated;
        });

        if (updated == null || updated == 0) {
            OrderResponse latest = findById(orderId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Order not found"));
            if (target == OrderStatus.ACCEPTED && "PLACED".equals(latest.status()) && !latest.paid()) {
                throw new ResponseStatusException(HttpStatus.CONFLICT, "Order cannot be accepted before payment succeeds");
            }
            throw new ResponseStatusException(HttpStatus.CONFLICT,
                "Illegal status transition from " + latest.status() + " to " + target);
        }

        return findById(orderId)
            .orElseThrow(() -> new IllegalStateException("Order missing after update"));
    }

    private int pickUpOrder(UUID orderId, UUID riderId) {
        GeneratedPin pin = pinService.generate(orderId);
        int updated = db.update("""
            UPDATE orders
            SET status = 'PICKED_UP',
                picked_up_at = now(),
                delivery_pin_hash = ?,
                delivery_pin_salt = ?,
                delivery_pin_expires_at = ?,
                delivery_pin_attempts = 0
            WHERE id = ? AND rider_id = ? AND status = 'READY'
            """,
            pin.hash(),
            pin.salt(),
            OffsetDateTime.ofInstant(pin.expiresAt(), ZoneOffset.UTC),
            orderId,
            riderId);
        if (updated > 0) {
            // Register cache update before OrderUpdatedEvent listener so SSE sees PIN strictly after commit.
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    pinService.putActivePin(orderId, pin.pin(), pin.expiresAt());
                }
            });
        }
        return updated;
    }

    private DeliveryOutcome deliverOrderWithPin(UUID orderId, UUID riderId, String rawPin) {
        DeliveryOutcome result = txTemplate.execute(txStatus -> {
            var rows = db.query("""
                SELECT id, rider_id, status, delivery_pin_hash, delivery_pin_salt,
                       delivery_pin_expires_at, delivery_pin_attempts
                FROM orders
                WHERE id = ?
                FOR UPDATE
                """, (rs, i) -> {
                OffsetDateTime exp = rs.getObject("delivery_pin_expires_at", OffsetDateTime.class);
                return new LockedDeliveryRow(
                    rs.getObject("rider_id", UUID.class),
                    rs.getString("status"),
                    rs.getString("delivery_pin_hash"),
                    rs.getString("delivery_pin_salt"),
                    exp == null ? null : exp.toInstant(),
                    rs.getInt("delivery_pin_attempts")
                );
            }, orderId);

            if (rows.isEmpty()) {
                return new DeliveryOutcome(DeliveryOutcomeType.NOT_FOUND, null, 0);
            }
            LockedDeliveryRow row = rows.get(0);
            if (!riderId.equals(row.riderId())) {
                return new DeliveryOutcome(DeliveryOutcomeType.FORBIDDEN, row.status(), row.attempts());
            }
            if (!"PICKED_UP".equals(row.status())) {
                return new DeliveryOutcome(DeliveryOutcomeType.ILLEGAL_TRANSITION, row.status(), row.attempts());
            }
            if (row.pinHash() == null || row.pinSalt() == null) {
                return new DeliveryOutcome(DeliveryOutcomeType.NO_ACTIVE_PIN, row.status(), row.attempts());
            }
            if (row.attempts() >= pinService.maxAttempts()) {
                TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                    @Override
                    public void afterCommit() {
                        pinService.evict(orderId);
                    }
                });
                return new DeliveryOutcome(DeliveryOutcomeType.EXHAUSTED, row.status(), row.attempts());
            }
            if (row.expiresAt() == null || !row.expiresAt().isAfter(Instant.now())) {
                TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                    @Override
                    public void afterCommit() {
                        pinService.evict(orderId);
                    }
                });
                return new DeliveryOutcome(DeliveryOutcomeType.EXPIRED, row.status(), row.attempts());
            }

            if (!pinService.matches(orderId, row.pinSalt(), row.pinHash(), rawPin)) {
                Integer updatedAttempts = db.queryForObject("""
                    UPDATE orders
                    SET delivery_pin_attempts = delivery_pin_attempts + 1
                    WHERE id = ? AND status = 'PICKED_UP'
                    RETURNING delivery_pin_attempts
                    """, Integer.class, orderId);
                int after = updatedAttempts == null ? row.attempts() + 1 : updatedAttempts;
                if (after >= pinService.maxAttempts()) {
                    TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                        @Override
                        public void afterCommit() {
                            pinService.evict(orderId);
                        }
                    });
                }
                return new DeliveryOutcome(DeliveryOutcomeType.INVALID_PIN, row.status(), after);
            }

            // Lock order: orders (already held) -> riders (releaseRiderCapacity)
            var deliveredRows = db.query("""
                UPDATE orders
                SET status = 'DELIVERED',
                    delivered_at = now(),
                    delivery_pin_hash = NULL,
                    delivery_pin_salt = NULL,
                    delivery_pin_expires_at = NULL
                WHERE id = ? AND rider_id = ? AND status = 'PICKED_UP'
                  AND delivery_pin_expires_at > now()
                  AND delivery_pin_attempts < ?
                RETURNING rider_id
                """, (rs, i) -> new RiderAssignment(rs.getObject("rider_id", UUID.class)),
                orderId, riderId, pinService.maxAttempts());
            if (deliveredRows.isEmpty()) {
                return new DeliveryOutcome(DeliveryOutcomeType.ILLEGAL_TRANSITION, row.status(), row.attempts());
            }

            releaseRiderCapacity(deliveredRows.get(0).riderId());
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    pinService.evict(orderId);
                }
            });
            events.publishEvent(new OrderUpdatedEvent(orderId));
            return new DeliveryOutcome(DeliveryOutcomeType.SUCCESS, "DELIVERED", row.attempts());
        });
        return result == null ? new DeliveryOutcome(DeliveryOutcomeType.ILLEGAL_TRANSITION, null, 0) : result;
    }

    private void checkRoleAndOwnership(OrderResponse order, AuthUser caller, OrderStatus target) {
        boolean allowed = switch (target) {
            case ACCEPTED, READY -> "RESTAURANT".equals(caller.role()) && caller.id().equals(order.restaurantId());
            case PICKED_UP, DELIVERED -> "RIDER".equals(caller.role()) && caller.id().equals(order.riderId());
            case CANCELLED -> switch (caller.role()) {
                case "CUSTOMER" -> caller.id().equals(order.customerId());
                case "RESTAURANT" -> caller.id().equals(order.restaurantId());
                case "ADMIN" -> true;
                default -> false;
            };
            case PLACED -> false;
        };
        if (!allowed) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "Not allowed to set status to " + target);
        }
    }

    private record RiderAssignment(UUID riderId) {}
    private record LockedDeliveryRow(
        UUID riderId, String status, String pinHash, String pinSalt, Instant expiresAt, int attempts
    ) {}

    private boolean hasPendingOffer(UUID orderId, UUID riderId) {
        Integer count = db.queryForObject("""
            SELECT count(*) FROM offers
            WHERE order_id = ? AND rider_id = ? AND status = 'PENDING' AND expires_at > now()
            """, Integer.class, orderId, riderId);
        return count != null && count > 0;
    }

    private int cancelOrder(UUID orderId, AuthUser caller, String reason) {
        List<RiderAssignment> rows = switch (caller.role()) {
            case "CUSTOMER" -> db.query("""
                UPDATE orders
                SET status = 'CANCELLED', cancelled_at = now(), cancel_reason = ?,
                    delivery_pin_hash = NULL, delivery_pin_salt = NULL, delivery_pin_expires_at = NULL
                WHERE id = ? AND customer_id = ? AND status IN ('PLACED', 'ACCEPTED')
                RETURNING rider_id
                """, (rs, i) -> new RiderAssignment(rs.getObject("rider_id", UUID.class)), reason, orderId, caller.id());
            case "RESTAURANT" -> db.query("""
                UPDATE orders
                SET status = 'CANCELLED', cancelled_at = now(), cancel_reason = ?,
                    delivery_pin_hash = NULL, delivery_pin_salt = NULL, delivery_pin_expires_at = NULL
                WHERE id = ? AND restaurant_id = ? AND status IN ('PLACED', 'ACCEPTED', 'READY')
                RETURNING rider_id
                """, (rs, i) -> new RiderAssignment(rs.getObject("rider_id", UUID.class)), reason, orderId, caller.id());
            case "ADMIN" -> db.query("""
                UPDATE orders
                SET status = 'CANCELLED', cancelled_at = now(), cancel_reason = ?,
                    delivery_pin_hash = NULL, delivery_pin_salt = NULL, delivery_pin_expires_at = NULL
                WHERE id = ? AND status IN ('PLACED', 'ACCEPTED', 'READY', 'PICKED_UP')
                RETURNING rider_id
                """, (rs, i) -> new RiderAssignment(rs.getObject("rider_id", UUID.class)), reason, orderId);
            default -> List.of();
        };
        if (rows.isEmpty()) return 0;

        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                pinService.evict(orderId);
            }
        });

        List<UUID> touchedOrderIds = db.query("""
            WITH base AS (
                SELECT batch_id FROM offers
                WHERE order_id = ? AND status IN ('PENDING', 'ACCEPTED')
            ),
            locked_offers AS (
                SELECT id FROM offers
                WHERE (order_id = ? AND status IN ('PENDING', 'ACCEPTED'))
                   OR (batch_id IN (SELECT batch_id FROM base WHERE batch_id IS NOT NULL)
                       AND status = 'PENDING'
                       AND EXISTS (
                           SELECT 1 FROM dispatch_batches b
                           WHERE b.id = offers.batch_id AND b.status = 'PENDING'
                       ))
                ORDER BY id ASC
                FOR UPDATE
            ),
            upd_offers AS (
                UPDATE offers f
                SET status = 'CANCELLED'
                FROM locked_offers l
                WHERE f.id = l.id AND f.status IN ('PENDING', 'ACCEPTED')
                RETURNING f.order_id, f.batch_id
            ),
            upd_batch AS (
                UPDATE dispatch_batches b
                SET status = 'CANCELLED'
                WHERE b.id IN (SELECT DISTINCT batch_id FROM upd_offers WHERE batch_id IS NOT NULL)
                  AND b.status = 'PENDING'
            )
            SELECT order_id FROM upd_offers
            """, (rs, i) -> rs.getObject("order_id", UUID.class), orderId, orderId);

        for (UUID peerOrderId : touchedOrderIds) {
            if (peerOrderId != null && !peerOrderId.equals(orderId)) {
                events.publishEvent(new OrderReadyEvent(peerOrderId));
            }
        }
        releaseRiderCapacity(rows.get(0).riderId());
        return 1;
    }

    private void releaseRiderCapacity(UUID riderId) {
        if (riderId == null) return;
        int released = db.update("""
            UPDATE riders
            SET active_orders = active_orders - 1
            WHERE user_id = ? AND active_orders > 0
            """, riderId);
        if (released > 0) {
            events.publishEvent(new RiderCapacityFreedEvent(riderId));
        }
    }

    private Optional<OrderResponse> findById(UUID id) {
        return findRowById(id).map(OrderRow::response);
    }

    private Optional<OrderRow> findRowById(UUID id) {
        var rows = db.query("""
            SELECT id, customer_id, restaurant_id, rider_id, status, total, paid_at,
                   delivery_lat, delivery_lng, items_json, created_at, accepted_at,
                   ready_at, picked_up_at, delivered_at, cancelled_at, cancel_reason, request_hash,
                   delivery_pin_expires_at, delivery_pin_attempts,
                   (SELECT f.batch_id FROM offers f
                    WHERE f.order_id = orders.id AND f.status IN ('PENDING', 'ACCEPTED')
                    LIMIT 1) AS batch_id
            FROM orders WHERE id = ?
            """, (rs, i) -> mapRow(rs), id);
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }

    private Optional<OrderRow> findRowByCustomerAndIdempotencyKey(UUID customerId, String idempotencyKey) {
        var rows = db.query("""
            SELECT id, customer_id, restaurant_id, rider_id, status, total, paid_at,
                   delivery_lat, delivery_lng, items_json, created_at, accepted_at,
                   ready_at, picked_up_at, delivered_at, cancelled_at, cancel_reason, request_hash,
                   delivery_pin_expires_at, delivery_pin_attempts,
                   NULL::uuid AS batch_id
            FROM orders WHERE customer_id = ? AND idempotency_key = ?
            """, (rs, i) -> mapRow(rs), customerId, idempotencyKey);
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }

    private OrderRow mapRow(ResultSet rs) throws SQLException {
        OffsetDateTime paidAt = rs.getObject("paid_at", OffsetDateTime.class);
        OffsetDateTime createdAt = rs.getObject("created_at", OffsetDateTime.class);
        OffsetDateTime acceptedAt = rs.getObject("accepted_at", OffsetDateTime.class);
        OffsetDateTime readyAt = rs.getObject("ready_at", OffsetDateTime.class);
        OffsetDateTime pickedUpAt = rs.getObject("picked_up_at", OffsetDateTime.class);
        OffsetDateTime deliveredAt = rs.getObject("delivered_at", OffsetDateTime.class);
        OffsetDateTime cancelledAt = rs.getObject("cancelled_at", OffsetDateTime.class);
        OffsetDateTime pinExpiresAt = rs.getObject("delivery_pin_expires_at", OffsetDateTime.class);

        OrderResponse resp = new OrderResponse(
            rs.getObject("id", UUID.class),
            rs.getObject("customer_id", UUID.class),
            rs.getObject("restaurant_id", UUID.class),
            rs.getObject("rider_id", UUID.class),
            rs.getString("status"),
            rs.getBigDecimal("total"),
            paidAt != null,
            paidAt == null ? null : paidAt.toInstant(),
            rs.getObject("delivery_lat", Double.class),
            rs.getObject("delivery_lng", Double.class),
            deserializeItems(rs.getString("items_json")),
            createdAt == null ? null : createdAt.toInstant(),
            acceptedAt == null ? null : acceptedAt.toInstant(),
            readyAt == null ? null : readyAt.toInstant(),
            pickedUpAt == null ? null : pickedUpAt.toInstant(),
            deliveredAt == null ? null : deliveredAt.toInstant(),
            cancelledAt == null ? null : cancelledAt.toInstant(),
            rs.getString("cancel_reason"),
            rs.getObject("batch_id", UUID.class),
            null,
            null
        );
        return new OrderRow(
            resp,
            rs.getString("request_hash"),
            pinExpiresAt == null ? null : pinExpiresAt.toInstant(),
            rs.getInt("delivery_pin_attempts")
        );
    }

    private static OrderResponse withDeliveryPin(OrderResponse r, String pin, Instant expiresAt) {
        return new OrderResponse(
            r.id(), r.customerId(), r.restaurantId(), r.riderId(), r.status(), r.total(), r.paid(),
            r.paidAt(), r.deliveryLat(), r.deliveryLng(), r.items(), r.createdAt(), r.acceptedAt(),
            r.readyAt(), r.pickedUpAt(), r.deliveredAt(), r.cancelledAt(), r.cancelReason(), r.batchId(),
            pin, expiresAt
        );
    }

    private static BigDecimal normalizeMoney(BigDecimal value, String fieldName) {
        if (value.stripTrailingZeros().scale() > 2) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, fieldName + " must have at most 2 decimal places");
        }
        return value.setScale(2, RoundingMode.UNNECESSARY);
    }

    private static List<OrderItem> normalizeItems(List<OrderItem> items) {
        if (items == null) return null;
        return items.stream()
            .map(i -> new OrderItem(i.name().trim(), i.quantity(), normalizeMoney(i.price(), "items.price")))
            .toList();
    }

    private String serializeItems(List<OrderItem> items) {
        if (items == null) return null;
        try {
            return mapper.writeValueAsString(items);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize order items", e);
        }
    }

    private List<OrderItem> deserializeItems(String itemsJson) {
        if (itemsJson == null) return null;
        try {
            return mapper.readValue(itemsJson, ITEM_LIST_TYPE);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to deserialize order items", e);
        }
    }

    private static String hashRequest(UUID restaurantId, BigDecimal total, Double lat, Double lng, String itemsJson) {
        String canonical = restaurantId + "|" + total.toPlainString() + "|"
            + (lat == null ? "" : lat) + "|" + (lng == null ? "" : lng) + "|"
            + (itemsJson == null ? "" : itemsJson);
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(canonical.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}

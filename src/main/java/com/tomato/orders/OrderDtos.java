package com.tomato.orders;

import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.UUID;

public final class OrderDtos {
    private OrderDtos() {}

    public enum OrderStatus {
        PLACED, ACCEPTED, READY, PICKED_UP, DELIVERED, CANCELLED;

        @JsonCreator
        public static OrderStatus fromJson(String value) {
            if (value == null) return null;
            return OrderStatus.valueOf(value.trim().toUpperCase(Locale.ROOT));
        }
    }

    public record OrderItem(
        @NotBlank @JsonAlias("title") String name,
        @Min(1) @Max(100) @JsonAlias("qty") int quantity,
        @NotNull @DecimalMin("0.01") @JsonAlias({"unit_price", "unitPrice"}) BigDecimal price
    ) {}

    public record CreateOrderRequest(
        @NotNull @JsonProperty("restaurant_id") @JsonAlias("restaurantId") UUID restaurantId,
        @DecimalMin("0.01") BigDecimal total,
        @JsonProperty("delivery_lat") @JsonAlias("deliveryLat") @DecimalMin("-90") @DecimalMax("90") Double deliveryLat,
        @JsonProperty("delivery_lng") @JsonAlias("deliveryLng") @DecimalMin("-180") @DecimalMax("180") Double deliveryLng,
        @Valid List<OrderItem> items
    ) {}

    public record UpdateOrderStatusRequest(
        @NotNull OrderStatus status,
        String reason,
        @Schema(description = "One-time 6-digit customer delivery verification PIN (required by rider when transitioning to DELIVERED)")
        @JsonProperty("delivery_pin") @JsonAlias("deliveryPin") String deliveryPin
    ) {}

    public record OrderResponse(
        UUID id,
        @JsonProperty("customer_id") UUID customerId,
        @JsonProperty("restaurant_id") UUID restaurantId,
        @JsonProperty("rider_id") UUID riderId,
        String status,
        BigDecimal total,
        boolean paid,
        @JsonProperty("paid_at") Instant paidAt,
        @JsonProperty("delivery_lat") Double deliveryLat,
        @JsonProperty("delivery_lng") Double deliveryLng,
        List<OrderItem> items,
        @JsonProperty("created_at") Instant createdAt,
        @JsonProperty("accepted_at") Instant acceptedAt,
        @JsonProperty("ready_at") Instant readyAt,
        @JsonProperty("picked_up_at") Instant pickedUpAt,
        @JsonProperty("delivered_at") Instant deliveredAt,
        @JsonProperty("cancelled_at") Instant cancelledAt,
        @JsonProperty("cancel_reason") String cancelReason,
        @JsonInclude(JsonInclude.Include.NON_NULL) @JsonProperty("batch_id") UUID batchId,
        @Schema(description = "One-time 6-digit delivery PIN exposed only to the owning customer while status is PICKED_UP")
        @JsonInclude(JsonInclude.Include.NON_NULL) @JsonProperty("delivery_pin") String deliveryPin,
        @Schema(description = "Delivery PIN expiration timestamp exposed only to the owning customer while status is PICKED_UP")
        @JsonInclude(JsonInclude.Include.NON_NULL) @JsonProperty("delivery_pin_expires_at") Instant deliveryPinExpiresAt
    ) {}
}

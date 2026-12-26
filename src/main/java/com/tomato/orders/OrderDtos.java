package com.tomato.orders;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

public final class OrderDtos {
    private OrderDtos() {}

    public enum OrderStatus {
        PLACED, ACCEPTED, READY, PICKED_UP, DELIVERED, CANCELLED
    }

    public record OrderItem(
        @NotBlank String name,
        @Min(1) @Max(100) int quantity,
        @NotNull @DecimalMin("0.01") BigDecimal price
    ) {}

    public record CreateOrderRequest(
        @NotNull @JsonProperty("restaurant_id") UUID restaurantId,
        @NotNull @DecimalMin("0.01") BigDecimal total,
        @JsonProperty("delivery_lat") @DecimalMin("-90") @DecimalMax("90") Double deliveryLat,
        @JsonProperty("delivery_lng") @DecimalMin("-180") @DecimalMax("180") Double deliveryLng,
        @Valid List<OrderItem> items
    ) {}

    public record UpdateOrderStatusRequest(
        @NotNull OrderStatus status,
        String reason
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
        @JsonProperty("cancel_reason") String cancelReason
    ) {}
}

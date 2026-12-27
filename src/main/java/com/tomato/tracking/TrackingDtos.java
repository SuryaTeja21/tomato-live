package com.tomato.tracking;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.swagger.v3.oas.annotations.media.Schema;
import java.time.Instant;
import java.util.UUID;

public final class TrackingDtos {
    private TrackingDtos() {}

    public record LatLng(double lat, double lng) {}

    public record TrackingEvent(
        @JsonProperty("order_id") UUID orderId,
        String status,
        boolean paid,
        @JsonProperty("rider_id") UUID riderId,
        @JsonProperty("rider_location") LatLng riderLocation,
        @JsonProperty("distance_km") Double distanceKm,
        @JsonProperty("eta_seconds") Integer etaSeconds,
        @JsonProperty("eta_minutes") Integer etaMinutes,
        @JsonProperty("updated_at") Instant updatedAt,
        @Schema(description = "One-time 6-digit delivery PIN exposed only to the owning customer while status is PICKED_UP")
        @JsonInclude(JsonInclude.Include.NON_NULL) @JsonProperty("delivery_pin") String deliveryPin,
        @Schema(description = "Delivery PIN expiration timestamp exposed only to the owning customer while status is PICKED_UP")
        @JsonInclude(JsonInclude.Include.NON_NULL) @JsonProperty("delivery_pin_expires_at") Instant deliveryPinExpiresAt
    ) {}
}

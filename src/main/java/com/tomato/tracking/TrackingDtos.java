package com.tomato.tracking;

import com.fasterxml.jackson.annotation.JsonProperty;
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
        @JsonProperty("updated_at") Instant updatedAt
    ) {}
}

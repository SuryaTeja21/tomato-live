package com.tomato.riders;

import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotNull;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

public final class RiderDtos {
    private RiderDtos() {}

    public record LocationPingRequest(
        @NotNull @JsonAlias("latitude") @DecimalMin("-90") @DecimalMax("90") Double lat,
        @NotNull @JsonAlias({"longitude", "lon"}) @DecimalMin("-180") @DecimalMax("180") Double lng
    ) {}

    public record LocationPingResponse(
        @JsonProperty("rider_id") UUID riderId,
        double lat,
        double lng,
        @JsonProperty("recorded_at") Instant recordedAt
    ) {}

    public record OfferSummary(
        @JsonProperty("offer_id") UUID offerId,
        @JsonProperty("order_id") UUID orderId
    ) {}

    public record RiderOffersResponse(
        List<OfferSummary> offers
    ) {}

    public record AcceptOfferResponse(
        @JsonProperty("offer_id") UUID offerId,
        @JsonProperty("order_id") UUID orderId,
        @JsonProperty("rider_id") UUID riderId,
        String status,
        @JsonInclude(JsonInclude.Include.NON_NULL) @JsonProperty("batch_id") UUID batchId,
        @JsonInclude(JsonInclude.Include.NON_NULL) @JsonProperty("order_ids") List<UUID> orderIds
    ) {}
}

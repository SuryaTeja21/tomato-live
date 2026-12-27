package com.tomato.dispatch;

import com.tomato.tracking.EtaCalculator;
import java.time.Instant;
import java.util.Comparator;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Pure deterministic local demand pressure and surge-aware scoring helpers for order prioritization
 * and rider selection. Does not modify customer pricing or payment totals.
 */
@Component
public class SurgeCalculator {
    static final double CLUSTER_RADIUS_KM = 0.5;
    private static final double SCORE_SCALE = 1_000_000.0;

    private final boolean surgeEnabled;
    private final double surgeRadiusKm;
    private final double surgeThresholdRatio;
    private final double surgeSlope;
    private final double surgeMaxMultiplier;
    private final double surgeAgeBoostPerSec;
    private final double surgeRiderPenaltyKm;

    public SurgeCalculator(
            @Value("${app.dispatch.surge-enabled:true}") boolean surgeEnabled,
            @Value("${app.dispatch.surge-radius-km:3.0}") double surgeRadiusKm,
            @Value("${app.dispatch.surge-threshold-ratio:1.0}") double surgeThresholdRatio,
            @Value("${app.dispatch.surge-slope:0.5}") double surgeSlope,
            @Value("${app.dispatch.surge-max-multiplier:3.0}") double surgeMaxMultiplier,
            @Value("${app.dispatch.surge-age-boost-per-sec:0.005}") double surgeAgeBoostPerSec,
            @Value("${app.dispatch.surge-rider-penalty-km:1.5}") double surgeRiderPenaltyKm) {
        this.surgeEnabled = surgeEnabled;
        this.surgeRadiusKm = Math.max(0.1, surgeRadiusKm);
        this.surgeThresholdRatio = Math.max(0.0, surgeThresholdRatio);
        this.surgeSlope = Math.max(0.0, surgeSlope);
        this.surgeMaxMultiplier = Math.max(1.0, surgeMaxMultiplier);
        this.surgeAgeBoostPerSec = Math.max(0.0, surgeAgeBoostPerSec);
        this.surgeRiderPenaltyKm = Math.max(0.0, surgeRiderPenaltyKm);
    }

    public boolean isSurgeEnabled() {
        return surgeEnabled;
    }

    public double surgeRadiusKm() {
        return surgeRadiusKm;
    }

    public double surgeMaxMultiplier() {
        return surgeMaxMultiplier;
    }

    /**
     * Computes deterministic local demand pressure in [1.0, surgeMaxMultiplier].
     * - 0 demand -> 1.0 (baseline).
     * - >0 demand and 0 free supply -> uses effective scarcity denominator 0.5 so higher waiting demand
     *   still ranks above 1 waiting order, bounded smoothly at surgeMaxMultiplier (no division by zero).
     */
    public double calculatePressure(int demandCount, int freeSupplyCount) {
        if (!surgeEnabled || demandCount <= 0) {
            return 1.0;
        }
        double effectiveSupply = freeSupplyCount <= 0 ? 0.5 : (double) freeSupplyCount;
        double ratio = (double) demandCount / effectiveSupply;
        if (ratio <= surgeThresholdRatio) {
            return 1.0;
        }
        return Math.min(surgeMaxMultiplier, 1.0 + (ratio - surgeThresholdRatio) * surgeSlope);
    }

    public double orderPriorityScore(double pressure, Instant readyAt, Instant now) {
        if (!surgeEnabled) {
            return 1.0;
        }
        double waitSec = (readyAt == null || now == null)
            ? 0.0
            : Math.max(0.0, (now.toEpochMilli() - readyAt.toEpochMilli()) / 1000.0);
        return pressure + waitSec * surgeAgeBoostPerSec;
    }

    public double riderEffectiveCostKm(double travelDistanceKm, double competingLocalPressure) {
        if (!surgeEnabled) {
            return travelDistanceKm;
        }
        return travelDistanceKm + surgeRiderPenaltyKm * Math.max(0.0, competingLocalPressure - 1.0);
    }

    public static long quantize(double value) {
        return Math.round(value * SCORE_SCALE);
    }

    public static boolean isCompetingHotspotOrder(
            double riderLat, double riderLng,
            double targetRestLat, double targetRestLng,
            double otherRestLat, double otherRestLng,
            double radiusKm) {
        return EtaCalculator.haversineKm(riderLat, riderLng, otherRestLat, otherRestLng) <= radiusKm
            && EtaCalculator.haversineKm(targetRestLat, targetRestLng, otherRestLat, otherRestLng) > CLUSTER_RADIUS_KM;
    }

    public record PrioritizedOrder(
        UUID orderId,
        long quantizedScore,
        long quantizedPressure,
        int demandCount,
        Instant readyAt
    ) {}

    public static final Comparator<PrioritizedOrder> ORDER_PRIORITY_COMPARATOR =
        Comparator.comparingLong(PrioritizedOrder::quantizedScore).reversed()
            .thenComparing(Comparator.comparingInt(PrioritizedOrder::demandCount).reversed())
            .thenComparing(o -> o.readyAt() == null ? Instant.MAX : o.readyAt())
            .thenComparing(PrioritizedOrder::orderId);

    public record ScoredCandidate(
        UUID riderId,
        long quantizedEffectiveCost,
        long quantizedDistanceKm,
        Long expiredAtMs
    ) {}

    public static final Comparator<ScoredCandidate> CANDIDATE_COMPARATOR =
        Comparator.comparingLong(ScoredCandidate::quantizedEffectiveCost)
            .thenComparingLong(ScoredCandidate::quantizedDistanceKm)
            .thenComparing(ScoredCandidate::riderId);
}

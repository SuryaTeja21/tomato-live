package com.tomato.ops;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tomato.riders.RiderLocationService;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

@Service
public class DelayClassificationService {
    private final JdbcTemplate db;
    private final RiderLocationService locations;
    private final long paymentDelaySec;
    private final long acceptDelaySec;
    private final long prepDelaySec;
    private final long dispatchDelaySec;
    private final long pickupDelaySec;
    private final long transitDelaySec;

    public DelayClassificationService(
            JdbcTemplate db,
            RiderLocationService locations,
            @Value("${app.ops.payment-delay-sec:180}") long paymentDelaySec,
            @Value("${app.ops.accept-delay-sec:180}") long acceptDelaySec,
            @Value("${app.ops.prep-delay-sec:900}") long prepDelaySec,
            @Value("${app.ops.dispatch-delay-sec:120}") long dispatchDelaySec,
            @Value("${app.ops.pickup-delay-sec:480}") long pickupDelaySec,
            @Value("${app.ops.transit-delay-sec:1500}") long transitDelaySec) {
        this.db = db;
        this.locations = locations;
        this.paymentDelaySec = paymentDelaySec;
        this.acceptDelaySec = acceptDelaySec;
        this.prepDelaySec = prepDelaySec;
        this.dispatchDelaySec = dispatchDelaySec;
        this.pickupDelaySec = pickupDelaySec;
        this.transitDelaySec = transitDelaySec;
    }

    public record DelayMetrics(
        @JsonProperty("paid_to_accept_sec") Long paidToAcceptSec,
        @JsonProperty("accept_to_ready_sec") Long acceptToReadySec,
        @JsonProperty("ready_to_pickup_sec") Long readyToPickupSec,
        @JsonProperty("pickup_to_deliver_sec") Long pickupToDeliverSec,
        @JsonProperty("total_age_sec") long totalAgeSec,
        @JsonProperty("expired_offers") int expiredOffers,
        @JsonProperty("pending_offers") int pendingOffers
    ) {}

    public record DelayReport(
        @JsonProperty("order_id") UUID orderId,
        String status,
        boolean delayed,
        @JsonProperty("primary_reason") String primaryReason,
        List<String> reasons,
        String summary,
        DelayMetrics metrics
    ) {}

    public record OpsDelayOverview(
        int count,
        @JsonProperty("counts_by_reason") Map<String, Integer> countsByReason,
        List<DelayReport> orders
    ) {}

    private record OrderAuditRow(
        UUID id,
        UUID riderId,
        String status,
        Instant createdAt,
        Instant paidAt,
        Instant acceptedAt,
        Instant readyAt,
        Instant pickedUpAt,
        Instant deliveredAt,
        Instant cancelledAt,
        String cancelReason,
        int expiredOffers,
        int pendingOffers
    ) {}

    public DelayReport classifyOrder(UUID orderId) {
        var rows = db.query("""
            SELECT o.id, o.rider_id, o.status, o.created_at, o.paid_at, o.accepted_at,
                   o.ready_at, o.picked_up_at, o.delivered_at, o.cancelled_at, o.cancel_reason,
                   COALESCE(f.expired_cnt, 0) AS expired_cnt,
                   COALESCE(f.pending_cnt, 0) AS pending_cnt
            FROM orders o
            LEFT JOIN (
                SELECT order_id,
                       COUNT(*) FILTER (WHERE status = 'EXPIRED') AS expired_cnt,
                       COUNT(*) FILTER (WHERE status = 'PENDING' AND expires_at > now()) AS pending_cnt
                FROM offers
                GROUP BY order_id
            ) f ON f.order_id = o.id
            WHERE o.id = ?
            """, (rs, i) -> mapAuditRow(rs), orderId);

        if (rows.isEmpty()) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Order not found");
        }
        return evaluate(rows.get(0));
    }

    public Optional<DelayReport> classifyCustomerOrder(UUID orderId, UUID customerId) {
        var rows = db.query("""
            SELECT o.id, o.rider_id, o.status, o.created_at, o.paid_at, o.accepted_at,
                   o.ready_at, o.picked_up_at, o.delivered_at, o.cancelled_at, o.cancel_reason,
                   COALESCE(f.expired_cnt, 0) AS expired_cnt,
                   COALESCE(f.pending_cnt, 0) AS pending_cnt
            FROM orders o
            LEFT JOIN (
                SELECT order_id,
                       COUNT(*) FILTER (WHERE status = 'EXPIRED') AS expired_cnt,
                       COUNT(*) FILTER (WHERE status = 'PENDING' AND expires_at > now()) AS pending_cnt
                FROM offers
                GROUP BY order_id
            ) f ON f.order_id = o.id
            WHERE o.id = ? AND o.customer_id = ?
            """, (rs, i) -> mapAuditRow(rs), orderId, customerId);

        return rows.isEmpty() ? Optional.empty() : Optional.of(evaluate(rows.get(0)));
    }

    public OpsDelayOverview listDelays(String statusFilter, boolean delayedOnly, int limit) {
        int clampedLimit = Math.max(1, Math.min(limit, 200));
        StringBuilder sql = new StringBuilder("""
            SELECT o.id, o.rider_id, o.status, o.created_at, o.paid_at, o.accepted_at,
                   o.ready_at, o.picked_up_at, o.delivered_at, o.cancelled_at, o.cancel_reason,
                   COALESCE(f.expired_cnt, 0) AS expired_cnt,
                   COALESCE(f.pending_cnt, 0) AS pending_cnt
            FROM orders o
            LEFT JOIN (
                SELECT order_id,
                       COUNT(*) FILTER (WHERE status = 'EXPIRED') AS expired_cnt,
                       COUNT(*) FILTER (WHERE status = 'PENDING' AND expires_at > now()) AS pending_cnt
                FROM offers
                GROUP BY order_id
            ) f ON f.order_id = o.id
            """);

        List<Object> params = new ArrayList<>();
        if (statusFilter != null && !statusFilter.isBlank()) {
            sql.append(" WHERE o.status = ?");
            params.add(statusFilter.trim().toUpperCase(Locale.ROOT));
        }
        sql.append(" ORDER BY o.created_at DESC LIMIT ?");
        params.add(Math.max(clampedLimit * 3, 200));

        List<OrderAuditRow> rows = db.query(sql.toString(), (rs, i) -> mapAuditRow(rs), params.toArray());
        Map<String, Integer> counts = new LinkedHashMap<>();
        List<DelayReport> reports = new ArrayList<>();

        for (OrderAuditRow row : rows) {
            DelayReport report = evaluate(row);
            if (!delayedOnly || report.delayed()) {
                counts.merge(report.primaryReason(), 1, Integer::sum);
                if (reports.size() < clampedLimit) {
                    reports.add(report);
                }
            }
        }
        return new OpsDelayOverview(reports.size(), counts, reports);
    }

    private DelayReport evaluate(OrderAuditRow r) {
        Instant now = Instant.now();
        Instant end = r.deliveredAt() != null ? r.deliveredAt()
            : (r.cancelledAt() != null ? r.cancelledAt() : now);

        Long paidToAcceptSec = diffSec(r.paidAt(), r.acceptedAt() != null ? r.acceptedAt() : ("PLACED".equals(r.status()) ? end : null));
        Long acceptToReadySec = diffSec(r.acceptedAt(), r.readyAt() != null ? r.readyAt() : ("ACCEPTED".equals(r.status()) ? end : null));
        Long readyToPickupSec = diffSec(r.readyAt(), r.pickedUpAt() != null ? r.pickedUpAt() : ("READY".equals(r.status()) ? end : null));
        Long pickupToDeliverSec = diffSec(r.pickedUpAt(), r.deliveredAt() != null ? r.deliveredAt() : ("PICKED_UP".equals(r.status()) ? end : null));
        long totalAgeSec = Math.max(0, Duration.between(r.createdAt(), end).getSeconds());

        List<String> reasons = new ArrayList<>();
        List<String> notes = new ArrayList<>();

        if ("PLACED".equals(r.status()) && r.paidAt() == null && totalAgeSec >= paymentDelaySec) {
            reasons.add("PAYMENT_PENDING");
            notes.add("Waiting for payment confirmation for " + formatDur(totalAgeSec));
        }

        if (paidToAcceptSec != null && paidToAcceptSec >= acceptDelaySec && r.paidAt() != null) {
            reasons.add("RESTAURANT_ACCEPTANCE_DELAY");
            notes.add("Restaurant acceptance took " + formatDur(paidToAcceptSec));
        }

        if (acceptToReadySec != null && acceptToReadySec >= prepDelaySec) {
            reasons.add("KITCHEN_PREP_DELAY");
            notes.add("Kitchen preparation took " + formatDur(acceptToReadySec));
        }

        if (r.expiredOffers() > 0 && ("READY".equals(r.status()) && r.riderId() == null || (readyToPickupSec != null && readyToPickupSec >= dispatchDelaySec))) {
            reasons.add("RIDER_OFFERS_EXPIRED");
            notes.add(r.expiredOffers() + " rider offer(s) expired before assignment");
        }

        if ("READY".equals(r.status()) && r.riderId() == null && r.expiredOffers() == 0 && r.pendingOffers() == 0
                && readyToPickupSec != null && readyToPickupSec >= dispatchDelaySec) {
            reasons.add("NO_AVAILABLE_RIDER");
            notes.add("No online rider with spare capacity available for " + formatDur(readyToPickupSec));
        }

        if ("READY".equals(r.status()) && r.riderId() != null && readyToPickupSec != null && readyToPickupSec >= pickupDelaySec) {
            reasons.add("RIDER_PICKUP_DELAY");
            notes.add("Assigned rider has not picked up order after " + formatDur(readyToPickupSec));
        }

        if (("READY".equals(r.status()) || "PICKED_UP".equals(r.status())) && r.riderId() != null && !locations.isOnline(r.riderId())) {
            reasons.add("RIDER_OFFLINE");
            notes.add("Assigned rider location signal is stale (>60s)");
        }

        if (pickupToDeliverSec != null && pickupToDeliverSec >= transitDelaySec) {
            reasons.add("TRANSIT_DELAY");
            notes.add("Delivery transit duration reached " + formatDur(pickupToDeliverSec));
        }

        boolean delayed = !reasons.isEmpty();
        String primaryReason;
        if (delayed) {
            primaryReason = pickPrimaryReason(r.status(), r.riderId(), reasons);
        } else if ("CANCELLED".equals(r.status())) {
            primaryReason = "CANCELLED";
            reasons.add("CANCELLED");
            notes.add(r.cancelReason() != null ? "Order cancelled: " + r.cancelReason() : "Order was cancelled");
        } else {
            primaryReason = "ON_TIME";
            reasons.add("ON_TIME");
            notes.add("Order progression is within expected thresholds");
        }

        DelayMetrics metrics = new DelayMetrics(
            paidToAcceptSec,
            acceptToReadySec,
            readyToPickupSec,
            pickupToDeliverSec,
            totalAgeSec,
            r.expiredOffers(),
            r.pendingOffers()
        );
        return new DelayReport(r.id(), r.status(), delayed, primaryReason, reasons, String.join("; ", notes), metrics);
    }

    private static String pickPrimaryReason(String status, UUID riderId, List<String> reasons) {
        if ("PLACED".equals(status)) {
            if (reasons.contains("RESTAURANT_ACCEPTANCE_DELAY")) return "RESTAURANT_ACCEPTANCE_DELAY";
            if (reasons.contains("PAYMENT_PENDING")) return "PAYMENT_PENDING";
        }
        if ("ACCEPTED".equals(status) && reasons.contains("KITCHEN_PREP_DELAY")) {
            return "KITCHEN_PREP_DELAY";
        }
        if ("READY".equals(status)) {
            if (riderId == null) {
                if (reasons.contains("RIDER_OFFERS_EXPIRED")) return "RIDER_OFFERS_EXPIRED";
                if (reasons.contains("NO_AVAILABLE_RIDER")) return "NO_AVAILABLE_RIDER";
            } else {
                if (reasons.contains("RIDER_OFFLINE")) return "RIDER_OFFLINE";
                if (reasons.contains("RIDER_PICKUP_DELAY")) return "RIDER_PICKUP_DELAY";
            }
        }
        if ("PICKED_UP".equals(status)) {
            if (reasons.contains("RIDER_OFFLINE")) return "RIDER_OFFLINE";
            if (reasons.contains("TRANSIT_DELAY")) return "TRANSIT_DELAY";
        }
        return reasons.get(0);
    }

    private static Long diffSec(Instant start, Instant end) {
        if (start == null || end == null) return null;
        return Math.max(0, Duration.between(start, end).getSeconds());
    }

    private static String formatDur(long seconds) {
        if (seconds < 60) return seconds + "s";
        long mins = seconds / 60;
        long rem = seconds % 60;
        return rem == 0 ? mins + "m" : mins + "m " + rem + "s";
    }

    private static OrderAuditRow mapAuditRow(ResultSet rs) throws SQLException {
        return new OrderAuditRow(
            rs.getObject("id", UUID.class),
            rs.getObject("rider_id", UUID.class),
            rs.getString("status"),
            toInstant(rs.getObject("created_at", OffsetDateTime.class)),
            toInstant(rs.getObject("paid_at", OffsetDateTime.class)),
            toInstant(rs.getObject("accepted_at", OffsetDateTime.class)),
            toInstant(rs.getObject("ready_at", OffsetDateTime.class)),
            toInstant(rs.getObject("picked_up_at", OffsetDateTime.class)),
            toInstant(rs.getObject("delivered_at", OffsetDateTime.class)),
            toInstant(rs.getObject("cancelled_at", OffsetDateTime.class)),
            rs.getString("cancel_reason"),
            rs.getInt("expired_cnt"),
            rs.getInt("pending_cnt")
        );
    }

    private static Instant toInstant(OffsetDateTime odt) {
        return odt == null ? null : odt.toInstant();
    }
}

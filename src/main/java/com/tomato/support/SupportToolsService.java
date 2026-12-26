package com.tomato.support;

import com.tomato.ops.DelayClassificationService;
import com.tomato.ops.DelayClassificationService.DelayReport;
import com.tomato.riders.RiderLocationService;
import com.tomato.riders.RiderLocationService.RiderPoint;
import com.tomato.tracking.EtaCalculator;
import com.tomato.tracking.EtaCalculator.EtaEstimate;
import java.time.OffsetDateTime;
import java.util.*;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

@Service
public class SupportToolsService {
    private final JdbcTemplate db;
    private final RiderLocationService locations;
    private final DelayClassificationService delays;

    public SupportToolsService(
            JdbcTemplate db,
            RiderLocationService locations,
            DelayClassificationService delays) {
        this.db = db;
        this.locations = locations;
        this.delays = delays;
    }

    public void assertOrderOwnedByCustomer(UUID orderId, UUID customerId) {
        var rows = db.queryForList("SELECT customer_id FROM orders WHERE id = ?", UUID.class, orderId);
        if (rows.isEmpty()) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Order not found");
        }
        if (!customerId.equals(rows.get(0))) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "Not allowed to access this order");
        }
    }

    public Map<String, Object> listMyOrders(UUID customerId, int limit) {
        int clamped = Math.max(1, Math.min(limit, 10));
        List<Map<String, Object>> orders = db.query("""
            SELECT o.id, o.status, o.total, (o.paid_at IS NOT NULL) AS paid, o.created_at,
                   o.rider_id, r.lat AS rest_lat, r.lng AS rest_lng,
                   COALESCE(o.delivery_lat, c.lat) AS dest_lat,
                   COALESCE(o.delivery_lng, c.lng) AS dest_lng
            FROM orders o
            JOIN users r ON r.id = o.restaurant_id
            JOIN users c ON c.id = o.customer_id
            WHERE o.customer_id = ?
            ORDER BY o.created_at DESC
            LIMIT ?
            """, (rs, i) -> {
            UUID orderId = rs.getObject("id", UUID.class);
            UUID riderId = rs.getObject("rider_id", UUID.class);
            String status = rs.getString("status");
            RiderPoint pt = riderId != null ? locations.getOnlineLocation(riderId).orElse(null) : null;
            EtaEstimate eta = EtaCalculator.compute(
                status,
                rs.getObject("rest_lat", Double.class),
                rs.getObject("rest_lng", Double.class),
                rs.getObject("dest_lat", Double.class),
                rs.getObject("dest_lng", Double.class),
                pt
            );
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("order_id", orderId.toString());
            item.put("status", status);
            item.put("total", rs.getBigDecimal("total"));
            item.put("paid", rs.getBoolean("paid"));
            item.put("created_at", rs.getObject("created_at", OffsetDateTime.class).toInstant().toString());
            item.put("eta_minutes", eta.etaMinutes());
            return item;
        }, customerId, clamped);

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("count", orders.size());
        out.put("orders", orders);
        return out;
    }

    public Map<String, Object> getOrderStatus(UUID customerId, UUID orderId) {
        var rows = db.query("""
            SELECT o.id, o.status, o.total, (o.paid_at IS NOT NULL) AS paid,
                   o.rider_id, o.created_at, o.paid_at, o.accepted_at, o.ready_at,
                   o.picked_up_at, o.delivered_at, o.cancelled_at, o.cancel_reason,
                   r.lat AS rest_lat, r.lng AS rest_lng,
                   COALESCE(o.delivery_lat, c.lat) AS dest_lat,
                   COALESCE(o.delivery_lng, c.lng) AS dest_lng
            FROM orders o
            JOIN users r ON r.id = o.restaurant_id
            JOIN users c ON c.id = o.customer_id
            WHERE o.id = ? AND o.customer_id = ?
            """, (rs, i) -> {
            UUID riderId = rs.getObject("rider_id", UUID.class);
            String status = rs.getString("status");
            RiderPoint pt = riderId != null ? locations.getOnlineLocation(riderId).orElse(null) : null;
            EtaEstimate eta = EtaCalculator.compute(
                status,
                rs.getObject("rest_lat", Double.class),
                rs.getObject("rest_lng", Double.class),
                rs.getObject("dest_lat", Double.class),
                rs.getObject("dest_lng", Double.class),
                pt
            );
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("found", true);
            m.put("order_id", rs.getObject("id", UUID.class).toString());
            m.put("status", status);
            m.put("total", rs.getBigDecimal("total"));
            m.put("paid", rs.getBoolean("paid"));
            m.put("rider_assigned", riderId != null);
            m.put("rider_online", riderId != null && pt != null);
            if (pt != null) {
                m.put("rider_location", Map.of("lat", pt.lat(), "lng", pt.lng()));
            }
            m.put("distance_km", eta.distanceKm());
            m.put("eta_seconds", eta.etaSeconds());
            m.put("eta_minutes", eta.etaMinutes());
            putTs(m, "created_at", rs.getObject("created_at", OffsetDateTime.class));
            putTs(m, "paid_at", rs.getObject("paid_at", OffsetDateTime.class));
            putTs(m, "accepted_at", rs.getObject("accepted_at", OffsetDateTime.class));
            putTs(m, "ready_at", rs.getObject("ready_at", OffsetDateTime.class));
            putTs(m, "picked_up_at", rs.getObject("picked_up_at", OffsetDateTime.class));
            putTs(m, "delivered_at", rs.getObject("delivered_at", OffsetDateTime.class));
            putTs(m, "cancelled_at", rs.getObject("cancelled_at", OffsetDateTime.class));
            if (rs.getString("cancel_reason") != null) {
                m.put("cancel_reason", rs.getString("cancel_reason"));
            }
            return m;
        }, orderId, customerId);

        if (rows.isEmpty()) {
            return Map.of("found", false, "order_id", orderId.toString(), "error", "Order not found for authenticated customer");
        }
        return rows.get(0);
    }

    public Map<String, Object> getOrderDelayAnalysis(UUID customerId, UUID orderId) {
        Optional<DelayReport> reportOpt = delays.classifyCustomerOrder(orderId, customerId);
        if (reportOpt.isEmpty()) {
            return Map.of("found", false, "order_id", orderId.toString(), "error", "Order not found for authenticated customer");
        }
        DelayReport r = reportOpt.get();
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("found", true);
        out.put("order_id", r.orderId().toString());
        out.put("status", r.status());
        out.put("delayed", r.delayed());
        out.put("primary_reason", r.primaryReason());
        out.put("reasons", r.reasons());
        out.put("summary", r.summary());
        out.put("metrics", r.metrics());
        return out;
    }

    private static void putTs(Map<String, Object> map, String key, OffsetDateTime odt) {
        if (odt != null) {
            map.put(key, odt.toInstant().toString());
        }
    }
}

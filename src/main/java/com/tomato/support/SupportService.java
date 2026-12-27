package com.tomato.support;

import com.fasterxml.jackson.databind.JsonNode;
import com.tomato.support.SupportDtos.*;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.springframework.stereotype.Service;

@Service
public class SupportService {
    private static final Pattern STATUS_ENUM_PATTERN =
        Pattern.compile("\\b(PLACED|ACCEPTED|READY|PICKED_UP|DELIVERED|CANCELLED)\\b");

    private final SupportToolsService tools;
    private final LlmClient llm;

    public SupportService(SupportToolsService tools, LlmClient llm) {
        this.tools = tools;
        this.llm = llm;
    }

    private static final class ToolTrace {
        final List<String> toolsCalled = new ArrayList<>();
        final Set<String> observedStatuses = new LinkedHashSet<>();
        UUID resolvedOrderId;
        String resolvedStatus;
        Integer resolvedEtaMinutes;
        String resolvedDelayReason;
        String resolvedDelaySummary;
        boolean resolvedPaid;
    }

    public SupportAskResponse ask(UUID customerId, SupportAskRequest req) {
        if (req.orderId() != null) {
            tools.assertOrderOwnedByCustomer(req.orderId(), customerId);
        }

        ToolTrace trace = new ToolTrace();
        trace.resolvedOrderId = req.orderId();

        String prompt = req.orderId() != null
            ? "Customer question: " + req.question() + "\nOrder ID: " + req.orderId()
            : "Customer question: " + req.question();

        Optional<String> llmAnswer = llm.askWithTools(prompt, (name, args) -> executeScopedTool(customerId, name, args, trace));

        if (llmAnswer.isPresent() && isGroundedAnswer(llmAnswer.get(), trace)) {
            return new SupportAskResponse(
                llmAnswer.get(),
                trace.resolvedOrderId,
                trace.resolvedStatus,
                trace.resolvedEtaMinutes,
                trace.resolvedDelayReason,
                List.copyOf(trace.toolsCalled),
                false
            );
        }

        // Deterministic template fallback using the exact same customer-scoped tools.
        return buildTemplateFallback(customerId, req.orderId());
    }

    private Map<String, Object> executeScopedTool(UUID customerId, String name, JsonNode args, ToolTrace trace) {
        trace.toolsCalled.add(name);
        return switch (name) {
            case "list_my_orders" -> {
                int limit = args != null && args.has("limit") ? args.get("limit").asInt(5) : 5;
                Map<String, Object> res = tools.listMyOrders(customerId, limit);
                @SuppressWarnings("unchecked")
                List<Map<String, Object>> orders = (List<Map<String, Object>>) res.get("orders");
                if (orders != null && !orders.isEmpty()) {
                    for (Map<String, Object> o : orders) {
                        Object st = o.get("status");
                        if (st != null) trace.observedStatuses.add(st.toString());
                    }
                    if (trace.resolvedOrderId == null) {
                        trace.resolvedOrderId = UUID.fromString(orders.get(0).get("order_id").toString());
                    }
                    if (trace.resolvedStatus == null) {
                        trace.resolvedStatus = orders.get(0).get("status").toString();
                        Object etaObj = orders.get(0).get("eta_minutes");
                        if (etaObj instanceof Number n) trace.resolvedEtaMinutes = n.intValue();
                        trace.resolvedPaid = Boolean.TRUE.equals(orders.get(0).get("paid"));
                    }
                }
                yield res;
            }
            case "get_order_status" -> {
                UUID orderId = parseUuid(args != null ? args.path("order_id").asText(null) : null);
                if (orderId == null) {
                    yield Map.of("found", false, "error", "Valid order_id UUID is required");
                }
                Map<String, Object> res = tools.getOrderStatus(customerId, orderId);
                if (Boolean.TRUE.equals(res.get("found"))) {
                    String status = String.valueOf(res.get("status"));
                    trace.observedStatuses.add(status);
                    trace.resolvedOrderId = orderId;
                    trace.resolvedStatus = status;
                    trace.resolvedPaid = Boolean.TRUE.equals(res.get("paid"));
                    Object etaObj = res.get("eta_minutes");
                    if (etaObj instanceof Number n) trace.resolvedEtaMinutes = n.intValue();
                }
                yield res;
            }
            case "get_order_delay_analysis" -> {
                UUID orderId = parseUuid(args != null ? args.path("order_id").asText(null) : null);
                if (orderId == null) {
                    yield Map.of("found", false, "error", "Valid order_id UUID is required");
                }
                Map<String, Object> res = tools.getOrderDelayAnalysis(customerId, orderId);
                if (Boolean.TRUE.equals(res.get("found"))) {
                    String status = String.valueOf(res.get("status"));
                    trace.observedStatuses.add(status);
                    trace.resolvedOrderId = orderId;
                    if (trace.resolvedStatus == null) trace.resolvedStatus = status;
                    trace.resolvedDelayReason = String.valueOf(res.get("primary_reason"));
                    trace.resolvedDelaySummary = String.valueOf(res.get("summary"));
                }
                yield res;
            }
            default -> Map.of("error", "Unknown tool: " + name);
        };
    }

    private static boolean isGroundedAnswer(String answer, ToolTrace trace) {
        if (trace.toolsCalled.isEmpty()) {
            return false;
        }
        Matcher m = STATUS_ENUM_PATTERN.matcher(answer);
        while (m.find()) {
            String mentioned = m.group(1);
            if (!trace.observedStatuses.contains(mentioned)) {
                return false;
            }
        }
        if (!trace.observedStatuses.isEmpty()) {
            String upper = answer.toUpperCase(Locale.ROOT);
            boolean mentionsObserved = trace.observedStatuses.stream()
                .anyMatch(s -> upper.contains(s) || upper.contains(s.replace('_', ' ')));
            boolean groundedDelayReply = trace.toolsCalled.contains("get_order_delay_analysis")
                && trace.resolvedDelayReason != null
                && !answer.isBlank()
                && (upper.contains("DELAY") || upper.contains("LATE") || upper.contains("EXPIRE")
                    || upper.contains("ON_TIME") || upper.contains("ON TIME")
                    || upper.contains(trace.resolvedDelayReason)
                    || upper.contains(trace.resolvedDelayReason.replace('_', ' ')));
            if (!mentionsObserved && !groundedDelayReply) {
                return false;
            }
        }
        return true;
    }

    private SupportAskResponse buildTemplateFallback(UUID customerId, UUID requestedOrderId) {
        ToolTrace trace = new ToolTrace();
        UUID targetOrderId = requestedOrderId;
        if (targetOrderId == null) {
            Map<String, Object> listRes = executeScopedTool(customerId, "list_my_orders", null, trace);
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> orders = (List<Map<String, Object>>) listRes.get("orders");
            if (orders == null || orders.isEmpty()) {
                return new SupportAskResponse(
                    "You do not have any orders yet, so there is no active order status to report.",
                    null,
                    null,
                    null,
                    null,
                    List.copyOf(trace.toolsCalled),
                    true
                );
            }
            targetOrderId = UUID.fromString(orders.get(0).get("order_id").toString());
        }

        Map<String, Object> statusRes = tools.getOrderStatus(customerId, targetOrderId);
        trace.toolsCalled.add("get_order_status");
        if (!Boolean.TRUE.equals(statusRes.get("found"))) {
            return new SupportAskResponse(
                "No matching order was found for your account.",
                targetOrderId,
                null,
                null,
                null,
                List.copyOf(trace.toolsCalled),
                true
            );
        }

        Map<String, Object> delayRes = tools.getOrderDelayAnalysis(customerId, targetOrderId);
        trace.toolsCalled.add("get_order_delay_analysis");

        String status = String.valueOf(statusRes.get("status"));
        boolean paid = Boolean.TRUE.equals(statusRes.get("paid"));
        Integer etaMin = statusRes.get("eta_minutes") instanceof Number n ? n.intValue() : null;
        boolean delayed = Boolean.TRUE.equals(delayRes.get("delayed"));
        String primaryReason = delayRes.get("primary_reason") == null ? "ON_TIME" : delayRes.get("primary_reason").toString();
        String summary = delayRes.get("summary") == null ? "" : delayRes.get("summary").toString();

        StringBuilder sb = new StringBuilder();
        sb.append("Order ").append(targetOrderId).append(" is currently ").append(status);
        if ("PLACED".equals(status) && !paid) {
            sb.append(" (awaiting payment confirmation)");
        } else if (paid && !"DELIVERED".equals(status) && !"CANCELLED".equals(status)) {
            sb.append(" (paid)");
        }
        sb.append(".");

        if (etaMin != null && !"DELIVERED".equals(status) && !"CANCELLED".equals(status)) {
            sb.append(" Estimated arrival is about ").append(etaMin).append(etaMin == 1 ? " minute." : " minutes.");
        }
        if (delayed) {
            sb.append(" Delay classification: ").append(primaryReason).append(" — ").append(summary).append(".");
        } else if (!"CANCELLED".equals(status)) {
            sb.append(" Status check: ").append(primaryReason).append(".");
        } else if (statusRes.get("cancel_reason") != null) {
            sb.append(" Reason: ").append(statusRes.get("cancel_reason")).append(".");
        }

        return new SupportAskResponse(
            sb.toString(),
            targetOrderId,
            status,
            etaMin,
            primaryReason,
            List.copyOf(trace.toolsCalled),
            true
        );
    }

    private static UUID parseUuid(String raw) {
        if (raw == null || raw.isBlank()) return null;
        try {
            return UUID.fromString(raw.trim());
        } catch (IllegalArgumentException e) {
            return null;
        }
    }
}

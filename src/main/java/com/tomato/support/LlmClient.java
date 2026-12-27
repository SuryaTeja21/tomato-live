package com.tomato.support;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.*;
import java.util.function.BiFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class LlmClient {
    private static final Logger log = LoggerFactory.getLogger(LlmClient.class);
    private static final int MAX_TOOL_ROUNDS = 4;

    private static final String SYSTEM_PROMPT = """
        You are Tomato Live customer support.
        Rules you MUST obey:
        1. ALWAYS call the provided tools before answering any question about an order.
        2. NEVER invent, guess, or extrapolate an order status, ETA, or delay reason.
        3. ALWAYS include the order's exact status code returned by a tool (e.g., PLACED, ACCEPTED, READY, PICKED_UP, DELIVERED, CANCELLED) in your reply, and NEVER mention any other uppercase status code unless a tool returned it.
        4. If no matching order exists for the customer, say so plainly.
        5. Keep your reply concise, accurate, and grounded in the tool output.
        """;

    private final ObjectMapper mapper;
    private final String apiKey;
    private final String provider;
    private final String geminiModel;
    private final String geminiBaseUrl;
    private final String openaiModel;
    private final String openaiBaseUrl;
    private final long timeoutMs;
    private final HttpClient http;

    public LlmClient(
            ObjectMapper mapper,
            @Value("${app.llm.api-key:}") String apiKey,
            @Value("${app.llm.provider:auto}") String provider,
            @Value("${app.llm.model:gemini-3.5-flash-lite}") String geminiModel,
            @Value("${app.llm.gemini-base-url:https://generativelanguage.googleapis.com}") String geminiBaseUrl,
            @Value("${app.llm.openai-model:gpt-4o-mini}") String openaiModel,
            @Value("${app.llm.openai-base-url:https://api.openai.com}") String openaiBaseUrl,
            @Value("${app.llm.timeout-ms:10000}") long timeoutMs) {
        this.mapper = mapper;
        this.apiKey = apiKey == null ? "" : apiKey.trim();
        this.provider = provider == null ? "auto" : provider.trim().toLowerCase(Locale.ROOT);
        this.geminiModel = geminiModel;
        this.geminiBaseUrl = stripTrailingSlash(geminiBaseUrl);
        this.openaiModel = openaiModel;
        this.openaiBaseUrl = stripTrailingSlash(openaiBaseUrl);
        this.timeoutMs = timeoutMs;
        this.http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofMillis(Math.min(timeoutMs, 3000)))
            .build();
    }

    public boolean isConfigured() {
        return !apiKey.isBlank();
    }

    public Optional<String> askWithTools(
            String userPrompt,
            BiFunction<String, JsonNode, Map<String, Object>> toolExecutor) {
        if (!isConfigured()) return Optional.empty();
        try {
            boolean useOpenAi = "openai".equals(provider) || ("auto".equals(provider) && apiKey.startsWith("sk-"));
            return useOpenAi
                ? runOpenAiLoop(userPrompt, toolExecutor)
                : runGeminiLoop(userPrompt, toolExecutor);
        } catch (Exception e) {
            log.warn("LLM request failed, using template fallback: {}", e.getMessage());
            return Optional.empty();
        }
    }

    private Optional<String> runGeminiLoop(
            String userPrompt,
            BiFunction<String, JsonNode, Map<String, Object>> toolExecutor) throws Exception {
        String url = geminiBaseUrl + "/v1beta/models/" + geminiModel + ":generateContent";
        ArrayNode contents = mapper.createArrayNode();
        contents.addObject()
            .put("role", "user")
            .putArray("parts").addObject().put("text", userPrompt);

        ArrayNode tools = buildGeminiTools();

        for (int round = 0; round < MAX_TOOL_ROUNDS; round++) {
            ObjectNode payload = mapper.createObjectNode();
            payload.putObject("systemInstruction").putArray("parts").addObject().put("text", SYSTEM_PROMPT);
            payload.set("contents", contents);
            payload.set("tools", tools);

            HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .timeout(Duration.ofMillis(timeoutMs))
                .header("Content-Type", "application/json")
                .header("x-goog-api-key", apiKey)
                .POST(HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(payload)))
                .build();

            HttpResponse<String> res = http.send(req, HttpResponse.BodyHandlers.ofString());
            if (res.statusCode() < 200 || res.statusCode() >= 300) {
                log.warn("Gemini API returned HTTP {}: {}", res.statusCode(), res.body());
                return Optional.empty();
            }

            JsonNode root = mapper.readTree(res.body());
            JsonNode candidateContent = root.path("candidates").path(0).path("content");
            JsonNode parts = candidateContent.path("parts");
            if (!parts.isArray() || parts.isEmpty()) {
                return Optional.empty();
            }

            List<JsonNode> functionCalls = new ArrayList<>();
            StringBuilder textOut = new StringBuilder();
            for (JsonNode part : parts) {
                if (part.has("functionCall")) {
                    functionCalls.add(part.get("functionCall"));
                } else if (part.has("text")) {
                    if (!textOut.isEmpty()) textOut.append("\n");
                    textOut.append(part.get("text").asText());
                }
            }

            if (functionCalls.isEmpty()) {
                String answer = textOut.toString().trim();
                return answer.isBlank() ? Optional.empty() : Optional.of(answer);
            }

            // Preserve the model turn's parts verbatim (including opaque thoughtSignature tokens).
            ObjectNode modelTurn = mapper.createObjectNode();
            modelTurn.put("role", "model");
            modelTurn.set("parts", parts.deepCopy());
            contents.add(modelTurn);
            ObjectNode toolRespTurn = contents.addObject().put("role", "user");
            ArrayNode respParts = toolRespTurn.putArray("parts");
            for (JsonNode fc : functionCalls) {
                String name = fc.path("name").asText();
                JsonNode args = fc.path("args");
                Map<String, Object> result = toolExecutor.apply(name, args);
                ObjectNode fr = respParts.addObject().putObject("functionResponse");
                fr.put("name", name);
                fr.set("response", mapper.valueToTree(result));
            }
        }
        return Optional.empty();
    }

    private Optional<String> runOpenAiLoop(
            String userPrompt,
            BiFunction<String, JsonNode, Map<String, Object>> toolExecutor) throws Exception {
        String url = openaiBaseUrl + "/v1/chat/completions";
        ArrayNode messages = mapper.createArrayNode();
        messages.addObject().put("role", "system").put("content", SYSTEM_PROMPT);
        messages.addObject().put("role", "user").put("content", userPrompt);

        ArrayNode tools = buildOpenAiTools();

        for (int round = 0; round < MAX_TOOL_ROUNDS; round++) {
            ObjectNode payload = mapper.createObjectNode();
            payload.put("model", openaiModel);
            payload.put("temperature", 0.1);
            payload.set("messages", messages);
            payload.set("tools", tools);

            HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .timeout(Duration.ofMillis(timeoutMs))
                .header("Content-Type", "application/json")
                .header("Authorization", "Bearer " + apiKey)
                .POST(HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(payload)))
                .build();

            HttpResponse<String> res = http.send(req, HttpResponse.BodyHandlers.ofString());
            if (res.statusCode() < 200 || res.statusCode() >= 300) {
                log.warn("OpenAI API returned HTTP {}", res.statusCode());
                return Optional.empty();
            }

            JsonNode root = mapper.readTree(res.body());
            JsonNode msg = root.path("choices").path(0).path("message");
            JsonNode toolCalls = msg.path("tool_calls");
            if (!toolCalls.isArray() || toolCalls.isEmpty()) {
                String answer = msg.path("content").asText("").trim();
                return answer.isBlank() ? Optional.empty() : Optional.of(answer);
            }

            messages.add(msg);
            for (JsonNode tc : toolCalls) {
                String id = tc.path("id").asText();
                String name = tc.path("function").path("name").asText();
                String rawArgs = tc.path("function").path("arguments").asText("{}");
                JsonNode args = mapper.readTree(rawArgs.isBlank() ? "{}" : rawArgs);
                Map<String, Object> result = toolExecutor.apply(name, args);
                messages.addObject()
                    .put("role", "tool")
                    .put("tool_call_id", id)
                    .put("content", mapper.writeValueAsString(result));
            }
        }
        return Optional.empty();
    }

    private ArrayNode buildGeminiTools() {
        ArrayNode tools = mapper.createArrayNode();
        ArrayNode decls = tools.addObject().putArray("functionDeclarations");

        ObjectNode listDecl = decls.addObject();
        listDecl.put("name", "list_my_orders");
        listDecl.put("description", "List recent orders belonging to the authenticated customer.");
        ObjectNode listParams = listDecl.putObject("parameters").put("type", "OBJECT");
        listParams.putObject("properties").putObject("limit")
            .put("type", "INTEGER")
            .put("description", "Max orders to return (1-10).");

        ObjectNode statusDecl = decls.addObject();
        statusDecl.put("name", "get_order_status");
        statusDecl.put("description", "Get live status, timestamps, rider location, and ETA for one of the customer's orders.");
        ObjectNode statusParams = statusDecl.putObject("parameters").put("type", "OBJECT");
        statusParams.putObject("properties").putObject("order_id")
            .put("type", "STRING")
            .put("description", "UUID of the order.");
        statusParams.putArray("required").add("order_id");

        ObjectNode delayDecl = decls.addObject();
        delayDecl.put("name", "get_order_delay_analysis");
        delayDecl.put("description", "Classify why an order is delayed or whether it is on time using real timestamps and dispatch data.");
        ObjectNode delayParams = delayDecl.putObject("parameters").put("type", "OBJECT");
        delayParams.putObject("properties").putObject("order_id")
            .put("type", "STRING")
            .put("description", "UUID of the order.");
        delayParams.putArray("required").add("order_id");

        return tools;
    }

    private ArrayNode buildOpenAiTools() {
        ArrayNode tools = mapper.createArrayNode();
        for (JsonNode decl : buildGeminiTools().get(0).get("functionDeclarations")) {
            ObjectNode fn = tools.addObject().put("type", "function").putObject("function");
            fn.put("name", decl.get("name").asText());
            fn.put("description", decl.get("description").asText());
            ObjectNode params = fn.putObject("parameters");
            params.put("type", "object");
            ObjectNode props = params.putObject("properties");
            decl.path("parameters").path("properties").properties().forEach(e -> {
                ObjectNode p = props.putObject(e.getKey());
                p.put("type", e.getValue().get("type").asText().toLowerCase(Locale.ROOT));
                if (e.getValue().has("description")) {
                    p.put("description", e.getValue().get("description").asText());
                }
            });
            if (decl.path("parameters").has("required")) {
                params.set("required", decl.path("parameters").get("required"));
            }
        }
        return tools;
    }

    private static String stripTrailingSlash(String s) {
        if (s == null) return "";
        return s.endsWith("/") ? s.substring(0, s.length() - 1) : s;
    }
}

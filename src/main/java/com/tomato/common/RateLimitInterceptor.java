package com.tomato.common;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

@Component
public class RateLimitInterceptor implements HandlerInterceptor {
    private static final long WINDOW_MS = 60_000L;
    private static final int PRUNE_THRESHOLD = 4096;

    private final ObjectMapper mapper;
    private final int authPerMinute;
    private final int supportPerMinute;
    private final ConcurrentHashMap<String, Deque<Long>> buckets = new ConcurrentHashMap<>();

    public RateLimitInterceptor(
            ObjectMapper mapper,
            @Value("${app.rate-limit.auth-per-minute:30}") int authPerMinute,
            @Value("${app.rate-limit.support-per-minute:20}") int supportPerMinute) {
        this.mapper = mapper;
        this.authPerMinute = authPerMinute;
        this.supportPerMinute = supportPerMinute;
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) throws IOException {
        String path = request.getRequestURI();
        if (path.startsWith("/api/auth/")) {
            String clientIp = resolveClientIp(request);
            return enforce("auth:" + clientIp, authPerMinute, response);
        }
        if ("/api/support/ask".equals(path)) {
            Authentication auth = SecurityContextHolder.getContext().getAuthentication();
            if (auth != null && auth.isAuthenticated() && auth.getPrincipal() instanceof Jwt jwt
                    && "CUSTOMER".equals(jwt.getClaimAsString("role"))) {
                return enforce("support:" + jwt.getSubject(), supportPerMinute, response);
            }
        }
        return true;
    }

    static String resolveClientIp(HttpServletRequest request) {
        String cfIp = request.getHeader("CF-Connecting-IP");
        if (isValidIpToken(cfIp)) {
            return cfIp.trim();
        }
        String xff = request.getHeader("X-Forwarded-For");
        if (xff != null && !xff.isBlank()) {
            int comma = xff.indexOf(',');
            String first = (comma >= 0 ? xff.substring(0, comma) : xff).trim();
            if (isValidIpToken(first)) {
                return first;
            }
        }
        String remote = request.getRemoteAddr();
        return remote == null || remote.isBlank() ? "unknown" : remote.trim();
    }

    private static boolean isValidIpToken(String raw) {
        if (raw == null) return false;
        String trimmed = raw.trim();
        return !trimmed.isEmpty() && trimmed.length() <= 64 && !"unknown".equalsIgnoreCase(trimmed);
    }

    private boolean enforce(String key, int limit, HttpServletResponse response) throws IOException {
        if (limit <= 0) return true;
        long now = System.currentTimeMillis();
        if (buckets.size() > PRUNE_THRESHOLD) {
            pruneExpired(now);
        }

        Deque<Long> deque = buckets.computeIfAbsent(key, k -> new ArrayDeque<>());
        long retryAfterSec = 0;
        boolean allowed;
        synchronized (deque) {
            while (!deque.isEmpty() && now - deque.peekFirst() >= WINDOW_MS) {
                deque.pollFirst();
            }
            if (deque.size() < limit) {
                deque.addLast(now);
                allowed = true;
            } else {
                long oldest = deque.peekFirst();
                long waitMs = Math.max(1000L, (oldest + WINDOW_MS) - now);
                retryAfterSec = (waitMs + 999L) / 1000L;
                allowed = false;
            }
        }

        if (!allowed) {
            response.setStatus(429);
            response.setHeader("Retry-After", String.valueOf(retryAfterSec));
            response.setContentType(MediaType.APPLICATION_JSON_VALUE);
            mapper.writeValue(response.getOutputStream(),
                ApiError.of("TOO_MANY_REQUESTS", "Rate limit exceeded. Try again later."));
            return false;
        }
        return true;
    }

    private void pruneExpired(long now) {
        Iterator<Map.Entry<String, Deque<Long>>> it = buckets.entrySet().iterator();
        while (it.hasNext()) {
            Deque<Long> deque = it.next().getValue();
            synchronized (deque) {
                while (!deque.isEmpty() && now - deque.peekFirst() >= WINDOW_MS) {
                    deque.pollFirst();
                }
                if (deque.isEmpty()) {
                    it.remove();
                }
            }
        }
    }
}

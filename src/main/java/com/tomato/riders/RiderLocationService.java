package com.tomato.riders;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.data.geo.*;
import org.springframework.data.redis.connection.RedisGeoCommands;
import org.springframework.data.redis.core.RedisOperations;
import org.springframework.data.redis.core.SessionCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.domain.geo.GeoReference;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

@Service
public class RiderLocationService {
    public static final String GEO_KEY = "riders:geo";
    public static final String LAST_SEEN_KEY = "riders:last_seen";
    private static final double MAX_GEO_LAT = 85.05112878;

    private final StringRedisTemplate redis;
    private final JdbcTemplate db;
    private final ApplicationEventPublisher events;
    private final long offlineAfterMs;
    private final Set<UUID> verifiedRiders = ConcurrentHashMap.newKeySet();

    public record RiderPoint(double lat, double lng) {}
    public record NearbyRider(UUID riderId, double distanceKm, double lat, double lng) {}

    public RiderLocationService(
            StringRedisTemplate redis,
            JdbcTemplate db,
            ApplicationEventPublisher events,
            @Value("${app.dispatch.offline-after-ms:60000}") long offlineAfterMs) {
        this.redis = redis;
        this.db = db;
        this.events = events;
        this.offlineAfterMs = offlineAfterMs;
    }

    @SuppressWarnings("unchecked")
    public Instant recordPing(UUID riderId, double lat, double lng) {
        if (Math.abs(lat) > MAX_GEO_LAT) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "lat must be within [-85.051128, 85.051128] for GEO indexing");
        }
        ensureRiderExists(riderId);

        long nowMs = System.currentTimeMillis();
        String member = riderId.toString();
        List<Object> pipeRes = redis.executePipelined(new SessionCallback<>() {
            @Override
            public Object execute(RedisOperations ops) {
                ops.opsForGeo().add(GEO_KEY, new Point(lng, lat), member);
                ops.opsForZSet().add(LAST_SEEN_KEY, member, (double) nowMs);
                return null;
            }
        });
        events.publishEvent(new RiderMovedEvent(riderId, lat, lng));
        if (pipeRes != null && pipeRes.size() > 1 && Boolean.TRUE.equals(pipeRes.get(1))) {
            events.publishEvent(new RiderOnlineEvent(riderId));
        }
        return Instant.ofEpochMilli(nowMs);
    }

    public List<NearbyRider> findNearestOnlineRiders(double lat, double lng, double radiusKm, int limit) {
        GeoResults<RedisGeoCommands.GeoLocation<String>> results = redis.opsForGeo().search(
            GEO_KEY,
            GeoReference.fromCoordinate(lng, lat),
            new Distance(radiusKm, Metrics.KILOMETERS),
            RedisGeoCommands.GeoSearchCommandArgs.newGeoSearchArgs()
                .sortAscending()
                .includeCoordinates()
                .includeDistance()
                .limit(limit)
        );
        if (results == null || results.getContent().isEmpty()) {
            return List.of();
        }

        List<GeoResult<RedisGeoCommands.GeoLocation<String>>> content = results.getContent();
        List<String> members = content.stream().map(r -> r.getContent().getName()).toList();
        List<Object> rawScores = redis.executePipelined(new SessionCallback<>() {
            @Override
            @SuppressWarnings("unchecked")
            public Object execute(RedisOperations ops) {
                for (String m : members) {
                    ops.opsForZSet().score(LAST_SEEN_KEY, m);
                }
                return null;
            }
        });

        long cutoffMs = System.currentTimeMillis() - offlineAfterMs;
        List<NearbyRider> online = new ArrayList<>();
        for (int i = 0; i < content.size(); i++) {
            Object scoreObj = i < rawScores.size() ? rawScores.get(i) : null;
            if (!(scoreObj instanceof Double lastSeen) || lastSeen < cutoffMs) {
                continue;
            }
            var item = content.get(i);
            Point pt = item.getContent().getPoint();
            double distKm = item.getDistance() != null ? item.getDistance().getValue() : 0.0;
            online.add(new NearbyRider(
                UUID.fromString(item.getContent().getName()),
                distKm,
                pt != null ? pt.getY() : 0.0,
                pt != null ? pt.getX() : 0.0
            ));
        }
        return online;
    }

    public Optional<RiderPoint> getOnlineLocation(UUID riderId) {
        Double lastSeen = redis.opsForZSet().score(LAST_SEEN_KEY, riderId.toString());
        if (lastSeen == null || lastSeen < System.currentTimeMillis() - offlineAfterMs) {
            return Optional.empty();
        }
        List<Point> points = redis.opsForGeo().position(GEO_KEY, riderId.toString());
        if (points == null || points.isEmpty() || points.get(0) == null) {
            return Optional.empty();
        }
        Point pt = points.get(0);
        return Optional.of(new RiderPoint(pt.getY(), pt.getX()));
    }

    public boolean isOnline(UUID riderId) {
        Double lastSeen = redis.opsForZSet().score(LAST_SEEN_KEY, riderId.toString());
        return lastSeen != null && lastSeen >= System.currentTimeMillis() - offlineAfterMs;
    }

    @SuppressWarnings("unchecked")
    public int pruneOfflineRiders() {
        long cutoffMs = System.currentTimeMillis() - offlineAfterMs;
        Set<String> stale = redis.opsForZSet().rangeByScore(LAST_SEEN_KEY, Double.NEGATIVE_INFINITY, (double) (cutoffMs - 1));
        if (stale == null || stale.isEmpty()) {
            return 0;
        }
        String[] members = stale.toArray(String[]::new);
        redis.executePipelined(new SessionCallback<>() {
            @Override
            public Object execute(RedisOperations ops) {
                ops.opsForGeo().remove(GEO_KEY, (Object[]) members);
                ops.opsForZSet().remove(LAST_SEEN_KEY, (Object[]) members);
                return null;
            }
        });
        return members.length;
    }

    private void ensureRiderExists(UUID riderId) {
        if (verifiedRiders.contains(riderId)) {
            return;
        }
        Integer count = db.queryForObject("SELECT count(*) FROM riders WHERE user_id = ?", Integer.class, riderId);
        if (count == null || count == 0) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Rider not found");
        }
        verifiedRiders.add(riderId);
    }
}

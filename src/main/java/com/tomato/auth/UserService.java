package com.tomato.auth;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.security.oauth2.jose.jws.MacAlgorithm;
import org.springframework.security.oauth2.jwt.*;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class UserService {
    private final JdbcTemplate db;
    private final JwtEncoder encoder;

    UserService(JdbcTemplate db, JwtEncoder encoder) {
        this.db = db;
        this.encoder = encoder;
    }

    @Transactional
    public UUID create(String role, String email, String passwordHash, Double lat, Double lng, int capacity) {
        UUID id = UUID.randomUUID();
        db.update("INSERT INTO users(id, role, email, password_hash, lat, lng) VALUES (?,?,?,?,?,?)",
                  id, role, email, passwordHash, lat, lng);
        if (role.equals("RIDER")) {
            db.update("INSERT INTO riders(user_id, capacity) VALUES (?,?)", id, capacity);
        }
        return id;
    }

    public String token(UUID id, String role) {
        Instant now = Instant.now();
        var claims = JwtClaimsSet.builder()
            .subject(id.toString()).claim("role", role)
            .issuedAt(now).expiresAt(now.plus(Duration.ofHours(24)))
            .build();
        var header = JwsHeader.with(MacAlgorithm.HS256).build();
        return encoder.encode(JwtEncoderParameters.from(header, claims)).getTokenValue();
    }
}

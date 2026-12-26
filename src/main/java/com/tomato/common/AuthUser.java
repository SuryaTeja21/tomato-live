package com.tomato.common;

import java.util.UUID;
import org.springframework.security.oauth2.jwt.Jwt;

public record AuthUser(UUID id, String role) {
    public static AuthUser from(Jwt jwt) {
        return new AuthUser(UUID.fromString(jwt.getSubject()), jwt.getClaimAsString("role"));
    }
}

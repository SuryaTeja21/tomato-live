package com.tomato.auth;

import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import java.util.Map;
import java.util.UUID;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/auth")
public class AuthController {
    private final UserService users;
    private final JdbcTemplate db;
    private final PasswordEncoder passwords;

    AuthController(UserService users, JdbcTemplate db, PasswordEncoder passwords) {
        this.users = users;
        this.db = db;
        this.passwords = passwords;
    }

    record Register(@NotBlank @Email String email,
                    @NotBlank @Size(min = 8, max = 72) String password,
                    @NotNull @Pattern(regexp = "CUSTOMER|RESTAURANT|RIDER") String role,
                    @NotNull @DecimalMin("-90") @DecimalMax("90") Double lat,
                    @NotNull @DecimalMin("-180") @DecimalMax("180") Double lng) {}

    record Login(@NotBlank String email, @NotBlank String password) {}

    @PostMapping("/register")
    @ResponseStatus(HttpStatus.CREATED)
    Map<String, Object> register(@Valid @RequestBody Register r) {
        UUID id = users.create(r.role(), r.email().toLowerCase(), passwords.encode(r.password()), r.lat(), r.lng(), 2);
        return Map.of("id", id, "token", users.token(id, r.role()));
    }

    @PostMapping("/login")
    Map<String, Object> login(@Valid @RequestBody Login r) {
        var rows = db.queryForList("SELECT id, role, password_hash FROM users WHERE email = ?", r.email().toLowerCase());
        if (rows.isEmpty() || !passwords.matches(r.password(), (String) rows.get(0).get("password_hash"))) {
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "Wrong email or password");
        }
        UUID id = (UUID) rows.get(0).get("id");
        return Map.of("id", id, "token", users.token(id, (String) rows.get(0).get("role")));
    }

    // Admin cannot self-register; it is created from env variables at startup.
    @Bean
    ApplicationRunner seedAdmin(@org.springframework.beans.factory.annotation.Value("${app.admin-email}") String email,
                                @org.springframework.beans.factory.annotation.Value("${app.admin-password}") String password) {
        return args -> {
            if (email.isBlank() || password.isBlank()) return;
            Integer n = db.queryForObject("SELECT count(*) FROM users WHERE email = ?", Integer.class, email.toLowerCase());
            if (n == 0) users.create("ADMIN", email.toLowerCase(), passwords.encode(password), null, null, 0);
        };
    }
}

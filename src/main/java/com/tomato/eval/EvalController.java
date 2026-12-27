package com.tomato.eval;

import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.tomato.auth.UserService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import java.util.*;
import java.util.stream.IntStream;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.*;

@RestController
@ConditionalOnProperty(name = "app.eval-enabled", havingValue = "true")
public class EvalController {
    private final UserService users;

    EvalController(UserService users) { this.users = users; }

    record Point(@NotNull @DecimalMin("-90") @DecimalMax("90") Double lat,
                 @NotNull @DecimalMin("-180") @DecimalMax("180") Double lng) {}

    record Request(@Min(0) @Max(500) int riders,
                   @Min(0) @Max(500) int restaurants,
                   @Min(0) @Max(500) int customers,
                   @NotNull @Valid Point near,
                   @JsonProperty("rider_capacity") @JsonAlias("riderCapacity") @Min(1) @Max(10) Integer riderCapacity) {}

    @PostMapping("/api/eval/actors")
    Map<String, Object> actors(@Valid @RequestBody Request r) {
        int capacity = r.riderCapacity() == null ? 2 : r.riderCapacity();
        return Map.of(
            "riders", make("RIDER", r.riders(), r.near(), capacity),
            "restaurants", make("RESTAURANT", r.restaurants(), r.near(), capacity),
            "customers", make("CUSTOMER", r.customers(), r.near(), capacity));
    }

    private List<Map<String, Object>> make(String role, int count, Point p, int capacity) {
        return IntStream.range(0, count).mapToObj(i -> {
            UUID id = users.create(role, null, null, p.lat(), p.lng(), capacity);
            Map<String, Object> actor = new LinkedHashMap<>();
            actor.put("id", id);
            actor.put("token", users.token(id, role));
            if (role.equals("RIDER")) actor.put("capacity", capacity);
            return actor;
        }).toList();
    }
}

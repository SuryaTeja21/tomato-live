package com.tomato.support;

import com.tomato.common.AuthUser;
import com.tomato.support.SupportDtos.*;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import jakarta.validation.Valid;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/support")
@SecurityRequirement(name = "bearerAuth")
public class SupportController {
    private final SupportService support;

    public SupportController(SupportService support) {
        this.support = support;
    }

    @PostMapping("/ask")
    @PreAuthorize("hasRole('CUSTOMER')")
    public SupportAskResponse ask(
            @AuthenticationPrincipal Jwt jwt,
            @Valid @RequestBody SupportAskRequest req) {
        return support.ask(AuthUser.from(jwt).id(), req);
    }
}

package com.tomato.riders;

import com.tomato.common.AuthUser;
import com.tomato.dispatch.DispatchService;
import com.tomato.riders.RiderDtos.*;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import jakarta.validation.Valid;
import java.time.Instant;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/riders")
@SecurityRequirement(name = "bearerAuth")
public class RiderController {
    private final RiderLocationService locations;
    private final DispatchService dispatch;

    public RiderController(RiderLocationService locations, DispatchService dispatch) {
        this.locations = locations;
        this.dispatch = dispatch;
    }

    @PostMapping("/{id}/location")
    @PreAuthorize("hasRole('RIDER')")
    public LocationPingResponse updateLocation(
            @AuthenticationPrincipal Jwt jwt,
            @PathVariable UUID id,
            @Valid @RequestBody LocationPingRequest req) {
        AuthUser caller = AuthUser.from(jwt);
        if (!caller.id().equals(id)) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "Not allowed to update another rider's location");
        }
        Instant recordedAt = locations.recordPing(id, req.lat(), req.lng());
        return new LocationPingResponse(id, req.lat(), req.lng(), recordedAt);
    }

    @GetMapping("/{id}/offers")
    @PreAuthorize("hasAnyRole('RIDER','ADMIN')")
    public RiderOffersResponse listOffers(
            @AuthenticationPrincipal Jwt jwt,
            @PathVariable UUID id) {
        AuthUser caller = AuthUser.from(jwt);
        if ("RIDER".equals(caller.role()) && !caller.id().equals(id)) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "Not allowed to view another rider's offers");
        }
        return dispatch.getOffersForRider(id);
    }

    @PostMapping("/{id}/offers/{offerId}/accept")
    @PreAuthorize("hasRole('RIDER')")
    public AcceptOfferResponse acceptOffer(
            @AuthenticationPrincipal Jwt jwt,
            @PathVariable UUID id,
            @PathVariable UUID offerId) {
        AuthUser caller = AuthUser.from(jwt);
        if (!caller.id().equals(id)) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "Not allowed to accept offers for another rider");
        }
        return dispatch.acceptOffer(id, offerId);
    }
}

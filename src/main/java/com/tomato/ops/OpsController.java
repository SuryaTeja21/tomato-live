package com.tomato.ops;

import com.tomato.ops.DelayClassificationService.DelayReport;
import com.tomato.ops.DelayClassificationService.OpsDelayOverview;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import java.util.UUID;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/ops")
@PreAuthorize("hasRole('ADMIN')")
@SecurityRequirement(name = "bearerAuth")
public class OpsController {
    private final DelayClassificationService delays;

    public OpsController(DelayClassificationService delays) {
        this.delays = delays;
    }

    @GetMapping("/delays")
    public OpsDelayOverview listDelays(
            @RequestParam(required = false) String status,
            @RequestParam(name = "delayed_only", defaultValue = "true") boolean delayedOnly,
            @RequestParam(defaultValue = "50") int limit) {
        return delays.listDelays(status, delayedOnly, limit);
    }

    @GetMapping("/orders/{id}/delay")
    public DelayReport getOrderDelay(@PathVariable UUID id) {
        return delays.classifyOrder(id);
    }
}

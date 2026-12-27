package com.tomato.support;

import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import java.util.List;
import java.util.UUID;

public final class SupportDtos {
    private SupportDtos() {}

    public record SupportAskRequest(
        @NotBlank @Size(max = 1000) @JsonAlias({"message", "prompt", "query"}) String question,
        @JsonProperty("order_id") @JsonAlias("orderId") UUID orderId
    ) {}

    public record SupportAskResponse(
        String answer,
        @JsonProperty("order_id") UUID orderId,
        String status,
        @JsonProperty("eta_minutes") Integer etaMinutes,
        @JsonProperty("delay_reason") String delayReason,
        @JsonProperty("tools_called") List<String> toolsCalled,
        boolean fallback
    ) {}
}

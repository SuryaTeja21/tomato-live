package com.tomato.orders;

import java.util.UUID;

public record OrderReadyEvent(UUID orderId) {}

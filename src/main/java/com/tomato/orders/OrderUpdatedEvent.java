package com.tomato.orders;

import java.util.UUID;

public record OrderUpdatedEvent(UUID orderId) {}

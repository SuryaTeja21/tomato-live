package com.tomato.riders;

import java.util.UUID;

public record RiderMovedEvent(UUID riderId, double lat, double lng) {}

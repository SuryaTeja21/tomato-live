package com.tomato.tracking;

import com.tomato.riders.RiderLocationService.RiderPoint;

public final class EtaCalculator {
    private static final double EARTH_RADIUS_KM = 6371.0;
    private static final double AVG_SPEED_KMH = 25.0;

    private EtaCalculator() {}

    public record EtaEstimate(Double distanceKm, Integer etaSeconds, Integer etaMinutes) {}

    public static EtaEstimate compute(
            String status,
            Double restLat,
            Double restLng,
            Double destLat,
            Double destLng,
            RiderPoint riderLoc) {
        if ("DELIVERED".equals(status)) {
            return new EtaEstimate(0.0, 0, 0);
        }
        if ("CANCELLED".equals(status)) {
            return new EtaEstimate(null, null, null);
        }

        double legRestToDestKm = (restLat != null && restLng != null && destLat != null && destLng != null)
            ? haversineKm(restLat, restLng, destLat, destLng)
            : 2.0;

        int seconds;
        double remainingKm;

        switch (status) {
            case "PLACED" -> {
                remainingKm = legRestToDestKm;
                seconds = 600 + travelSeconds(legRestToDestKm);
            }
            case "ACCEPTED" -> {
                remainingKm = legRestToDestKm;
                seconds = 360 + travelSeconds(legRestToDestKm);
            }
            case "READY" -> {
                if (riderLoc != null && restLat != null && restLng != null) {
                    double toRestKm = haversineKm(riderLoc.lat(), riderLoc.lng(), restLat, restLng);
                    remainingKm = toRestKm + legRestToDestKm;
                    seconds = travelSeconds(toRestKm) + 60 + travelSeconds(legRestToDestKm);
                } else {
                    remainingKm = legRestToDestKm;
                    seconds = 150 + travelSeconds(legRestToDestKm);
                }
            }
            case "PICKED_UP" -> {
                if (riderLoc != null && destLat != null && destLng != null) {
                    remainingKm = haversineKm(riderLoc.lat(), riderLoc.lng(), destLat, destLng);
                    seconds = Math.max(15, travelSeconds(remainingKm));
                } else {
                    remainingKm = legRestToDestKm;
                    seconds = Math.max(60, travelSeconds(legRestToDestKm));
                }
            }
            default -> {
                remainingKm = legRestToDestKm;
                seconds = 300 + travelSeconds(legRestToDestKm);
            }
        }

        double roundedKm = Math.round(remainingKm * 100.0) / 100.0;
        int etaMinutes = seconds <= 0 ? 0 : (int) Math.ceil(seconds / 60.0);
        return new EtaEstimate(roundedKm, seconds, etaMinutes);
    }

    public static int travelSeconds(double km) {
        return (int) Math.round((km / AVG_SPEED_KMH) * 3600.0);
    }

    public static double haversineKm(double lat1, double lng1, double lat2, double lng2) {
        double dLat = Math.toRadians(lat2 - lat1);
        double dLng = Math.toRadians(lng2 - lng1);
        double a = Math.sin(dLat / 2) * Math.sin(dLat / 2)
            + Math.cos(Math.toRadians(lat1)) * Math.cos(Math.toRadians(lat2))
            * Math.sin(dLng / 2) * Math.sin(dLng / 2);
        return EARTH_RADIUS_KM * 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
    }
}

package com.streamcraft.service.scheduler;

import java.io.Serializable;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.List;

public record InspectionPlan(Scope scope, Long pipelineId, Frequency frequency, Integer hour, int minute, String zone)
        implements Serializable {
    public enum Scope { PLATFORM, PIPELINE }
    public enum Frequency { DAILY, WEEKDAYS, HOURLY }

    public InspectionPlan {
        if (scope == null || (scope == Scope.PIPELINE) != (pipelineId != null)
                || (pipelineId != null && pipelineId <= 0)) {
            throw new IllegalArgumentException("Invalid inspection scope");
        }
        if (frequency == null || (frequency == Frequency.HOURLY) != (hour == null)
                || (hour != null && (hour < 0 || hour > 23)) || minute < 0 || minute > 59) {
            throw new IllegalArgumentException("Invalid inspection time");
        }
        if (zone == null) zone = "Asia/Shanghai";
        if (!ZoneId.getAvailableZoneIds().contains(zone)) {
            throw new IllegalArgumentException("Invalid inspection zone");
        }
    }

    public List<Instant> nextThree(Instant after) {
        Instant first = next(after);
        Instant second = next(first);
        return List.of(first, second, next(second));
    }

    Instant next(Instant after) {
        ZoneId zoneId = ZoneId.of(zone);
        LocalDateTime candidate = LocalDateTime.ofInstant(after, zoneId).withMinute(minute).withSecond(0).withNano(0);
        if (hour != null) candidate = candidate.withHour(hour);
        while (true) {
            if (frequency != Frequency.WEEKDAYS || candidate.getDayOfWeek().getValue() <= 5) {
                // Skip gaps and use only the earlier offset when a local time occurs twice.
                var offsets = zoneId.getRules().getValidOffsets(candidate);
                if (!offsets.isEmpty()) {
                    Instant due = candidate.toInstant(offsets.get(0));
                    if (due.isAfter(after)) return due;
                }
            }
            candidate = frequency == Frequency.HOURLY ? candidate.plusHours(1) : candidate.plusDays(1);
        }
    }
}

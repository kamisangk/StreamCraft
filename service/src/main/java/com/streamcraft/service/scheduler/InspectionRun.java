package com.streamcraft.service.scheduler;

import java.time.Instant;

public record InspectionRun(String id, String scheduleId, long revision, Instant dueAt, boolean manual,
                            String status, InspectionReport report) {}

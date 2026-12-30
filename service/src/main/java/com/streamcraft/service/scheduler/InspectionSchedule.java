package com.streamcraft.service.scheduler;

import java.time.Instant;

public record InspectionSchedule(String id, InspectionPlan plan, long revision, boolean enabled, Instant nextDue) {}

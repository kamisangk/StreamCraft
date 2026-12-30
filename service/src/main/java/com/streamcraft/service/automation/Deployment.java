package com.streamcraft.service.automation;

import java.util.List;

/** Browser projection. The private submission token, credentials and raw process output stay out. */
public record Deployment(String deploymentId, Long pipelineId, long baseRevision, String jobId,
                         String phase, String reason, String rawState, long updatedAt, ReleasePlan.Review review,
                         List<Event> events, String planId, int parallelism, String priorState, String priorJobId,
                         ReleasePlan.Mode mode, Long recoveryRevision, String fromThreshold, String toThreshold,
                         String savepoint, String triggerId, String oldState) {
    public record Event(long at, String phase, String reason, String rawState) {}
}

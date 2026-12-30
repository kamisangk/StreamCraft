package com.streamcraft.service.automation;

import java.io.Serializable;

/** Internal authorization input. Only the projection below may cross the browser boundary. */
public record ReleasePlan(String planId, String planRevision, String owner, Long pipelineId, long baseRevision,
                          String targetFingerprint, String priorJobId, String priorState, String lastDeploymentId,
                          int parallelism, String namespace, long expiresAt, Review review) implements Serializable {
    public record Review(String target, String sourcePosition, String outputPolicy, String change) implements Serializable {}

    record View(String planId, String planRevision, Long pipelineId, long baseRevision, String priorJobId,
                String priorState, int parallelism, long expiresAt, Review review) {}

    View view() {
        return new View(planId, planRevision, pipelineId, baseRevision, priorJobId, priorState, parallelism, expiresAt, review);
    }
}

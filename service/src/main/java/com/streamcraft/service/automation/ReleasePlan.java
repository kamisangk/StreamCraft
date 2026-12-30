package com.streamcraft.service.automation;

import java.io.Serializable;

/** Internal authorization input. Only the projection below may cross the browser boundary. */
public record ReleasePlan(String planId, String planRevision, String owner, Long pipelineId, long baseRevision,
                          String targetFingerprint, String priorJobId, String priorState, String lastDeploymentId,
                          int parallelism, String namespace, long expiresAt, Review review, Transition transition)
        implements Serializable {
    public record Review(String target, String sourcePosition, String outputPolicy, String change) implements Serializable {}

    enum Mode { START, REPLACE, ROLLBACK, RECOVER }

    record Transition(Mode mode, String identity, String directory, Long previousRevision, Long recoveryRevision,
                      String fromThreshold, String toThreshold, String position) implements Serializable {}

    // V8 plans have no transition and must never acquire an operator identity retroactively.
    public ReleasePlan {
        if (transition == null) transition = new Transition(Mode.START, null, null, null, null, null, null, null);
    }

    boolean stopsJob() {
        return transition.mode() == Mode.REPLACE || transition.mode() == Mode.ROLLBACK;
    }

    boolean republishes() {
        return transition.mode() == Mode.ROLLBACK || transition.mode() == Mode.RECOVER;
    }

    long revision() {
        return republishes() ? Math.incrementExact(baseRevision) : baseRevision;
    }

    record View(String planId, String planRevision, Long pipelineId, long baseRevision, String priorJobId,
                String priorState, int parallelism, long expiresAt, Review review, Mode mode, Long recoveryRevision,
                String fromThreshold, String toThreshold, String savepoint) {}

    View view() {
        return new View(planId, planRevision, pipelineId, baseRevision, priorJobId, priorState, parallelism, expiresAt,
                review, transition.mode(), transition.recoveryRevision(), transition.fromThreshold(),
                transition.toThreshold(), transition.position());
    }
}

package com.streamcraft.service.pipeline.service;

import com.streamcraft.service.runtime.model.RuntimeTargetStatus;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import com.streamcraft.service.pipeline.model.Pipeline;

public record PipelineRuntimeView(
        PipelineRuntimeSnapshot snapshot,
        FlinkRuntimeTarget runtimeTarget) {

    public static PipelineRuntimeView of(
            PipelineRuntimeSnapshot snapshot,
            FlinkRuntimeTarget runtimeTarget) {
        return new PipelineRuntimeView(snapshot, runtimeTarget);
    }

    public Pipeline pipeline() {
        return snapshot.pipeline();
    }

    public boolean running() {
        return state() == State.RUNNING;
    }

    public enum State { RUNNING, FAILED, STOPPED, UNKNOWN, NOT_RUN, VERIFYING, TRANSITION }

    public State state() {
        return switch (snapshot.statusResolution().runtimeState()) {
            case "RUNNING" -> State.RUNNING;
            case "FAILED" -> State.FAILED;
            case "CANCELED", "FINISHED", "STOPPED" -> State.STOPPED;
            case "NOT_RUN" -> State.NOT_RUN;
            case "VERIFYING" -> State.VERIFYING;
            case "CREATED", "INITIALIZING", "CANCELLING", "CANCELING", "RESTARTING", "RECONCILING", "FAILING", "SUSPENDED" -> State.TRANSITION;
            default -> State.UNKNOWN;
        };
    }

    public boolean runtimeTargetConnected() {
        return runtimeTarget != null && runtimeTarget.getStatus() == RuntimeTargetStatus.CONNECTED;
    }

    public boolean runtimeTargetUnavailable() {
        return runtimeTarget != null && !runtimeTargetConnected();
    }

    public boolean metricsEligible() {
        return running()
                && hasText(pipeline().getLastJobId())
                && runtimeTargetConnected();
    }

    public boolean metricsAvailable() {
        return snapshot.metricsAvailable();
    }

    public String metricsCollectionStatus() {
        return snapshot.metricsCollectionStatus().name();
    }

    public boolean runtimeStatusAvailable() {
        return snapshot.runtimeStatusAvailable();
    }

    public String runtimeStatusAvailability() {
        return snapshot.runtimeStatusAvailability().name();
    }

    public String runtimeStatusSource() {
        return snapshot.runtimeStatusSource();
    }

    public String runtimeStatusUnavailableReason() {
        return snapshot.runtimeStatusUnavailableReason();
    }

    public String runtimeTargetLabel() {
        if (runtimeTarget == null || runtimeTarget.getType() == null) {
            return "Unconfigured";
        }
        return "Flink Standalone";
    }

    public Long durationMillis() {
        return snapshot.durationMillis();
    }

    public Long totalInputRecords() {
        return snapshot.totalInputRecords();
    }

    public Long totalOutputRecords() {
        return snapshot.totalOutputRecords();
    }

    public Integer nodeCount() {
        return snapshot.nodeCount();
    }

    private boolean hasText(String value) {
        return value != null && !value.isBlank();
    }
}

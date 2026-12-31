package com.streamcraft.service.pipeline.service;

import com.streamcraft.service.pipeline.service.PipelineRuntimeView.State;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;

/** Common denominators for overview and the monitor. Only confirmed running jobs supply live counts. */
public final class RuntimeStatistics {
    private final EnumMap<State, Integer> counts = new EnumMap<>(State.class);
    private final List<BoundaryMetrics> running = new ArrayList<>();
    private Long input;
    private Long output;
    private int complete;
    private Instant latest;

    public void include(PipelineRuntimeView view) {
        counts.merge(view.state(), 1, Integer::sum);
        Instant submitted = view.pipeline().getLastSubmittedAt();
        if (submitted != null && (latest == null || submitted.isAfter(latest))) latest = submitted;
        if (!view.running()) return;
        var boundary = view.snapshot().boundary();
        running.add(boundary);
        if (boundary.complete()) complete++;
        input = add(input, view.totalInputRecords());
        output = add(output, view.totalOutputRecords());
    }

    private Long add(Long total, Long value) {
        if (value == null) return total;
        if (total == null) return value;
        return total < 0 || value > Long.MAX_VALUE - total ? -1L : total + value;
    }

    public int count(State state) { return counts.getOrDefault(state, 0); }
    public int included() { return complete; }
    public int missing() { return running.size() - complete; }
    public Instant latestSubmittedAt() { return latest; }
    public Long totalInputRecords() { return input == null || input < 0 ? null : input; }
    public Long totalOutputRecords() { return output == null || output < 0 ? null : output; }
    public BoundaryMetrics boundary() { return BoundaryMetrics.aggregate(running); }

    public Integer healthScore() {
        int assessed = running.size() + count(State.FAILED) + count(State.UNKNOWN);
        return assessed == 0 ? null : (int) Math.round(100.0 * complete / assessed);
    }
}

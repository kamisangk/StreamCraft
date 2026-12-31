package com.streamcraft.service.pipeline.monitor.service;

import com.streamcraft.service.runtime.model.RuntimeTargetStatus;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import com.streamcraft.service.runtime.service.FlinkRuntimeTargetService;
import com.streamcraft.service.config.UiMessageService;
import com.streamcraft.service.pipeline.model.Pipeline;
import com.streamcraft.service.pipeline.service.RuntimeStatistics;
import com.streamcraft.service.pipeline.service.PipelineRuntimeView.State;
import com.streamcraft.service.pipeline.monitor.web.GlobalTaskMonitorResponse;
import com.streamcraft.service.pipeline.service.PipelineRuntimeView;
import com.streamcraft.service.pipeline.service.PipelineRuntimeSnapshot;
import com.streamcraft.service.pipeline.service.PipelineRuntimeQueryService;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

@Service
public class GlobalTaskMonitorService {

    private final PipelineRuntimeQueryService pipelineRuntimeQueryService;
    private final FlinkRuntimeTargetService runtimeTargetService;
    private final UiMessageService messages;

    @Autowired
    public GlobalTaskMonitorService(
            PipelineRuntimeQueryService pipelineRuntimeQueryService,
            FlinkRuntimeTargetService runtimeTargetService,
            UiMessageService messages) {
        this.pipelineRuntimeQueryService = pipelineRuntimeQueryService;
        this.runtimeTargetService = runtimeTargetService;
        this.messages = messages == null ? UiMessageService.englishFallback() : messages;
    }

    public GlobalTaskMonitorService(
            PipelineRuntimeQueryService pipelineRuntimeQueryService,
            FlinkRuntimeTargetService runtimeTargetService) {
        this(pipelineRuntimeQueryService, runtimeTargetService, UiMessageService.englishFallback());
    }

    public GlobalTaskMonitorResponse getMonitor() {
        FlinkRuntimeTarget runtimeTarget = runtimeTargetService.findTarget().orElse(null);
        List<PipelineRuntimeSnapshot> pipelineRuntimeSnapshots = pipelineRuntimeQueryService.listRuntimeSnapshots(runtimeTarget);
        int connectedRuntimeTargets = runtimeTarget != null && runtimeTarget.getStatus() == RuntimeTargetStatus.CONNECTED ? 1 : 0;
        int totalRuntimeTargets = runtimeTarget == null ? 0 : 1;
        int totalSlots = runtimeTarget == null ? 0 : safeInt(runtimeTarget.getTotalSlots());
        int availableSlots = runtimeTarget == null ? 0 : safeInt(runtimeTarget.getAvailableSlots());
        int usedSlots = totalSlots - availableSlots;

        var statistics = new RuntimeStatistics();
        var cards = new ArrayList<GlobalTaskMonitorResponse.TaskCard>();
        for (PipelineRuntimeSnapshot snapshot : pipelineRuntimeSnapshots) {
            PipelineRuntimeView view = PipelineRuntimeView.of(snapshot, runtimeTarget);
            statistics.include(view);
            cards.add(buildCard(view));
        }
        cards.sort(Comparator.comparingInt(this::priority)
                .thenComparing(GlobalTaskMonitorResponse.TaskCard::updatedAt,
                        Comparator.nullsLast(Comparator.reverseOrder())));
        var summary = new GlobalTaskMonitorResponse.Summary(
                cards.size(), statistics.count(State.RUNNING), statistics.count(State.FAILED),
                statistics.count(State.STOPPED), connectedRuntimeTargets, totalRuntimeTargets,
                totalSlots, usedSlots, availableSlots, statistics.healthScore(),
                statistics.count(State.UNKNOWN), statistics.count(State.NOT_RUN), statistics.count(State.VERIFYING),
                statistics.count(State.TRANSITION));
        var distribution = Arrays.stream(State.values())
                .map(state -> new GlobalTaskMonitorResponse.StatusBucket(state.name(), statistics.count(state)))
                .toList();
        var totals = new GlobalTaskMonitorResponse.RuntimeSnapshot(
                statistics.totalInputRecords(), statistics.totalOutputRecords(),
                statistics.included(), statistics.missing(), statistics.boundary());
        var metadata = new GlobalTaskMonitorResponse.Metadata(Instant.now(), cards.size(), statistics.missing());
        return new GlobalTaskMonitorResponse(summary, distribution, cards, totals, metadata);
    }

    private int priority(GlobalTaskMonitorResponse.TaskCard card) {
        return switch (card.monitorStatus()) {
            case "FAILED" -> 0;
            case "UNKNOWN" -> 1;
            case "VERIFYING", "TRANSITION" -> 2;
            case "RUNNING" -> card.boundary().complete() ? 4 : 3;
            default -> 5;
        };
    }

    private GlobalTaskMonitorResponse.TaskCard buildCard(PipelineRuntimeView runtimeView) {
        Pipeline pipeline = runtimeView.pipeline();
        boolean metricsAvailable = runtimeView.metricsAvailable();
        var snapshot = runtimeView.snapshot();
        var resolution = snapshot.statusResolution();
        String metricsUnavailableReason = runtimeView.running() && !snapshot.boundary().complete()
                ? messages.get("main.metrics.unavailable") : null;
        return new GlobalTaskMonitorResponse.TaskCard(
                pipeline.getId(),
                pipeline.getName(),
                pipeline.getLastRunStatus() == null ? null : pipeline.getLastRunStatus().name(),
                runtimeView.state().name(),
                runtimeView.runtimeTargetLabel(),
                pipeline.getLastJobId(),
                runtimeView.durationMillis(),
                metricsAvailable ? runtimeView.totalInputRecords() : null,
                metricsAvailable ? runtimeView.totalOutputRecords() : null,
                metricsAvailable,
                metricsUnavailableReason,
                pipeline.getUpdatedAt(),
                runtimeView.metricsCollectionStatus(),
                runtimeView.runtimeStatusAvailability(),
                runtimeView.runtimeStatusAvailable(),
                runtimeView.runtimeStatusSource(),
                runtimeView.runtimeStatusUnavailableReason(),
                resolution.runtimeState(), resolution.unavailableReason(), resolution.storedStatus(),
                resolution.observedAt(), snapshot.metrics() == null ? null : snapshot.metrics().getSampledAt(),
                snapshot.metricsUnavailableReason(), snapshot.boundary());
    }

    private int safeInt(Integer value) {
        return value == null ? 0 : value;
    }
}

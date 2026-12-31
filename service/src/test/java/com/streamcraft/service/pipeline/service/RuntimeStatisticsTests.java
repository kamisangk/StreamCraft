package com.streamcraft.service.pipeline.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.service.overview.service.OverviewService;
import com.streamcraft.service.pipeline.model.NodeMetrics;
import com.streamcraft.service.pipeline.model.Pipeline;
import com.streamcraft.service.pipeline.model.PipelineMetrics;
import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import com.streamcraft.service.pipeline.monitor.service.GlobalTaskMonitorService;
import com.streamcraft.service.runtime.service.FlinkRuntimeTargetService;
import java.util.List;
import org.junit.jupiter.api.Test;

class RuntimeStatisticsTests {
    private final PipelineRuntimeQueryService query = mock(PipelineRuntimeQueryService.class);
    private final FlinkRuntimeTargetService targets = mock(FlinkRuntimeTargetService.class);
    private final GlobalTaskMonitorService monitor = new GlobalTaskMonitorService(query, targets);
    private final ObjectMapper mapper = new ObjectMapper().findAndRegisterModules();
    private final OverviewService overview = new OverviewService(targets, query, mapper);

    @Test
    void emptyAndIdleAreUnscoredAndUnknownNeverInheritsStoredRunning() {
        assertThat(monitor.getMonitor().summary().healthScore()).isNull();
        var stopped = snapshot("CANCELED", null);
        when(query.listRuntimeSnapshots(null)).thenReturn(List.of(stopped));
        assertThat(monitor.getMonitor().summary().healthScore()).isNull();
        var unknown = snapshot("UNKNOWN", null);
        when(query.listRuntimeSnapshots(null)).thenReturn(List.of(stopped, unknown, unknown, unknown, unknown));
        var summary = monitor.getMonitor().summary();
        assertThat(summary.runningTasks()).isZero();
        assertThat(summary.unknownTasks()).isEqualTo(4);
        assertThat(summary.stoppedTasks()).isOne();
        assertThat(overview.getOverview().summary().unknownPipelines()).isEqualTo(4);
        assertThat(overview.getOverview().runtimeSnapshot().totalInputRecords()).isNull();
    }

    @Test
    void missingCountsDoNotChangeRunningStateOrBecomeZero() {
        var metrics = new PipelineMetrics();
        metrics.setNodeMetrics(List.of(new NodeMetrics("s", "", null, 0L)));
        var running = snapshot("RUNNING", metrics);
        when(query.listRuntimeSnapshots(null)).thenReturn(List.of(running));
        var response = monitor.getMonitor();
        assertThat(response.summary().runningTasks()).isOne();
        assertThat(response.summary().healthScore()).isZero();
        assertThat(response.runtimeSnapshot().missingPipelineCount()).isOne();
        assertThat(response.runtimeSnapshot().includedPipelineCount()).isZero();
        assertThat(response.cards().get(0).nodeCount()).isEqualTo(2);
        var json = mapper.valueToTree(response);
        assertThat(json.at("/runtimeSnapshot/sourceOutputRecords").longValue()).isZero();
        assertThat(json.at("/cards/0/sinkInputRecords").isNull()).isTrue();
        assertThat(json.at("/cards/0/nodeCount").intValue()).isEqualTo(2);
        assertThat(overview.getOverview().runtimeSnapshot().boundary()).isEqualTo(response.runtimeSnapshot().boundary());
    }

    @Test
    void transitionAndVerificationStayDistinctFromRunningAndFromUnknownStates() {
        var rows = List.of(snapshot("INITIALIZING", null), snapshot("VERIFYING", null), snapshot("FUTURE", null));
        when(query.listRuntimeSnapshots(null)).thenReturn(rows);
        var summary = monitor.getMonitor().summary();
        assertThat(summary.transitioningTasks()).isOne();
        assertThat(summary.verifyingTasks()).isOne();
        assertThat(summary.unknownTasks()).isOne();
        assertThat(summary.runningTasks()).isZero();
        assertThat(overview.getOverview().summary().transitioningPipelines()).isOne();
    }

    private PipelineRuntimeSnapshot snapshot(String state, PipelineMetrics metrics) {
        var pipeline = new Pipeline();
        pipeline.setLastRunStatus(PipelineRunStatus.RUNNING);
        pipeline.setDefinitionJson("""
                {"nodes":[{"id":"s","type":"SOURCE"},{"id":"a","type":"SINK"}]}
                """);
        var resolution = mock(PipelineRuntimeStatusResolution.class);
        when(resolution.runtimeState()).thenReturn(state);
        return new PipelineRuntimeSnapshot(pipeline, metrics, resolution);
    }
}

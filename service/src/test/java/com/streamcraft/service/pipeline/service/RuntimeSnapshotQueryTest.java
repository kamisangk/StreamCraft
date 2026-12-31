package com.streamcraft.service.pipeline.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.service.overview.service.OverviewService;
import com.streamcraft.service.pipeline.client.FlinkMetricsClient;
import com.streamcraft.service.pipeline.model.Pipeline;
import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import com.streamcraft.service.pipeline.model.RuntimeDataAvailability;
import com.streamcraft.service.pipeline.monitor.service.GlobalTaskMonitorService;
import com.streamcraft.service.pipeline.persistence.PipelineRepository;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import com.streamcraft.service.runtime.service.FlinkRuntimeTargetService;
import java.net.URI;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestTemplate;

class RuntimeSnapshotQueryTest {
    private static final URI JOB = URI.create("http://flink/jobs/job");
    private final FlinkRuntimeTargetService targets = mock(FlinkRuntimeTargetService.class);
    private final PipelineRepository repository = mock(PipelineRepository.class);
    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void overviewAndMonitorReadOneCurrentTargetPerRefresh() {
        var support = new PipelineRuntimeStateSupport(null, targets, null, null, mock(PipelineExecutionSnapshots.class));
        var query = new PipelineRuntimeQueryService(repository, support);
        var overview = new OverviewService(targets, query, mapper);
        var monitor = new GlobalTaskMonitorService(query, targets);
        FlinkRuntimeTarget target = new FlinkRuntimeTarget();
        target.setTotalSlots(12);
        when(targets.findTarget()).thenReturn(Optional.empty(), Optional.of(target));
        when(repository.findAllByOrderByUpdatedAtDesc()).thenReturn(List.of(new Pipeline()));

        assertThat(overview.getOverview().summary().totalRuntimeTargets()).isZero();
        verify(targets).findTarget();
        assertThat(monitor.getMonitor().summary().totalSlots()).isEqualTo(12);
        verify(targets, times(2)).findTarget();
    }

    @Test
    void statusAndMetricsUseOneJobResponsePerRefresh() {
        RestTemplate rest = mock(RestTemplate.class);
        when(rest.exchange(JOB, HttpMethod.GET, HttpEntity.EMPTY, String.class))
                .thenReturn(ResponseEntity.ok("{\"jid\":\"job\",\"state\":\"RUNNING\",\"start-time\":1234,\"vertices\":[]}"))
                .thenReturn(ResponseEntity.ok("{\"jid\":\"job\",\"state\":\"FINISHED\"}"));
        var support = support(rest);
        var stored = runningPipeline();
        var target = target();

        var running = support.buildRuntimeSnapshot(stored, target);
        verify(rest).exchange(JOB, HttpMethod.GET, HttpEntity.EMPTY, String.class);
        assertThat(running.metrics().getStatus()).isEqualTo(PipelineRunStatus.RUNNING);
        assertThat(running.metrics().getStartTime().toEpochMilli()).isEqualTo(1234);

        var finished = support.buildRuntimeSnapshot(stored, target);
        assertThat(finished.pipeline().getLastRunStatus()).isEqualTo(PipelineRunStatus.STOPPED);
        assertThat(finished.metrics()).isNull();
        assertThat(stored.getLastRunStatus()).isEqualTo(PipelineRunStatus.RUNNING);
        verify(rest, times(2)).exchange(JOB, HttpMethod.GET, HttpEntity.EMPTY, String.class);
    }

    @Test
    void failedLookupPreservesStoredStateAndDoesNotRetryForMetrics() {
        RestTemplate rest = mock(RestTemplate.class);
        when(rest.exchange(JOB, HttpMethod.GET, HttpEntity.EMPTY, String.class))
                .thenThrow(new ResourceAccessException("offline"))
                .thenThrow(new HttpClientErrorException(HttpStatus.NOT_FOUND));
        var support = support(rest);
        var offline = support.buildRuntimeSnapshot(runningPipeline(), target());
        assertThat(offline.pipeline().getLastRunStatus()).isEqualTo(PipelineRunStatus.RUNNING);
        assertThat(offline.runtimeStatusAvailability()).isEqualTo(RuntimeDataAvailability.UNAVAILABLE);
        assertThat(offline.metricsCollectionStatus()).isEqualTo(RuntimeDataAvailability.UNAVAILABLE);
        verify(rest).exchange(JOB, HttpMethod.GET, HttpEntity.EMPTY, String.class);

        var missing = support.buildRuntimeSnapshot(runningPipeline(), target());
        assertThat(missing.runtimeStatusUnavailableReason()).isEqualTo("JOB_NOT_FOUND");
        assertThat(missing.metrics()).isNull();
        verify(rest, times(2)).exchange(JOB, HttpMethod.GET, HttpEntity.EMPTY, String.class);
    }

    @Test
    void terminalDurationSurvivesReconciliationWithoutRequestingVertexCounters() {
        var client = mock(FlinkMetricsClient.class);
        var snapshots = mock(PipelineExecutionSnapshots.class);
        var support = new PipelineRuntimeStateSupport(null, targets, client, null, snapshots);
        var pipeline = runningPipeline();
        pipeline.setLastRunStatus(PipelineRunStatus.STOPPED);
        var target = target();
        when(snapshots.definitionFor(pipeline, target)).thenReturn("{\"nodes\":[]}");
        when(client.observeJob(target, "job")).thenReturn(new FlinkMetricsClient.JobObservation(
                "OK", "CANCELED", PipelineRunStatus.STOPPED, 3091L, null, null));
        var snapshot = support.buildRuntimeSnapshot(pipeline, target);
        assertThat(snapshot.durationMillis()).isEqualTo(3091L);
        assertThat(snapshot.metrics()).isNull();
        verify(client).observeJob(target, "job");
        org.mockito.Mockito.verifyNoMoreInteractions(client);
    }

    private PipelineRuntimeStateSupport support(RestTemplate rest) {
        var definitions = new PipelineDefinitionService(repository, mapper, null, null);
        var snapshots = mock(PipelineExecutionSnapshots.class);
        when(snapshots.targetMatches(any(Pipeline.class), any())).thenReturn(true);
        when(snapshots.definitionFor(any(), any())).thenReturn("{\"nodes\":[]}");
        return new PipelineRuntimeStateSupport(definitions, targets, new FlinkMetricsClient(rest), null, snapshots);
    }

    private static FlinkRuntimeTarget target() {
        var target = new FlinkRuntimeTarget();
        target.setJobManagerUrl("http://flink");
        return target;
    }

    private static Pipeline runningPipeline() {
        var pipeline = new Pipeline();
        pipeline.setLastRunStatus(PipelineRunStatus.RUNNING);
        pipeline.setLastJobId("job");
        pipeline.setDefinitionJson("{\"nodes\":[]}");
        return pipeline;
    }
}

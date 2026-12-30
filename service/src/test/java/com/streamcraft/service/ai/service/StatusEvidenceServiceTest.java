package com.streamcraft.service.ai.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withException;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withResourceNotFound;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;

import com.streamcraft.service.pipeline.client.FlinkMetricsClient;
import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import com.streamcraft.service.pipeline.persistence.PipelineRepository;
import com.streamcraft.service.pipeline.service.PipelineExecutionSnapshots;
import com.streamcraft.service.pipeline.service.PipelineRuntimeQueryService;
import com.streamcraft.service.pipeline.service.PipelineRuntimeStateSupport;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import com.streamcraft.service.runtime.service.FlinkRuntimeTargetService;
import java.net.SocketTimeoutException;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestTemplate;

class StatusEvidenceServiceTest {
    private static final String JOB = "0123456789abcdef0123456789abcdef";
    private static final String URL = "http://private/jobs/" + JOB;
    private final PipelineRepository repository = mock(PipelineRepository.class);
    private final FlinkRuntimeTargetService targets = mock(FlinkRuntimeTargetService.class);
    private final RestTemplate http = new RestTemplate();
    private final MockRestServiceServer server = MockRestServiceServer.bindTo(http).build();
    private final PipelineExecutionSnapshots snapshots = mock(PipelineExecutionSnapshots.class);
    private final StatusEvidenceService service = new StatusEvidenceService(new PipelineRuntimeQueryService(
            repository, new PipelineRuntimeStateSupport(null, targets, new FlinkMetricsClient(http), null, snapshots)));

    private void select(String jobId) {
        var stored = mock(PipelineRepository.StoredJob.class);
        when(stored.getId()).thenReturn(7L);
        when(stored.getLastJobId()).thenReturn(jobId);
        when(stored.getLastRunStatus()).thenReturn(PipelineRunStatus.FAILED);
        when(repository.findStoredJobById(7L)).thenReturn(Optional.of(stored));
        FlinkRuntimeTarget target = new FlinkRuntimeTarget();
        target.setJobManagerUrl("http://private");
        when(targets.findTarget()).thenReturn(Optional.of(target));
        when(snapshots.targetMatches(7L, jobId, target)).thenReturn(true);
    }

    @Test
    void groupsStoredCountsWithoutFetchingPipelinesOrRuntime() {
        var group = mock(PipelineRepository.StoredCount.class);
        when(group.getTotal()).thenReturn(3L);
        when(repository.countStoredStatuses()).thenReturn(List.of(group));
        var result = service.query(null, null);
        assertThat(result.source()).isEqualTo("STORED");
        assertThat(result.counts()).containsEntry("TOTAL", 3L).containsEntry("UNKNOWN", 3L);
        verify(repository).countStoredStatuses();
        verifyNoMoreInteractions(repository);
        verifyNoInteractions(targets);
    }

    @Test
    void ambiguityAndUnknownIdsStopBeforeRuntimeLookup() {
        when(repository.findTop2ByNameIgnoreCase("orders")).thenReturn(List.of(
                mock(PipelineRepository.StoredJob.class), mock(PipelineRepository.StoredJob.class)));
        assertThat(service.query(null, "orders").reason()).isEqualTo("AMBIGUOUS");
        assertThat(service.query(88L, null).coverage()).isEqualTo("NEEDS_INPUT");
        verifyNoInteractions(targets);
    }

    @Test
    void missingOrMalformedJobIdPreservesStoredFailureAndSkipsHttp() {
        select(null);
        var result = service.query(7L, null);
        assertThat(result.reason()).isEqualTo("MISSING_JOB_ID");
        assertThat(result.storedStatus()).isEqualTo("FAILED");
        assertThat(result.rawState()).isEqualTo("UNKNOWN");
        assertThat(result.metrics().values()).allMatch(metric -> !metric.available() && metric.value() == null);
        select("../fake-credential");
        assertThat(service.query(7L, null).reason()).isEqualTo("INVALID_JOB_ID");
    }

    @Test
    void partialMetricsPreserveZeroAndRawState() {
        select(JOB);
        server.expect(requestTo(URL)).andRespond(withSuccess("""
                {"jid":"%s","state":"FINISHED","duration":0,"name":"fake-credential",
                 "vertices":[{"parallelism":2,"tasks":{"RUNNING":0}},{"parallelism":1}]}
                """.formatted(JOB), MediaType.APPLICATION_JSON));
        var result = service.query(7L, null);
        assertThat(result.coverage()).isEqualTo("PARTIAL");
        assertThat(result.rawState()).isEqualTo("FINISHED");
        assertThat(result.status()).isEqualTo("STOPPED");
        assertThat(result.metrics().get("durationMs").value()).isZero();
        assertThat(result.metrics().get("totalTasks").value()).isEqualTo(3L);
        assertThat(result.metrics().get("runningTasks").available()).isFalse();
        assertThat(result.toString()).doesNotContain("private", JOB, "fake-credential");
        verify(repository).findStoredJobById(7L);
        verifyNoMoreInteractions(repository);
        server.verify();
    }

    @Test
    void rejectsWrongJobAndInjectedState() {
        select(JOB);
        server.expect(requestTo(URL)).andRespond(withSuccess("""
                {"jid":"other","state":"RUNNING"}
                """, MediaType.APPLICATION_JSON));
        server.expect(requestTo(URL)).andRespond(withSuccess("""
                {"jid":"%s","state":"fake-credential"}
                """.formatted(JOB), MediaType.APPLICATION_JSON));
        assertThat(service.query(7L, null).reason()).isEqualTo("INVALID_RESPONSE");
        assertThat(service.query(7L, null).rawState()).isEqualTo("UNKNOWN");
        server.verify();
    }

    @Test
    void distinguishesMissingJobFromTimeout() {
        select(JOB);
        server.expect(requestTo(URL)).andRespond(withResourceNotFound());
        server.expect(requestTo(URL)).andRespond(withException(new SocketTimeoutException("fake-credential")));
        var missing = service.query(7L, null);
        assertThat(missing.source()).isEqualTo("FLINK_NOT_FOUND");
        assertThat(missing.rawState()).isEqualTo("UNKNOWN");
        var timeout = service.query(7L, null);
        assertThat(timeout.reason()).isEqualTo("TIMEOUT");
        assertThat(timeout.toString()).doesNotContain("fake-credential");
        server.verify();
    }
}

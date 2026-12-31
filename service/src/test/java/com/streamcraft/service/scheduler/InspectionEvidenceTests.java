package com.streamcraft.service.scheduler;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.streamcraft.service.ai.model.ModelGateway;
import com.streamcraft.service.ai.service.StatusEvidence;
import com.streamcraft.service.ai.service.StatusEvidenceService;
import com.streamcraft.service.pipeline.model.Pipeline;
import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import com.streamcraft.service.pipeline.persistence.PipelineRepository;
import com.streamcraft.service.pipeline.service.PipelineRuntimeQueryService;
import java.time.Instant;
import java.util.Locale;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;

@DataJpaTest(properties = "spring.jpa.database-platform=org.hibernate.dialect.H2Dialect", showSql = false)
class InspectionEvidenceTests {
    private static final InspectionPlan PLATFORM = new InspectionPlan(InspectionPlan.Scope.PLATFORM, null,
            InspectionPlan.Frequency.DAILY, 9, 0, null);
    private static final InspectionPlan PIPELINE = new InspectionPlan(InspectionPlan.Scope.PIPELINE, 7L,
            InspectionPlan.Frequency.DAILY, 9, 0, null);
    private final ModelGateway model = mock(ModelGateway.class);
    private final StatusEvidenceService evidence = mock(StatusEvidenceService.class);
    private final InspectionEvidence inspections = new InspectionEvidence(evidence, model);

    @Test
    void platformCountsOnlyStoredJobsWithStatusAndIdentity(@Autowired PipelineRepository repository) {
        var queries = new PipelineRuntimeQueryService(repository, null);
        var platform = new InspectionEvidence(new StatusEvidenceService(queries), model);
        assertThat(platform.collect(PLATFORM).failures()).isNull();
        store(repository, "blank", "   ", PipelineRunStatus.FAILED);
        store(repository, "new", null, PipelineRunStatus.STOPPED);
        store(repository, "unknown", "job-1", null);
        var missing = platform.collect(PLATFORM);
        assertThat(missing.coverage()).isEqualTo("UNAVAILABLE");
        assertThat(missing.failures()).isNull();
        store(repository, "running", "job-2", PipelineRunStatus.RUNNING);
        assertThat(platform.collect(PLATFORM).failures()).isZero();
        store(repository, "failed", "job-3", PipelineRunStatus.FAILED);
        var report = platform.collect(PLATFORM);
        assertThat(report).isEqualTo(new InspectionReport(report.observedAt(), "STORED", "PARTIAL", 5, 2, 1L, null));
        verifyNoInteractions(model);
    }

    @Test
    void missingLiveTelemetryNeverCountsStoredFailuresOrInvokesTheModel() {
        for (String source : new String[]{"STORED", "FLINK_NOT_FOUND"}) {
            when(evidence.query(7L, null)).thenReturn(job(source, "UNKNOWN", "UNAVAILABLE"));
            assertThat(inspections.collect(PIPELINE)).isEqualTo(
                    new InspectionReport(Instant.EPOCH, "UNAVAILABLE", "UNAVAILABLE", 1, 0, null, null, "UNKNOWN", null));
        }
        verifyNoInteractions(model);
    }

    @Test
    void outageOrInvalidNarrationLeavesOnlyMeasuredFacts() {
        when(evidence.query(7L, null)).thenReturn(job("FLINK", "FAILED", "PARTIAL"));
        when(model.explain(any(), any())).thenThrow(new IllegalStateException("private-marker"))
                .thenReturn(new ModelGateway.Result("TIMEOUT", null),
                        new ModelGateway.Result("OK", "private-marker", "unexpected"));
        for (int i = 0; i < 3; i++) {
            assertThat(inspections.collect(PIPELINE)).isEqualTo(
                    new InspectionReport(Instant.EPOCH, "FLINK", "PARTIAL", 1, 1, 1L, null, "FAILED", null));
        }
    }

    @Test
    void liveZeroAndLocalizedCaveatCodeArePreservedWithoutFreeText() {
        when(evidence.query(7L, null)).thenReturn(job("FLINK", "FINISHED", "PARTIAL"));
        when(model.explain(any(), any())).thenReturn(new ModelGateway.Result("OK", "private-marker", "METRIC_GAP"));
        assertThat(inspections.collect(PIPELINE)).isEqualTo(
                new InspectionReport(Instant.EPOCH, "FLINK", "PARTIAL", 1, 1, 0L, "METRIC_GAP", "FINISHED", null));
        verify(model).explain(new ModelGateway.Facts("FINISHED", 0, 1), Locale.ROOT);
    }

    @Test
    void retainsDriftReasonWithoutInferringFailureAndReadsLegacyReports() throws Exception {
        when(evidence.query(7L, null)).thenReturn(new StatusEvidence(Instant.EPOCH, "STORED", "UNAVAILABLE",
                "TARGET_CHANGED", 7L, "RUNNING", "UNKNOWN", "UNKNOWN", Map.of(), Map.of(), "UNKNOWN"));
        var report = inspections.collect(PIPELINE);
        assertThat(report.reason()).isEqualTo("TARGET_CHANGED");
        assertThat(report.rawState()).isEqualTo("UNKNOWN");
        assertThat(report.failures()).isNull();
        verifyNoInteractions(model);
        var mapper = new com.fasterxml.jackson.databind.ObjectMapper().findAndRegisterModules();
        assertThat(mapper.readValue(mapper.writeValueAsBytes(report), InspectionReport.class)).isEqualTo(report);
        var old = mapper.readValue("""
                {"observedAt":"1970-01-01T00:00:00Z","source":"STORED","coverage":"COMPLETE",
                 "total":2,"observed":2,"failures":0,"summary":null}
                """, InspectionReport.class);
        assertThat(old.reason()).isNull();
        assertThat(old.rawState()).isNull();
        assertThat(old.failures()).isZero();
    }

    private StatusEvidence job(String source, String state, String coverage) {
        return new StatusEvidence(Instant.EPOCH, source, coverage, "private-marker", 7L, "FAILED", state, "UNKNOWN",
                Map.of("durationMs", new StatusEvidence.Metric(false, null)), Map.of(), "STANDALONE");
    }

    private void store(PipelineRepository repository, String name, String jobId, PipelineRunStatus status) {
        var pipeline = new Pipeline();
        pipeline.setName(name);
        pipeline.setDefinitionJson("private-marker");
        pipeline.setLastJobId(jobId);
        pipeline.setLastRunStatus(status);
        repository.saveAndFlush(pipeline);
    }
}

package com.streamcraft.service.pipeline.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.service.config.PipelineDeploymentProperties;
import com.streamcraft.service.config.PipelineRuntimeProperties;
import com.streamcraft.service.config.UiMessageService;
import com.streamcraft.service.pipeline.client.FlinkJobGateway;
import com.streamcraft.service.pipeline.client.FlinkMetricsClient;
import com.streamcraft.service.pipeline.client.SubmitFlinkJobRequest;
import com.streamcraft.service.pipeline.client.SubmitFlinkJobResponse;
import com.streamcraft.service.pipeline.client.StopFlinkJobResponse;
import com.streamcraft.service.pipeline.model.Pipeline;
import com.streamcraft.service.pipeline.model.PipelineRunClaim;
import com.streamcraft.service.pipeline.model.PipelineRunClaimStatus;
import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import com.streamcraft.service.pipeline.persistence.PipelineRepository;
import com.streamcraft.service.pipeline.web.RunPipelineRequest;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;

class PipelineExecutionServiceExactlyOnceTest {

    private static final Long PIPELINE_ID = 42L;
    private static final String DEFINITION = """
            {"pipelineId":"pipeline-stable","nodes":[
              {"id":"in","type":"SOURCE","operator":"MYSQL_SOURCE","config":{
                "url":"jdbc:mysql://localhost:3306/shop","tablePath":"shop.orders","sampleData":["{}"]}},
              {"id":"out","type":"SINK","operator":"KAFKA_SINK","config":{
                "bootstrapServers":"localhost:9092","topic":"out","format":"JSON","authType":"NONE",
                "deliveryGuarantee":"EXACTLY_ONCE"}}
            ],"edges":[{"id":"edge","sourceNodeId":"in","sourcePortId":"records",
                "targetNodeId":"out","targetPortId":"records"}]}
            """;

    private final ObjectMapper mapper = spy(new ObjectMapper());
    private PipelineRepository repository;
    private PipelineRuntimeStateSupport runtimeStateSupport;
    private FlinkJobGateway flinkJobGateway;
    private PipelineRunClaimService claimService;
    private PipelineExecutionService service;
    private PipelineExecutionSnapshots snapshots;
    private FlinkRuntimeTarget runtimeTarget;

    @BeforeEach
    void setUp() {
        repository = mock(PipelineRepository.class);
        PipelineDefinitionService definitionService = new PipelineDefinitionService(repository, mapper,
                new PipelineDefinitionValidator(mapper), new PipelineDefinitionNormalizer(mapper));
        runtimeStateSupport = mock(PipelineRuntimeStateSupport.class);
        flinkJobGateway = mock(FlinkJobGateway.class);
        claimService = mock(PipelineRunClaimService.class);
        runtimeTarget = new FlinkRuntimeTarget();
        runtimeTarget.setJobManagerUrl("http://flink:8081");

        when(repository.findById(PIPELINE_ID)).thenReturn(Optional.of(storedPipeline()));
        when(runtimeStateSupport.requireRuntimeTarget()).thenReturn(runtimeTarget);
        snapshots = mock(PipelineExecutionSnapshots.class);
        when(snapshots.prepare(any(), anyString(), any())).thenReturn("a144316e-0c03-4ab7-a8d4-9e07959c1dec");
        when(snapshots.targetMatches(eq(PIPELINE_ID), anyString(), eq(runtimeTarget))).thenReturn(true);
        when(snapshots.submitted(any(), anyString(), anyString())).thenAnswer(invocation -> {
            Pipeline pipeline = invocation.getArgument(0);
            pipeline.setLastJobId(invocation.getArgument(1));
            pipeline.setLastRunStatus(PipelineRunStatus.RUNNING);
            return pipeline;
        });

        service = new PipelineExecutionService(
                repository,
                definitionService,
                runtimeStateSupport,
                flinkJobGateway,
                new PipelineRuntimeProperties("http://service:8080", false, 1),
                UiMessageService.englishFallback(),
                claimService,
                new PipelineDeploymentProperties("deployment-a"), snapshots);
    }

    @Test
    void submitsExactlyOnceWithStableNamespaceAndClaimedJobId() throws Exception {
        PipelineRunClaim claim = claim(7L, 0L, PipelineRunClaimStatus.SUBMITTING);
        when(claimService.claim(eq(PIPELINE_ID), anyString(), anyString())).thenReturn(claim);
        when(flinkJobGateway.submit(any(SubmitFlinkJobRequest.class))).thenAnswer(invocation -> {
            SubmitFlinkJobRequest request = invocation.getArgument(0);
            return new SubmitFlinkJobResponse(request.jobId(), "accepted");
        });

        Pipeline result = service.run(PIPELINE_ID, new RunPipelineRequest(null, null));

        ArgumentCaptor<SubmitFlinkJobRequest> requestCaptor = ArgumentCaptor.forClass(SubmitFlinkJobRequest.class);
        verify(flinkJobGateway).submit(requestCaptor.capture());
        SubmitFlinkJobRequest request = requestCaptor.getValue();
        assertEquals("deployment-a", request.deploymentNamespace());
        assertEquals("http://service:8080/api/pipelines/42/definition?deploymentId=a144316e-0c03-4ab7-a8d4-9e07959c1dec",
                request.pipelineDefinitionUrl());
        assertEquals(request.jobId(), result.getLastJobId());
        assertEquals(PipelineRunStatus.RUNNING, result.getLastRunStatus());
        verify(claimService).markSubmitted(claim);
        verify(mapper).readTree(DEFINITION);
    }

    @Test
    void ordinarySubmissionParsesOnceAndStoresTheGatewayJobId() throws Exception {
        Pipeline pipeline = storedPipeline();
        String definition = DEFINITION.replace("EXACTLY_ONCE", "AT_LEAST_ONCE");
        pipeline.setDefinitionJson(definition);
        when(repository.findById(PIPELINE_ID)).thenReturn(Optional.of(pipeline));
        when(flinkJobGateway.submit(any())).thenAnswer(invocation -> {
            SubmitFlinkJobRequest request = invocation.getArgument(0);
            return new SubmitFlinkJobResponse(request.jobId(), "accepted");
        });

        Pipeline result = service.run(PIPELINE_ID, null);

        var request = ArgumentCaptor.forClass(SubmitFlinkJobRequest.class);
        verify(flinkJobGateway).submit(request.capture());
        assertEquals(request.getValue().jobId(), result.getLastJobId());
        assertEquals(PipelineRunStatus.RUNNING, result.getLastRunStatus());
        verify(claimService, never()).claim(any(), anyString(), anyString());
        verify(mapper).readTree(definition);
    }

    @Test
    void missingPipelineIdRejectsExactlyOnceBeforeAcquiringAClaim() {
        Pipeline pipeline = storedPipeline();
        pipeline.setDefinitionJson(DEFINITION.replace("pipeline-stable", " "));
        when(repository.findById(PIPELINE_ID)).thenReturn(Optional.of(pipeline));
        assertThrows(IllegalArgumentException.class, () -> service.run(PIPELINE_ID, null));
        verify(claimService, never()).claim(any(), anyString(), anyString());
        verify(flinkJobGateway, never()).submit(any());
    }

    @Test
    void rejectsASecondRunWhileTheClaimedJobIsStillRunning() {
        PipelineRunClaim existing = claim(7L, 2L, PipelineRunClaimStatus.RUNNING);
        when(claimService.claim(eq(PIPELINE_ID), anyString(), anyString()))
                .thenThrow(new PipelineRunClaimService.ClaimConflictException(existing));
        when(runtimeStateSupport.observeJob(runtimeTarget, "job-old"))
                .thenReturn(observed(PipelineRunStatus.RUNNING));

        assertThrows(
                IllegalArgumentException.class,
                () -> service.run(PIPELINE_ID, new RunPipelineRequest(null, null)));

        verify(flinkJobGateway, never()).submit(any(SubmitFlinkJobRequest.class));
        verify(claimService, never()).releaseAfterTerminal(any(PipelineRunClaim.class), anyString());
    }

    @Test
    void rejectsOverlappingSubmissionBeforeFlinkRegistersTheJob() {
        PipelineRunClaim pending = claim(7L, 1L, PipelineRunClaimStatus.SUBMITTING);
        pending.setClaimedAt(Instant.now());
        when(claimService.claim(eq(PIPELINE_ID), anyString(), anyString()))
                .thenThrow(new PipelineRunClaimService.ClaimConflictException(pending));
        when(runtimeStateSupport.observeJob(runtimeTarget, "job-old"))
                .thenReturn(observed(PipelineRunStatus.FAILED)); // Flink returns 404 before registration.

        assertThrows(IllegalArgumentException.class, () -> service.run(PIPELINE_ID, null));

        verify(claimService, never()).releaseAfterTerminal(any(), anyString());
        verify(flinkJobGateway, never()).submit(any());
    }

    @ParameterizedTest
    @EnumSource(value = PipelineRunClaimStatus.class, names = {"SUBMITTING", "RUNNING"})
    void retriesAbandonedOrCompletedJobAfterFlinkConfirmsTermination(PipelineRunClaimStatus status) {
        PipelineRunClaim existing = claim(7L, 2L, status);
        existing.setClaimedAt(Instant.now().minusSeconds(600));
        PipelineRunClaim replacement = claim(7L, 3L, PipelineRunClaimStatus.SUBMITTING);
        AtomicInteger attempts = new AtomicInteger();
        when(claimService.claim(eq(PIPELINE_ID), anyString(), anyString())).thenAnswer(invocation -> {
            if (attempts.getAndIncrement() == 0) {
                throw new PipelineRunClaimService.ClaimConflictException(existing);
            }
            return replacement;
        });
        when(runtimeStateSupport.observeJob(runtimeTarget, "job-old"))
                .thenReturn(observed(PipelineRunStatus.FAILED));
        when(flinkJobGateway.submit(any(SubmitFlinkJobRequest.class))).thenAnswer(invocation -> {
            SubmitFlinkJobRequest request = invocation.getArgument(0);
            return new SubmitFlinkJobResponse(request.jobId(), "accepted");
        });

        service.run(PIPELINE_ID, new RunPipelineRequest(null, null));

        verify(claimService).releaseAfterTerminal(existing, "FLINK_JOB_TERMINAL");
        verify(claimService).markSubmitted(replacement);
        verify(flinkJobGateway).submit(any(SubmitFlinkJobRequest.class));
    }

    @Test
    void interruptionWhileWaitingForCoreLeavesTheClaimForReconciliation() {
        PipelineRunClaim pending = claim(7L, 1L, PipelineRunClaimStatus.SUBMITTING);
        when(claimService.claim(eq(PIPELINE_ID), anyString(), anyString())).thenReturn(pending);
        when(flinkJobGateway.submit(any()))
                .thenThrow(new IllegalStateException("waiting for Core", new InterruptedException()));

        assertThrows(IllegalStateException.class, () -> service.run(PIPELINE_ID, null));

        verify(claimService).recordUncertainSubmission(pending, "waiting for Core");
        verify(snapshots, never()).retire(any(), anyString());
        verify(claimService, never()).releaseAfterSubmitFailure(any(), anyString());
    }

    @Test
    void releasesTheClaimWhenSubmissionFailsBeforeAcceptance() {
        PipelineRunClaim claim = claim(7L, 0L, PipelineRunClaimStatus.SUBMITTING);
        when(claimService.claim(eq(PIPELINE_ID), anyString(), anyString())).thenReturn(claim);
        when(flinkJobGateway.submit(any(SubmitFlinkJobRequest.class)))
                .thenThrow(new IllegalStateException("broker rejected"));

        assertThrows(
                IllegalStateException.class,
                () -> service.run(PIPELINE_ID, new RunPipelineRequest(null, null)));

        verify(claimService).releaseAfterSubmitFailure(eq(claim), eq("broker rejected"));
        verify(snapshots).retire(eq(PIPELINE_ID), anyString());
        verify(claimService, never()).recordUncertainSubmission(any(PipelineRunClaim.class), anyString());
        verify(repository, never()).save(any(Pipeline.class));
    }

    @Test
    void rejectsAbandonedSubmissionIfTheJobIsStillRunning() {
        PipelineRunClaim existing = claim(7L, 2L, PipelineRunClaimStatus.SUBMITTING);
        existing.setClaimedAt(Instant.now().minusSeconds(600));
        when(claimService.claim(eq(PIPELINE_ID), anyString(), anyString()))
                .thenThrow(new PipelineRunClaimService.ClaimConflictException(existing));
        when(runtimeStateSupport.observeJob(runtimeTarget, "job-old"))
                .thenReturn(observed(PipelineRunStatus.RUNNING));

        assertThrows(
                IllegalArgumentException.class,
                () -> service.run(PIPELINE_ID, new RunPipelineRequest(null, null)));

        verify(claimService, never()).releaseAfterTerminal(any(PipelineRunClaim.class), anyString());
        verify(flinkJobGateway, never()).submit(any(SubmitFlinkJobRequest.class));
    }

    @ParameterizedTest
    @EnumSource(PipelineRunStatus.class)
    void releasesTheClaimOnlyWhenFlinkConfirmsCancellation(PipelineRunStatus afterCancel) {
        Pipeline pipeline = storedPipeline();
        pipeline.setLastJobId("job-old");
        pipeline.setLastRunStatus(PipelineRunStatus.RUNNING);
        PipelineRunClaim claim = claim(7L, 2L, PipelineRunClaimStatus.RUNNING);
        when(repository.findById(PIPELINE_ID)).thenReturn(Optional.of(pipeline));
        when(runtimeStateSupport.observeJob(runtimeTarget, "job-old"))
                .thenReturn(observed(PipelineRunStatus.RUNNING), observed(afterCancel));
        when(claimService.find(PIPELINE_ID)).thenReturn(Optional.of(claim));
        when(flinkJobGateway.stop(any())).thenReturn(new StopFlinkJobResponse("job-old", null, "accepted"));

        when(runtimeStateSupport.copyWithRunStatus(eq(pipeline), eq(afterCancel), any())).thenCallRealMethod();
        when(runtimeStateSupport.copyPipeline(pipeline)).thenCallRealMethod();
        Pipeline result = service.stop(PIPELINE_ID);

        assertEquals(afterCancel, result.getLastRunStatus());
        if (afterCancel == PipelineRunStatus.RUNNING) {
            verify(claimService, never()).releaseAfterTerminal(any(), anyString());
            verify(repository, never()).updateRunStatus(any(), any(), any(), any(), any());
            verify(repository, never()).save(any());
        } else {
            verify(repository).updateRunStatus(eq(PIPELINE_ID), eq("job-old"), eq(afterCancel), any(), any());
            verify(claimService).releaseAfterTerminal(claim, "FLINK_JOB_TERMINAL");
        }
    }

    @Test
    void preservesFlinkCancelledStatusWhenCheckingTheJob() {
        Pipeline pipeline = storedPipeline();
        pipeline.setLastJobId("job-old");
        pipeline.setLastRunStatus(PipelineRunStatus.RUNNING);
        FlinkMetricsClient metrics = mock(FlinkMetricsClient.class);
        var cancelled = new FlinkMetricsClient.JobDetails("http://flink/jobs/job-old", "job-old",
                PipelineRunStatus.STOPPED, 0, mapper.createArrayNode());
        when(metrics.getJobDetails(runtimeTarget, "job-old")).thenReturn(cancelled);
        when(snapshots.targetMatches(pipeline, runtimeTarget)).thenReturn(true);
        PipelineRuntimeStateSupport support = new PipelineRuntimeStateSupport(null, null, metrics, null, snapshots);
        assertEquals(PipelineRunStatus.STOPPED, support.resolveRuntimeStatus(pipeline, runtimeTarget));
    }

    @Test
    void releasesTheClaimWhenStopFailsAfterFlinkReportsTermination() {
        Pipeline pipeline = storedPipeline();
        pipeline.setLastJobId("job-old");
        pipeline.setLastRunStatus(PipelineRunStatus.RUNNING);
        PipelineRunClaim claim = claim(7L, 2L, PipelineRunClaimStatus.RUNNING);
        when(repository.findById(PIPELINE_ID)).thenReturn(Optional.of(pipeline));
        when(runtimeStateSupport.observeJob(runtimeTarget, "job-old"))
                .thenReturn(observed(PipelineRunStatus.RUNNING), observed(PipelineRunStatus.FAILED));
        when(runtimeStateSupport.copyWithRunStatus(eq(pipeline), eq(PipelineRunStatus.FAILED), anyString()))
                .thenReturn(pipeline);
        when(claimService.find(PIPELINE_ID)).thenReturn(Optional.of(claim));
        when(flinkJobGateway.stop(any()))
                .thenThrow(new IllegalStateException("stop request timed out"));

        assertEquals(pipeline, service.stop(PIPELINE_ID));

        verify(claimService).releaseAfterTerminal(claim, "FLINK_JOB_TERMINAL");
    }

    private static FlinkMetricsClient.JobObservation observed(PipelineRunStatus status) {
        String raw = status == PipelineRunStatus.STOPPED ? "CANCELED" : status.name();
        return new FlinkMetricsClient.JobObservation("OK", raw, status, null, null, null);
    }

    private Pipeline storedPipeline() {
        Pipeline pipeline = new Pipeline();
        pipeline.setId(PIPELINE_ID);
        pipeline.setName("exactly-once-pipeline");
        pipeline.setDefinitionJson(DEFINITION);
        return pipeline;
    }

    private PipelineRunClaim claim(Long id, Long version, PipelineRunClaimStatus status) {
        PipelineRunClaim claim = new PipelineRunClaim();
        claim.setId(id);
        claim.setPipelineId(PIPELINE_ID);
        claim.setJobId("job-old");
        claim.setOwnerToken("owner-old");
        claim.setVersion(version);
        claim.setStatus(status);
        return claim;
    }
}

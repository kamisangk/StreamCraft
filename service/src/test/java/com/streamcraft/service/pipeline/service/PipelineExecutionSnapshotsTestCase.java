package com.streamcraft.service.pipeline.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.streamcraft.service.config.UiMessageService;
import com.streamcraft.service.pipeline.client.FlinkJobGateway;
import com.streamcraft.service.pipeline.client.FlinkMetricsClient;
import com.streamcraft.service.pipeline.client.FlinkMetricsClient.JobObservation;
import com.streamcraft.service.pipeline.client.StopFlinkJobResponse;
import com.streamcraft.service.pipeline.client.SubmitFlinkJobRequest;
import com.streamcraft.service.pipeline.client.SubmitFlinkJobResponse;
import com.streamcraft.service.pipeline.model.Pipeline;
import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import com.streamcraft.service.pipeline.persistence.PipelineRepository;
import com.streamcraft.service.pipeline.web.RunPipelineRequest;
import com.streamcraft.service.pipeline.web.SavePipelineRequest;
import com.streamcraft.service.runtime.model.FlinkAuthType;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import com.streamcraft.service.runtime.model.RuntimeTargetStatus;
import com.streamcraft.service.runtime.model.RuntimeTargetType;
import com.streamcraft.service.runtime.persistence.FlinkRuntimeTargetRepository;
import com.streamcraft.service.runtime.service.FlinkRuntimeTargetService;
import com.streamcraft.service.runtime.service.RuntimeTargetValidationScheduler;
import jakarta.persistence.EntityManager;
import java.util.Base64;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionSynchronizationManager;

@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:execution-${random.uuid};DB_CLOSE_DELAY=-1",
        "spring.jpa.database-platform=org.hibernate.dialect.H2Dialect",
        "spring.datasource.driver-class-name=org.h2.Driver", "spring.datasource.hikari.maximum-pool-size=2",
        "streamcraft.auth.remember-me-key=execution-test", "streamcraft.deployment.namespace=test-namespace"
})
class PipelineExecutionSnapshotsTestCase {
    private static final String GRAPH = """
            {"pipelineId":"snapshot-test","nodes":[{"id":"a","type":"SOURCE","name":"input-v1","operator":"HTTP_SOURCE",
              "config":{"url":"http://source.invalid/in","maxPolls":0}},
              {"id":"b","type":"SINK","name":"output","operator":"HTTP_SINK",
              "config":{"url":"http://sink.invalid/out","method":"POST"}}],
              "edges":[{"id":"ab","sourceNodeId":"a","sourcePortId":"records",
              "targetNodeId":"b","targetPortId":"records"}]}
            """;
    @Autowired PipelineCrudService crud;
    @Autowired PipelineRepository pipelines;
    @Autowired PipelineExecutionService service;
    @Autowired PipelineExecutionSnapshots snapshots;
    @Autowired FlinkRuntimeTargetRepository targets;
    @Autowired JdbcTemplate jdbc;
    @MockBean FlinkJobGateway gateway;
    @MockBean FlinkMetricsClient metrics;
    @MockBean RuntimeTargetValidationScheduler scheduler;
    private FlinkRuntimeTarget target;
    private Pipeline first;

    @DynamicPropertySource
    static void credentials(DynamicPropertyRegistry properties) {
        properties.add("STREAMCRAFT_FLINK_CREDENTIAL_KEY", () -> Base64.getEncoder().encodeToString(new byte[32]));
    }

    @BeforeEach
    void setup() {
        target = new FlinkRuntimeTarget();
        target.setId(1L);
        target.setJobManagerUrl("https://flink.invalid");
        target.setType(RuntimeTargetType.FLINK_STANDALONE);
        target.setStatus(RuntimeTargetStatus.CONNECTED);
        target.setConnectionRevision(UUID.randomUUID().toString());
        targets.saveAndFlush(target);
        first = crud.save(new SavePipelineRequest(null, UUID.randomUUID().toString(), null, GRAPH));
        when(gateway.submit(any())).thenAnswer(call -> {
            SubmitFlinkJobRequest request = call.getArgument(0);
            return request == null ? null : new SubmitFlinkJobResponse(request.jobId(), "accepted");
        });
    }

    @Test
    void startupAllowsAnotherSaveButRejectsDeleteAndSecondSubmission() {
        Long id = first.getId();
        edit(2);
        Pipeline accepted = edit(3);
        assertThatThrownBy(() -> service.run(id, new RunPipelineRequest(1, false, 2L)))
                .isInstanceOf(PipelineRevisionConflictException.class);
        when(gateway.submit(any())).thenAnswer(call -> {
            assertThat(TransactionSynchronizationManager.isActualTransactionActive()).isFalse();
            SubmitFlinkJobRequest request = call.getArgument(0);
            String deployment = reference(request);
            assertThat(request.jobId()).matches("[a-f0-9]{32}");
            assertThat(snapshots.requiresDeploymentId(id)).isTrue();
            assertThatThrownBy(() -> crud.delete(id)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> service.run(id, null)).isInstanceOf(IllegalArgumentException.class);
            CompletableFuture.supplyAsync(() -> edit(4)).get(5, TimeUnit.SECONDS);
            assertThat(snapshots.resolve(id, deployment)).isEqualTo(accepted.getDefinitionJson());
            assertThatThrownBy(() -> snapshots.resolve(id + 1, deployment)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> snapshots.resolve(id, "invalid")).isInstanceOf(IllegalArgumentException.class);
            return new SubmitFlinkJobResponse(request.jobId(), "accepted");
        });
        Pipeline result = service.run(id, new RunPipelineRequest(1, false, 3L));
        assertThat(result.getEditRevision()).isEqualTo(4);
        assertThat(result.getDefinitionJson()).contains("input-v4");
        assertThat(snapshots.definitionFor(result, target)).isEqualTo(accepted.getDefinitionJson());
        assertThat(snapshots.revisionFor(result, target)).isEqualTo(3L);
        String deployment = capturedReference();
        jdbc.update("update pipeline_executions set expires_at_ms=0 where deployment_id=?", deployment);
        assertThatThrownBy(() -> snapshots.resolve(id, deployment)).isInstanceOf(IllegalArgumentException.class);
        assertThat(snapshots.definitionFor(result, target)).contains("input-v3");
        assertThat(snapshots.requiresDeploymentId(id)).isTrue();
        assertThat(snapshots.targetMatches(id + 1, result.getLastJobId(), target)).isFalse();
        assertThatThrownBy(() -> service.run(id, null)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void unboundLegacyRunningJobCannotBeDeletedOnMissingOrUnverifiableEvidence() {
        first.setLastJobId("0123456789abcdef0123456789abcdef");
        first.setLastRunStatus(PipelineRunStatus.RUNNING);
        pipelines.saveAndFlush(first);
        when(metrics.observeJob(any(), anyString())).thenReturn(
                new JobObservation("JOB_NOT_FOUND", "UNKNOWN", null, null, null, null));
        assertThatThrownBy(() -> crud.delete(first.getId())).isInstanceOf(IllegalArgumentException.class);
        assertThat(pipelines.existsById(first.getId())).isTrue();
        verify(gateway, never()).stop(any());
        when(metrics.observeJob(any(), anyString())).thenReturn(
                new JobObservation("OK", "CANCELED", PipelineRunStatus.STOPPED, null, null, null));
        crud.delete(first.getId());
        assertThat(pipelines.existsById(first.getId())).isFalse();
    }

    @Test
    void legacyRunsNeedExplicitTerminationBeforeRetry(@Autowired UiMessageService messages) {
        first.setLastJobId("0123456789abcdef0123456789abcdef");
        first.setLastRunStatus(PipelineRunStatus.RUNNING);
        pipelines.saveAndFlush(first);
        when(metrics.observeJob(any(), anyString())).thenReturn(
                new JobObservation("JOB_NOT_FOUND", "UNKNOWN", null, null, null, null),
                new JobObservation("OK", "RUNNING", PipelineRunStatus.RUNNING, null, null, null),
                new JobObservation("OK", "FINISHED", PipelineRunStatus.STOPPED, null, null, null));
        assertThatThrownBy(() -> service.run(first.getId(), null)).isInstanceOf(IllegalArgumentException.class)
                .hasMessage(messages.get("pipeline.error.jobUnconfirmed"));
        assertThatThrownBy(() -> service.run(first.getId(), null)).isInstanceOf(IllegalArgumentException.class)
                .hasMessage(messages.get("pipeline.error.executionActive"));
        verify(gateway, never()).submit(any());
        assertThat(service.run(first.getId(), null).getLastJobId()).isNotEqualTo(first.getLastJobId());
    }

    @Test
    void endpointCredentialsAndTlsAreBoundSeparatelyFromHealthAndGraphRevisions() {
        Pipeline result = service.run(first.getId(), null);
        String reference = capturedReference();
        target.setStatus(RuntimeTargetStatus.UNREACHABLE);
        target.setAvailableSlots(5);
        targets.saveAndFlush(target);
        assertThat(snapshots.resolve(result.getId(), reference)).contains("input-v1");
        assertRotation(result, reference, changed -> changed.setJobManagerUrl("https://other.invalid"));
        assertRotation(result, reference, changed -> changed.setConnectionRevision(UUID.randomUUID().toString()));
        assertRotation(result, reference, changed -> changed.setAuthentication(FlinkAuthType.OAUTH2, null, null, "rotated"));
        assertRotation(result, reference, changed -> changed.setOAuth("https://issuer.invalid", "client", "scope"));
        assertRotation(result, reference, changed -> changed.setTls(true, true, "rotated"));
        verify(gateway, never()).stop(any());
    }

    private void assertRotation(Pipeline pipeline, String reference, Consumer<FlinkRuntimeTarget> change) {
        FlinkRuntimeTarget changed = targets.findById(1L).orElseThrow();
        change.accept(changed);
        targets.saveAndFlush(changed);
        assertThatThrownBy(() -> snapshots.resolve(pipeline.getId(), reference)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> service.stop(pipeline.getId())).isInstanceOf(IllegalArgumentException.class);
        assertThat(snapshots.acceptedRevisionFor(pipeline)).isEqualTo(1L);
        assertThat(snapshots.definitionFor(pipeline, changed)).isNull();
        targets.saveAndFlush(target);
    }

    @Test
    void stopRetiresOnlyAfterPositiveTerminationAndPreservesEvidence() {
        Long id = first.getId();
        Pipeline running = service.run(id, null);
        String reference = capturedReference();
        when(metrics.observeJob(any(), anyString())).thenReturn(
                new JobObservation("JOB_NOT_FOUND", "UNKNOWN", null, null, null, null),
                new JobObservation("OK", "RUNNING", PipelineRunStatus.RUNNING, null, null, null),
                new JobObservation("OK", "CANCELED", PipelineRunStatus.STOPPED, null, null, null));
        assertThatThrownBy(() -> service.stop(id)).isInstanceOf(IllegalArgumentException.class);
        assertThat(snapshots.resolve(id, reference)).contains("input-v1");
        when(gateway.stop(any())).thenReturn(new StopFlinkJobResponse(running.getLastJobId(), null, "cancel"));
        assertThat(service.stop(id).getLastRunStatus()).isEqualTo(PipelineRunStatus.STOPPED);
        assertThatThrownBy(() -> snapshots.resolve(id, reference)).isInstanceOf(IllegalArgumentException.class);
        assertThat(snapshots.requiresDeploymentId(id)).isFalse();
        crud.delete(id);
        assertThat(pipelines.existsById(id)).isFalse();
        assertThat(snapshots.acceptedRevisionFor(running)).isEqualTo(1L);
    }

    @Test
    void rejectedSubmissionCanRetryButMismatchedAcknowledgementStaysFenced() {
        Long id = first.getId();
        when(gateway.submit(any())).thenThrow(new IllegalStateException("rejected"))
                .thenReturn(new SubmitFlinkJobResponse("other", "mismatch"));
        assertThatThrownBy(() -> service.run(id, null)).isInstanceOf(IllegalStateException.class);
        assertThat(snapshots.requiresDeploymentId(id)).isFalse();
        assertThatThrownBy(() -> service.run(id, null)).isInstanceOf(IllegalStateException.class);
        assertThat(snapshots.requiresDeploymentId(id)).isTrue();
        assertThatThrownBy(() -> service.run(id, null)).isInstanceOf(IllegalArgumentException.class);
        assertThat(pipelines.findById(id).orElseThrow().getLastJobId()).isNull();
    }

    @Test
    void pausedIssuerStillResolvesPreviouslyAcceptedJobs(@Autowired PipelineRevisionService revisions,
            @Autowired EntityManager entities, @Autowired FlinkRuntimeTargetService runtimeTargets,
            @Autowired UiMessageService messages, @Autowired PipelineRunClaimService claims) {
        Pipeline submitted = service.run(first.getId(), null);
        PipelineExecutionSnapshots paused = new PipelineExecutionSnapshots(revisions, jdbc, entities, runtimeTargets,
                metrics, messages, claims, false);
        assertThat(paused.resolve(submitted.getId(), capturedReference())).contains("input-v1");
        snapshots.retire(submitted.getId(), submitted.getLastJobId());
        assertThatThrownBy(() -> paused.prepare(submitted, "00000000000000000000000000000000", target))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(paused.requiresDeploymentId(submitted.getId())).isFalse();
    }

    @Test
    void claimedKafkaRunSharesTheSameJobAndSnapshot(@Autowired PipelineRunClaimService claims) {
        String kafka = GRAPH.replace("HTTP_SINK", "KAFKA_SINK")
                .replace("""
                        "url":"http://sink.invalid/out","method":"POST"
                        """.strip(), """
                        "bootstrapServers":"broker.invalid:9092","topic":"test","format":"JSON",
                        "authType":"NONE","deliveryGuarantee":"EXACTLY_ONCE"
                        """);
        Long id = first.getId();
        crud.save(new SavePipelineRequest(id, first.getName(), null, kafka, first.getEditRevision()));
        Pipeline submitted = service.run(id, null);
        assertThat(claims.find(id).orElseThrow().getJobId()).isEqualTo(submitted.getLastJobId());
        assertThat(snapshots.resolve(id, capturedReference())).contains("EXACTLY_ONCE");
        when(metrics.observeJob(any(), anyString())).thenReturn(
                new JobObservation("OK", "FAILED", PipelineRunStatus.FAILED, null, null, null));
        assertThat(service.stop(id).getLastRunStatus()).isEqualTo(PipelineRunStatus.FAILED);
        assertThat(claims.find(id).orElseThrow().isActive()).isFalse();
        assertThat(snapshots.requiresDeploymentId(id)).isFalse();
    }

    @Test
    void neverAssignsEditableRevisionToAnUnverifiedJob() {
        first.setLastJobId("legacy");
        first.setLastRunStatus(PipelineRunStatus.RUNNING);
        assertThat(snapshots.revisionFor(first, target)).isNull();
        assertThat(snapshots.definitionFor(first, target)).isNull();
        assertThat(snapshots.requiresDeploymentId(first.getId())).isFalse();
        assertThat(snapshots.targetMatches(first, target)).isTrue();
    }

    private Pipeline edit(int version) {
        return crud.save(new SavePipelineRequest(first.getId(), first.getName(), null,
                GRAPH.replace("input-v1", "input-v" + version)));
    }

    private String capturedReference() {
        var captor = ArgumentCaptor.forClass(SubmitFlinkJobRequest.class);
        verify(gateway).submit(captor.capture());
        return reference(captor.getValue());
    }

    private String reference(SubmitFlinkJobRequest request) {
        String url = request.pipelineDefinitionUrl();
        String reference = url.substring(url.indexOf('=') + 1);
        assertThat(url).endsWith("/api/pipelines/" + first.getId() + "/definition?deploymentId=" + UUID.fromString(reference));
        return reference;
    }
}

package com.streamcraft.service.pipeline.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

import com.streamcraft.service.pipeline.client.FlinkJobGateway;
import com.streamcraft.service.pipeline.client.FlinkMetricsClient;
import com.streamcraft.service.pipeline.client.FlinkMetricsClient.JobObservation;
import com.streamcraft.service.pipeline.client.SubmitFlinkJobRequest;
import com.streamcraft.service.pipeline.client.SubmitFlinkJobResponse;
import com.streamcraft.service.pipeline.model.Pipeline;
import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import com.streamcraft.service.pipeline.persistence.PipelineRepository;
import com.streamcraft.service.pipeline.web.SavePipelineRequest;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import com.streamcraft.service.runtime.model.RuntimeTargetStatus;
import com.streamcraft.service.runtime.model.RuntimeTargetType;
import com.streamcraft.service.runtime.persistence.FlinkRuntimeTargetRepository;
import com.streamcraft.service.runtime.service.RuntimeTargetValidationScheduler;
import java.util.Base64;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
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
        "streamcraft.pipeline.reconciliation.interval=3600000", "streamcraft.auth.remember-me-key=execution-test", "streamcraft.deployment.namespace=test-namespace"
})
class TerminalReconciliationTests {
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

    @Autowired PipelineTerminalReconciler reconciler;
    @Autowired PipelineRunClaimService claims;

    @Test
    void onlyMatchingPositiveEvidenceRetiresTheAttemptAndPreservesNewEdits() {
        var id = first.getId();
        var job = service.run(id, null).getLastJobId();
        var claim = claims.claim(id, job, "owner");
        claims.markSubmitted(claim);
        when(metrics.observeJob(any(), anyString())).thenReturn(
                new JobObservation("JOB_NOT_FOUND", "UNKNOWN", null, null, null, null),
                new JobObservation("OK", "CANCELLING", PipelineRunStatus.RUNNING, null, null, null))
            .thenAnswer(call -> {
                assertThat(TransactionSynchronizationManager.isActualTransactionActive()).isFalse();
                crud.save(new SavePipelineRequest(id, first.getName(), null, GRAPH.replace("input-v1", "newer")));
                return new JobObservation("OK", "CANCELED", PipelineRunStatus.STOPPED, null, null, null);
            });
        for (int i = 0; i < 2; i++) {
            reconciler.scan();
            assertThat(snapshots.requiresDeploymentId(id)).isTrue();
            assertThat(claims.find(id).orElseThrow().isActive()).isTrue();
            assertThat(pipelines.findById(id).orElseThrow().getLastRunStatus()).isEqualTo(PipelineRunStatus.RUNNING);
        }
        reconciler.scan();
        var saved = pipelines.findById(id).orElseThrow();
        assertThat(saved.getLastRunStatus()).isEqualTo(PipelineRunStatus.STOPPED);
        assertThat(saved.getDefinitionJson()).contains("newer");
        assertThat(snapshots.acceptedRevisionFor(saved)).isEqualTo(1L);
        assertThat(snapshots.requiresDeploymentId(id)).isFalse();
        assertThat(claims.find(id).orElseThrow().isActive()).isFalse();
    }

    @Test
    void changingTheTargetDuringTheProbeRollsBackTheStatusAndKeepsTheFence() {
        var id = first.getId();
        service.run(id, null);
        when(metrics.observeJob(any(), anyString())).thenAnswer(call -> {
            target.setConnectionRevision(UUID.randomUUID().toString());
            targets.saveAndFlush(target);
            return new JobObservation("OK", "FINISHED", PipelineRunStatus.STOPPED, null, null, null);
        });
        reconciler.scan();
        assertThat(pipelines.findById(id).orElseThrow().getLastRunStatus()).isEqualTo(PipelineRunStatus.RUNNING);
        assertThat(snapshots.requiresDeploymentId(id)).isTrue();
    }
}

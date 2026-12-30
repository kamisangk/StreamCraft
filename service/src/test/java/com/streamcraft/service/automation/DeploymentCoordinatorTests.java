package com.streamcraft.service.automation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.streamcraft.service.automation.DeploymentLedger.Attempt;
import com.streamcraft.service.flink.client.FlinkSavepointClient;
import com.streamcraft.service.flink.client.FlinkSavepointClient.Result;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.io.TempDir;
import com.streamcraft.service.pipeline.client.FlinkJobGateway;
import com.streamcraft.service.pipeline.client.FlinkMetricsClient;
import com.streamcraft.service.pipeline.client.FlinkMetricsClient.JobObservation;
import com.streamcraft.service.pipeline.client.SubmitFlinkJobRequest;
import com.streamcraft.service.pipeline.client.SubmitFlinkJobResponse;
import com.streamcraft.service.pipeline.model.Pipeline;
import com.streamcraft.service.pipeline.model.PipelineRunClaimStatus;
import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import com.streamcraft.service.pipeline.persistence.PipelineRepository;
import com.streamcraft.service.pipeline.service.PipelineCrudService;
import com.streamcraft.service.pipeline.service.PipelineExecutionService;
import com.streamcraft.service.pipeline.service.PipelineExecutionSnapshots;
import com.streamcraft.service.pipeline.service.PipelineRunClaimService;
import com.streamcraft.service.pipeline.web.SavePipelineRequest;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import com.streamcraft.service.runtime.model.RuntimeTargetStatus;
import com.streamcraft.service.runtime.model.RuntimeTargetType;
import com.streamcraft.service.runtime.persistence.FlinkRuntimeTargetRepository;
import com.streamcraft.service.runtime.service.FlinkRuntimeTargetService;
import com.streamcraft.service.runtime.service.RuntimeTargetValidationScheduler;
import java.util.Base64;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:deployments-${random.uuid};DB_CLOSE_DELAY=-1",
        "spring.jpa.database-platform=org.hibernate.dialect.H2Dialect", "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.hikari.maximum-pool-size=2", "streamcraft.auth.remember-me-key=deployment-test",
        "streamcraft.deployment.namespace=test-namespace"})
class DeploymentCoordinatorTests {
    private static final String GRAPH = """
            {"pipelineId":"http-test","nodes":[{"id":"a","type":"SOURCE","operator":"HTTP_SOURCE",
            "config":{"url":"http://localhost/in?private=value","maxPolls":0}},
            {"id":"b","type":"SINK","operator":"HTTP_SINK","config":{"url":"http://localhost/out","method":"POST"}}],
            "edges":[{"id":"ab","sourceNodeId":"a","sourcePortId":"records","targetNodeId":"b","targetPortId":"records"}]}
            """;
    private static final String OWNER = "operator";
    private static final JobObservation MISSING = new JobObservation("JOB_NOT_FOUND", "UNKNOWN", null, null, null, null);
    @Autowired PipelineCrudService crud;
    @Autowired PipelineRepository pipelines;
    @Autowired PipelineExecutionService manual;
    @Autowired PipelineExecutionSnapshots snapshots;
    @Autowired PipelineRunClaimService claims;
    @Autowired FlinkRuntimeTargetRepository targets;
    @Autowired FlinkRuntimeTargetService runtime;
    @Autowired JdbcTemplate jdbc;
    @Autowired TransactionTemplate tx;
    @Autowired ReleasePlans plans;
    @Autowired DeploymentCoordinator coordinator;
    @Autowired DeploymentLedger ledger;
    @MockBean FlinkJobGateway gateway;
@Autowired ReplacementPolicy replacements;
@MockBean FlinkSavepointClient savepoints;
    @MockBean FlinkMetricsClient metrics;
    @MockBean RuntimeTargetValidationScheduler scheduler;
    @MockBean DeploymentWorker scheduledWorker;
    @MockBean ReleaseAccess access;
    private DeploymentWorker worker;
    private FlinkRuntimeTarget target;
    private Pipeline pipeline;
    private Long id;
    private final String key = uuid();

    @TempDir static Path directory;

    @DynamicPropertySource
    static void credentials(DynamicPropertyRegistry properties) {
        properties.add("streamcraft.replacement.enabled", () -> true);
        properties.add("streamcraft.replacement.directory", () -> directory.toUri().toString());
        properties.add("STREAMCRAFT_FLINK_CREDENTIAL_KEY", () -> Base64.getEncoder().encodeToString(new byte[32]));
    }

    @BeforeEach
    void setup() {
        worker = worker();
        target = new FlinkRuntimeTarget();
        target.setId(1L);
        target.setJobManagerUrl("http://localhost:8081");
        target.setType(RuntimeTargetType.FLINK_STANDALONE);
        target.setStatus(RuntimeTargetStatus.CONNECTED);
        target.setConnectionRevision(uuid());
        targets.saveAndFlush(target);
        pipeline = crud.save(new SavePipelineRequest(null, uuid(), null, GRAPH));
        id = pipeline.getId();
        when(access.enabled()).thenReturn(true);
        when(access.allowed(OWNER)).thenReturn(true);
        when(gateway.submit(any())).thenAnswer(call -> {
            assertThat(TransactionSynchronizationManager.isActualTransactionActive()).isFalse();
            SubmitFlinkJobRequest request = call.getArgument(0);
            return request == null ? null : new SubmitFlinkJobResponse(request.jobId(), "discard process output");
        });
    }

    @Test
    void competingConfirmationsConsumeOnePlanAndOneJobAndOnlyRawRunningCompletesStartup() throws Exception {
        var plan = review();
        var ready = new CyclicBarrier(2);
        var other = CompletableFuture.supplyAsync(() -> {
            try {
                ready.await(10, TimeUnit.SECONDS);
            } catch (Exception ex) {
                throw new AssertionError(ex);
            }
            return coordinator.confirm(plan, key);
        });
        ready.await(10, TimeUnit.SECONDS);
        Deployment accepted = coordinator.confirm(plan, key);
        assertThat(other.get(10, TimeUnit.SECONDS).deploymentId()).isEqualTo(accepted.deploymentId());
        assertThat(accepted.jobId()).matches("[0-9a-f]{32}");
        assertThat(coordinator.history(OWNER, id)).hasSize(1);
        assertThat(coordinator.history("other", id)).isEmpty();
        assertThat(coordinator.find("other", accepted.deploymentId())).isEmpty();
        assertThatThrownBy(() -> coordinator.replay(OWNER, plan.planId(), uuid(), key)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> coordinator.confirm(plan, uuid())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> manual.run(id, null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> crud.delete(id)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> manual.stop(id)).isInstanceOf(IllegalArgumentException.class);
        var current = row(accepted);
        assertThat(ledger.due()).contains(current);
        doAnswer(call -> {
            assertThat(TransactionSynchronizationManager.isActualTransactionActive()).isFalse();
            SubmitFlinkJobRequest request = call.getArgument(0);
            assertThat(request.pipelineDefinitionUrl()).endsWith("?deploymentId=" + accepted.deploymentId());
            assertThat(request.testMode()).isFalse();
            assertThat(request.parallelism()).isEqualTo(2);
            assertThat(request.jobId()).isEqualTo(accepted.jobId());
            assertThat(view(accepted).phase()).isEqualTo("SUBMITTING");
            crud.save(new SavePipelineRequest(id, pipeline.getName(), null, GRAPH.replace("private", "edited"), 1L));
            assertThat(snapshots.resolve(id, accepted.deploymentId())).contains("private").doesNotContain("edited");
            return new SubmitFlinkJobResponse(request.jobId(), "private output");
        }).when(gateway).submit(any());
        worker.process(current);
        worker.process(current);
        assertThat(view(accepted).phase()).isEqualTo("VERIFYING");
        Pipeline acknowledged = pipelines.findById(id).orElseThrow();
        assertThat(acknowledged.getEditRevision()).isEqualTo(2L);
        assertThat(snapshots.acceptedRevisionFor(acknowledged)).isEqualTo(1L);
        assertThat(acknowledged.getLastRunStatus()).isNull();
        when(metrics.observeJob(any(), eq(accepted.jobId()))).thenReturn(observed("INITIALIZING"), observed("RUNNING"));
        worker.process(row(accepted));
        assertThat(view(accepted).phase()).isEqualTo("VERIFYING");
        assertThat(view(accepted).rawState()).isEqualTo("INITIALIZING");
        worker.process(row(accepted));
        assertThat(view(accepted).events()).extracting(Deployment.Event::phase)
                .containsExactly("PREFLIGHT", "SUBMITTING", "VERIFYING", "VERIFYING", "RUNNING");
        assertThat(view(accepted).toString()).doesNotContain("private", "edited");
        assertThat(pipelines.findById(id).orElseThrow().getLastRunStatus()).isEqualTo(PipelineRunStatus.RUNNING);
        verify(gateway).submit(any());
    }

    @Test
    void workerRestartAfterSendingOnlyObservesExpectedJobEvenWithConfirmationsDisabled() {
        var plan = review();
        var accepted = coordinator.confirm(plan, key);
        doAnswer(call -> { throw new AssertionError("worker stopped after external call"); }).when(gateway).submit(any());
        assertThatThrownBy(() -> worker.process(row(accepted))).isInstanceOf(AssertionError.class);
        assertThat(view(accepted).phase()).isEqualTo("SUBMITTING");
        when(access.enabled()).thenReturn(false);
        DeploymentWorker recovered = worker();
        recovered.process(row(accepted));
        assertThat(view(accepted).phase()).isEqualTo("RECONCILING");
        when(metrics.observeJob(any(), eq(accepted.jobId()))).thenReturn(MISSING, observed("RUNNING"));
        recovered.process(row(accepted));
        assertThat(view(accepted).reason()).isEqualTo("JOB_NOT_FOUND");
        assertThatThrownBy(() -> manual.run(id, null)).isInstanceOf(IllegalArgumentException.class);
        recovered.process(row(accepted));
        assertThat(coordinator.confirm(plan, key).phase()).isEqualTo("RUNNING");
        verify(gateway).submit(any());
    }

    @Test
    void mismatchedAckAndTimeoutExhaustBudgetUntilOwnerRequestsReadOnlyRecheck() {
        var accepted = coordinator.confirm(review(), key);
        when(gateway.submit(any())).thenReturn(new SubmitFlinkJobResponse("wrong-job", "private output"));
        worker.process(row(accepted));
        assertThat(view(accepted).reason()).isEqualTo("JOB_ID_MISMATCH");
        when(metrics.observeJob(any(), eq(accepted.jobId()))).thenAnswer(call -> {
            assertThat(TransactionSynchronizationManager.isActualTransactionActive()).isFalse();
            return new JobObservation("TIMEOUT", "UNKNOWN", null, null, null, null);
        });
        for (int i = 0; i < 12; i++) worker.process(row(accepted));
        assertThat(view(accepted).phase()).isEqualTo("NEEDS_REVIEW");
        assertThat(view(accepted).reason()).isEqualTo("TIMEOUT");
        assertThat(ledger.due()).doesNotContain(row(accepted));
        assertThatThrownBy(() -> manual.run(id, null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> coordinator.recheck("other", accepted.deploymentId())).isInstanceOf(SecurityException.class);
        when(access.enabled()).thenReturn(false);
        assertThat(coordinator.recheck(OWNER, accepted.deploymentId()).phase()).isEqualTo("RECONCILING");
        assertThatThrownBy(() -> coordinator.recheck(OWNER, accepted.deploymentId())).isInstanceOf(IllegalArgumentException.class);
        when(metrics.observeJob(any(), eq(accepted.jobId()))).thenReturn(observed("RUNNING"));
        worker.process(row(accepted));
        assertThat(view(accepted).phase()).isEqualTo("RUNNING");
        verify(gateway).submit(any());
    }

    @Test
    void failedStartupRequiresFreshReviewAndRechecksPriorJobBeforeBothAcceptanceAndSubmission() {
        var first = coordinator.confirm(review(), key);
        worker.process(row(first));
        when(metrics.observeJob(any(), eq(first.jobId()))).thenReturn(observed("FAILED"));
        worker.process(row(first));
        assertThat(view(first).phase()).isEqualTo("FAILED");
        assertThat(snapshots.requiresDeploymentId(id)).isFalse();
        assertThatThrownBy(() -> manual.run(id, null)).isInstanceOf(IllegalArgumentException.class);
        var next = review();
        assertThat(next.priorJobId()).isEqualTo(first.jobId());
        when(metrics.observeJob(any(), eq(first.jobId()))).thenReturn(MISSING, observed("FAILED"), observed("RUNNING"));
        assertThatThrownBy(() -> coordinator.confirm(next, uuid())).isInstanceOf(IllegalArgumentException.class);
        var second = coordinator.confirm(next, uuid());
        assertThatThrownBy(this::review).isInstanceOfSatisfying(ReleasePlans.Rejected.class,
                rejection -> assertThat(rejection.code).isEqualTo("JOB_UNCONFIRMED"));
        worker.process(row(second));
        assertThat(view(second).reason()).isEqualTo("PREFLIGHT_FAILED");
        verify(gateway).submit(any());
        when(metrics.observeJob(any(), eq(first.jobId()))).thenReturn(observed("FAILED"));
        var third = coordinator.confirm(review(), uuid());
        worker.process(row(third));
        when(metrics.observeJob(any(), eq(third.jobId()))).thenReturn(observed("RUNNING"));
        worker.process(row(third));
        assertThat(view(third).phase()).isEqualTo("RUNNING");
        verify(gateway, times(2)).submit(any());
        assertThat(coordinator.history(OWNER, id)).extracting(Deployment::jobId)
                .containsExactly(third.jobId(), second.jobId(), first.jobId());
    }

    @Test
    void stalePlanRevocationAndCredentialRotationNeverSubmit() {
        var stale = review();
        crud.save(new SavePipelineRequest(id, pipeline.getName(), null, GRAPH, 1L));
        assertThatThrownBy(() -> coordinator.confirm(stale, key)).isInstanceOf(IllegalArgumentException.class);
        var valid = plans.prepare(OWNER, id, 2L, 2);
        var accepted = coordinator.confirm(valid, key);
        when(access.allowed(OWNER)).thenReturn(false);
        worker.process(row(accepted));
        assertThat(view(accepted).reason()).isEqualTo("ACCESS_REVOKED");
        assertThat(snapshots.requiresDeploymentId(id)).isFalse();
        when(access.allowed(OWNER)).thenReturn(true);
        var replacement = coordinator.confirm(plans.prepare(OWNER, id, 2L, 2), uuid());
        target.setConnectionRevision(uuid());
        targets.saveAndFlush(target);
        worker.process(row(replacement));
        assertThat(view(replacement).reason()).isEqualTo("TARGET_CHANGED");
        verify(gateway, never()).submit(any());
    }

    @Test
    void kafkaLostReplyAndStaleWorkersCannotReleaseOrOverwriteCurrentClaim() {
        var accepted = kafkaDeployment();
        var before = row(accepted);
        var initial = claims.find(id).orElseThrow();
        assertThat(initial.getOwnerToken()).isEqualTo(before.token());
        assertThat(initial.getJobId()).isEqualTo(before.jobId());
        when(gateway.submit(any())).thenThrow(new IllegalStateException("private diagnostic"));
        worker.process(before);
        assertThat(view(accepted).phase()).isEqualTo("RECONCILING");
        assertThat(claims.find(id).orElseThrow().getLastError()).isEqualTo("UNCONFIRMED");
        var observing = row(accepted);
        when(metrics.observeJob(any(), anyString())).thenReturn(observed("FINISHED"));
        assertThatThrownBy(() -> manual.run(id, null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> crud.delete(id)).isInstanceOf(IllegalArgumentException.class);
        assertThat(claims.find(id).orElseThrow().isActive()).isTrue();
        worker.process(observing);
        assertThat(view(accepted).phase()).isEqualTo("FAILED");
        assertThat(claims.find(id).orElseThrow().getStatus()).isEqualTo(PipelineRunClaimStatus.RELEASED);
        claims.claim(id, "a".repeat(32), "other-owner");
        worker.process(before);
        worker.process(observing);
        assertThat(claims.find(id).orElseThrow().getOwnerToken()).isEqualTo("other-owner");
        assertThat(claims.find(id).orElseThrow().isActive()).isTrue();
        verify(gateway).submit(any());
    }

    @Test
    void changedKafkaOwnerFailsBeforeSubmissionAndLeavesTheSuccessorUntouched() {
        var accepted = kafkaDeployment();
        changeClaimOwner();
        worker.process(row(accepted));
        assertThat(view(accepted).phase()).isEqualTo("FAILED");
        assertThat(ledger.due()).doesNotContain(row(accepted));
        assertThat(snapshots.requiresDeploymentId(id)).isFalse();
        assertThat(claims.find(id).orElseThrow().getOwnerToken()).isEqualTo("successor");
        assertThat(claims.find(id).orElseThrow().isActive()).isTrue();
        verify(gateway, never()).submit(any());
    }

    @Test
    void changedKafkaOwnerWhileSendingKeepsTheFenceAndDisallowsReleaseByStaleWorker() {
        var accepted = kafkaDeployment();
        doAnswer(call -> {
            changeClaimOwner();
            return new SubmitFlinkJobResponse(accepted.jobId(), "acknowledged");
        }).when(gateway).submit(any());
        worker.process(row(accepted));
        assertThat(view(accepted).phase()).isEqualTo("NEEDS_REVIEW");
        assertThat(snapshots.requiresDeploymentId(id)).isTrue();
        when(metrics.observeJob(any(), eq(accepted.jobId()))).thenReturn(observed("FAILED"));
        coordinator.recheck(OWNER, accepted.deploymentId());
        worker.process(row(accepted));
        assertThat(view(accepted).phase()).isEqualTo("NEEDS_REVIEW");
        assertThat(claims.find(id).orElseThrow().getOwnerToken()).isEqualTo("successor");
        assertThat(claims.find(id).orElseThrow().isActive()).isTrue();
        verify(gateway).submit(any());
    }

    @Test
    void staleAuthorizationCannotCommitAfterACompetingManualSubmission() {
        var plan = review();
        doAnswer(call -> {
            assertThatThrownBy(() -> coordinator.confirm(plan, key)).isInstanceOf(IllegalArgumentException.class);
            SubmitFlinkJobRequest request = call.getArgument(0);
            return new SubmitFlinkJobResponse(request.jobId(), "accepted");
        }).when(gateway).submit(any());
        manual.run(id, null);
        assertThatThrownBy(() -> coordinator.confirm(plan, key)).isInstanceOf(IllegalArgumentException.class);
        assertThat(coordinator.history(OWNER, id)).isEmpty();
        verify(gateway).submit(any());
    }

    @Test
    void credentialRotationAfterSubmitBlocksVerificationAndRetiredJobNeedsFreshTerminalProof() {
        var accepted = coordinator.confirm(review(), key);
        worker.process(row(accepted));
        String original = target.getConnectionRevision();
        target.setConnectionRevision(uuid());
        targets.saveAndFlush(target);
        worker.process(row(accepted));
        assertThat(view(accepted).reason()).isEqualTo("TARGET_CHANGED");
        verify(metrics, never()).observeJob(any(), anyString());
        target.setConnectionRevision(original);
        targets.saveAndFlush(target);
        var stopped = new JobObservation("OK", "CANCELED", PipelineRunStatus.STOPPED, null, null, null);
        when(metrics.observeJob(any(), eq(accepted.jobId()))).thenReturn(observed("RUNNING"), stopped, MISSING, stopped);
        worker.process(row(accepted));
        assertThat(view(accepted).phase()).isEqualTo("RUNNING");
        assertThat(manual.stop(id).getLastRunStatus()).isEqualTo(PipelineRunStatus.STOPPED);
        assertThat(snapshots.requiresDeploymentId(id)).isFalse();
        assertThatThrownBy(() -> manual.run(id, null)).isInstanceOf(IllegalArgumentException.class);
        assertThat(manual.run(id, null).getLastJobId()).isNotEqualTo(accepted.jobId());
        verify(gateway, times(2)).submit(any());
    }

    @Test
    void replacementRequiresVerifiedIdentityAndOnlyThresholdCanChange() {
        var legacy = runningKafka(false);
        assertThatThrownBy(() -> plans.prepare(OWNER, id, 3, 1)).isInstanceOf(ReleasePlans.Rejected.class);
        assertThat(view(legacy).phase()).isEqualTo("RUNNING");
        verify(savepoints, never()).stop(any(), any(), any(), any());
    }

    @Test
    void savepointFailureReturnsTheFenceToTheVerifiedWriter() {
        var first = runningKafka(true);
        assertThatThrownBy(() -> plans.prepare(OWNER, id, 3, 2)).isInstanceOf(ReleasePlans.Rejected.class);
        var attempt = coordinator.confirm(plans.prepare(OWNER, id, 3, 1), uuid());
        when(savepoints.poll(any(), eq(first.jobId()), eq(attempt.triggerId()))).thenReturn(new Result("FAILED", null));
        worker.process(row(attempt));
        worker.process(row(attempt));
        assertThat(view(attempt).reason()).isEqualTo("SAVEPOINT_FAILED");
        assertThat(snapshots.resolve(id, first.deploymentId())).contains("amount >= 200");
        crud.save(new SavePipelineRequest(id, pipeline.getName(), null, ReleaseApiTests.KAFKA
                .replace("200", "300").replace("orders", "other"), 3L));
        assertThatThrownBy(() -> plans.prepare(OWNER, id, 4, 1)).isInstanceOf(ReleasePlans.Rejected.class);
        verify(gateway).submit(any());
    }

    @Test
    void stopCrashReconcilesTriggerAndRequiresMetadataTerminalAndRestoreEvidence() throws Exception {
        var first = runningKafka(true);
        var attempt = coordinator.confirm(plans.prepare(OWNER, id, 3, 1), uuid());
        assertThatThrownBy(() -> manual.stop(id)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> manual.run(id, null)).isInstanceOf(IllegalArgumentException.class);
        doAnswer(call -> {
            assertThat(TransactionSynchronizationManager.isActualTransactionActive()).isFalse();
            assertThat(view(attempt).phase()).isEqualTo("STOPPING");
            throw new AssertionError("worker stopped");
        }).when(savepoints).stop(any(), eq(first.jobId()), any(), eq(attempt.triggerId()));
        var original = row(attempt);
        assertThatThrownBy(() -> worker.process(original)).isInstanceOf(AssertionError.class);
        worker = worker();
        worker.process(original);
        Path path = Files.createTempDirectory(directory, "savepoint");
        String location = path.toUri().toString();
        when(savepoints.poll(any(), eq(first.jobId()), eq(attempt.triggerId())))
                .thenReturn(new Result("PENDING", null), new Result("COMPLETED", location));
        worker.process(row(attempt));
        worker.process(row(attempt));
        assertThat(view(attempt).savepoint()).isEqualTo(location);
        when(metrics.observeJob(any(), eq(first.jobId()))).thenReturn(MISSING, observed("FINISHED"));
        worker.process(row(attempt));
        assertThat(view(attempt).oldState()).isEqualTo("UNKNOWN");
        worker.process(row(attempt));
        assertThat(view(attempt).reason()).isEqualTo("STORAGE_UNAVAILABLE");
        verify(gateway).submit(any());
        Files.writeString(path.resolve("_metadata"), "saved");
        worker.process(row(attempt));
        when(metrics.observeJob(any(), eq(attempt.jobId()))).thenReturn(observed("RUNNING"));
        when(savepoints.restored(any(), eq(attempt.jobId()), eq(location))).thenReturn(false, true);
        worker.process(row(attempt));
        assertThat(view(attempt).reason()).isEqualTo("RESTORE_UNVERIFIED");
        worker.process(row(attempt));
        assertThat(view(attempt).phase()).isEqualTo("RUNNING");
        verify(savepoints).stop(any(), any(), any(), any());
        verify(gateway).submit(org.mockito.ArgumentMatchers.argThat(request -> location.equals(request.restoreSavepoint())
                && "filter-v1".equals(request.operatorIdentity())));
        var rollback = plans.prepare(OWNER, id, 3, 1, true);
        assertThat(rollback.transition().mode()).isEqualTo(ReleasePlan.Mode.ROLLBACK);
        assertThat(coordinator.confirm(rollback, uuid()).baseRevision()).isEqualTo(4);
        assertThat(pipelines.findById(id).orElseThrow().getDefinitionJson()).contains("amount >= 200");
    }

    @Test
    void confirmedRecoveryAfterTerminalFailurePublishesPreviousConfigurationOnce() throws Exception {
        var first = runningKafka(true);
        var attempt = coordinator.confirm(plans.prepare(OWNER, id, 3, 1), uuid());
        Path path = Files.createTempDirectory(directory, "savepoint");
        Files.writeString(path.resolve("_metadata"), "saved");
        String location = path.toUri().toString();
        when(savepoints.poll(any(), any(), any())).thenReturn(new Result("COMPLETED", location));
        worker.process(row(attempt));
        worker.process(row(attempt));
        when(metrics.observeJob(any(), eq(first.jobId()))).thenReturn(observed("FINISHED"));
        worker.process(row(attempt));
        when(metrics.observeJob(any(), eq(attempt.jobId()))).thenReturn(MISSING, observed("FAILED"));
        worker.process(row(attempt));
        assertThatThrownBy(() -> plans.prepare(OWNER, id, 3, 1, true)).isInstanceOf(ReleasePlans.Rejected.class);
        worker.process(row(attempt));
        assertThat(view(attempt).phase()).isEqualTo("RECOVERY_REQUIRED");
        assertThatThrownBy(() -> manual.run(id, null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> plans.prepare(OWNER, id, 3, 1)).isInstanceOf(ReleasePlans.Rejected.class);
        var plan = plans.prepare(OWNER, id, 3, 1, true);
        assertThat(plan.transition().mode()).isEqualTo(ReleasePlan.Mode.RECOVER);
        assertThat(plan.transition().position()).isEqualTo(location);
        assertThat(pipelines.findEditRevision(id)).contains(3L);
        var recovery = coordinator.confirm(plan, key);
        assertThat(coordinator.confirm(plan, key).deploymentId()).isEqualTo(recovery.deploymentId());
        assertThat(pipelines.findEditRevision(id)).contains(4L);
        assertThat(snapshots.resolve(id, recovery.deploymentId())).contains("amount >= 200");
        worker.process(row(recovery));
        when(metrics.observeJob(any(), eq(recovery.jobId()))).thenReturn(observed("RUNNING"));
        when(savepoints.restored(any(), eq(recovery.jobId()), eq(location))).thenReturn(true);
        worker.process(row(recovery));
        assertThat(view(recovery).phase()).isEqualTo("RUNNING");
        verify(savepoints).stop(any(), any(), any(), any());
        verify(gateway, times(3)).submit(any());
    }

    @Test
    void recheckAfterLostStopResponseObservesOnlyAndRecoveryRequiresFreshConfirmation() throws Exception {
        var first = runningKafka(true);
        var attempt = coordinator.confirm(plans.prepare(OWNER, id, 3, 1), uuid());
        when(savepoints.stop(any(), any(), any(), any())).thenThrow(new IllegalStateException("lost response"));
        worker.process(row(attempt));
        assertThat(view(attempt).reason()).isEqualTo("UNCONFIRMED");
        when(savepoints.poll(any(), any(), any())).thenReturn(new Result("PENDING", null));
        for (int i = 0; i < 12; i++) worker.process(row(attempt));
        assertThat(view(attempt).phase()).isEqualTo("NEEDS_REVIEW");
        assertThatThrownBy(() -> plans.prepare(OWNER, id, 3, 1, true)).isInstanceOf(ReleasePlans.Rejected.class);
        coordinator.recheck(OWNER, attempt.deploymentId());
        Path path = Files.createTempDirectory(directory, "savepoint");
        Files.writeString(path.resolve("_metadata"), "saved");
        String location = path.toUri().toString();
        when(savepoints.poll(any(), any(), any())).thenReturn(new Result("COMPLETED", location));
        worker.process(row(attempt));
        when(metrics.observeJob(any(), eq(first.jobId()))).thenReturn(MISSING, observed("CANCELED"), observed("FINISHED"));
        worker.process(row(attempt));
        assertThat(view(attempt).oldState()).isEqualTo("UNKNOWN");
        worker.process(row(attempt));
        assertThat(view(attempt).oldState()).isEqualTo("CANCELED");
        worker.process(row(attempt));
        assertThat(view(attempt).phase()).isEqualTo("RECOVERY_REQUIRED");
        verify(gateway).submit(any());
        verify(savepoints).stop(any(), any(), any(), any());
        var recoveryPlan = plans.prepare(OWNER, id, 3, 1, true);
        assertThat(recoveryPlan.priorJobId()).isEqualTo(first.jobId());
        assertThat(recoveryPlan.transition().position()).isEqualTo(location);
        var recovery = coordinator.confirm(recoveryPlan, uuid());
        worker.process(row(recovery));
        verify(gateway, times(2)).submit(any());
    }

    @Test
    void revokedAdminAndStaleTargetNeverStopAndExpiredSnapshotNeedsNewPlan() throws Exception {
        var first = runningKafka(true);
        var denied = coordinator.confirm(plans.prepare(OWNER, id, 3, 1), uuid());
        when(access.allowed(OWNER)).thenReturn(false);
        worker.process(row(denied));
        assertThat(view(denied).reason()).isEqualTo("ACCESS_REVOKED");
        when(access.allowed(OWNER)).thenReturn(true);
        var stale = coordinator.confirm(plans.prepare(OWNER, id, 3, 1), uuid());
        String original = target.getConnectionRevision();
        target.setConnectionRevision(uuid());
        targets.saveAndFlush(target);
        worker.process(row(stale));
        assertThat(view(stale).reason()).isEqualTo("TARGET_CHANGED");
        target.setConnectionRevision(original);
        targets.saveAndFlush(target);
        verify(savepoints, never()).stop(any(), any(), any(), any());
        var accepted = coordinator.confirm(plans.prepare(OWNER, id, 3, 1), uuid());
        worker.process(row(accepted));
        Path path = Files.createTempDirectory(directory, "savepoint");
        Files.writeString(path.resolve("_metadata"), "saved");
        when(savepoints.poll(any(), any(), any())).thenReturn(new Result("COMPLETED", path.toUri().toString()));
        worker.process(row(accepted));
        jdbc.update("update pipeline_executions set expires_at_ms = 0 where deployment_id = ?", accepted.deploymentId());
        when(metrics.observeJob(any(), eq(first.jobId()))).thenReturn(observed("FINISHED"));
        worker().process(row(accepted));
        assertThat(view(accepted).phase()).isEqualTo("RECOVERY_REQUIRED");
        verify(gateway).submit(any());
        var recovery = plans.prepare(OWNER, id, 3, 1, true);
        assertThat(recovery.transition().mode()).isEqualTo(ReleasePlan.Mode.RECOVER);
        assertThat(coordinator.confirm(recovery, uuid()).baseRevision()).isEqualTo(4);
    }

    @Test
    void definiteStopRefusalReturnsFenceOnlyAfterConfirmingOriginalJobStillRunning() {
        var first = runningKafka(true);
        var denied = coordinator.confirm(plans.prepare(OWNER, id, 3, 1), uuid());
        when(savepoints.stop(any(), any(), any(), any())).thenThrow(new FlinkSavepointClient.Refused());
        worker.process(row(denied));
        assertThat(view(denied).phase()).isEqualTo("FAILED");
        assertThat(view(denied).reason()).isEqualTo("SAVEPOINT_FAILED");
        assertThat(view(denied).oldState()).isEqualTo("RUNNING");
        assertThat(snapshots.resolve(id, first.deploymentId())).contains("amount >= 200");
        var second = coordinator.confirm(plans.prepare(OWNER, id, 3, 1), uuid());
        when(metrics.observeJob(any(), eq(first.jobId()))).thenReturn(observed("RUNNING"), MISSING);
        worker.process(row(second));
        assertThat(view(second).phase()).isEqualTo("SAVEPOINT_PENDING");
        assertThat(view(second).oldState()).isEqualTo("UNKNOWN");
        assertThatThrownBy(() -> manual.stop(id)).isInstanceOf(IllegalArgumentException.class);
        verify(gateway).submit(any());
    }

    private Deployment runningKafka(boolean eligible) {
        when(gateway.supportsRestore()).thenReturn(eligible);
        crud.save(new SavePipelineRequest(id, pipeline.getName(), null, ReleaseApiTests.KAFKA, 1L));
        var first = coordinator.confirm(plans.prepare(OWNER, id, 2, 1), uuid());
        worker.process(row(first));
        when(metrics.observeJob(any(), eq(first.jobId()))).thenReturn(observed("RUNNING"));
        worker.process(row(first));
        when(gateway.supportsRestore()).thenReturn(true);
        crud.save(new SavePipelineRequest(id, pipeline.getName(), null, ReleaseApiTests.KAFKA.replace("200", "300"), 2L));
        return first;
    }

    private void changeClaimOwner() {
        jdbc.update("update pipeline_run_claims set owner_token = 'successor', version = version + 1 where pipeline_id = ?", id);
    }

    private Deployment kafkaDeployment() {
        String kafka = GRAPH.replace("HTTP_SINK", "KAFKA_SINK")
                .replace("\"url\":\"http://localhost/out\",\"method\":\"POST\"", """
                        "bootstrapServers":"broker.invalid:9092","topic":"test","format":"JSON",
                        "authType":"NONE","deliveryGuarantee":"EXACTLY_ONCE"
                        """);
        crud.save(new SavePipelineRequest(id, pipeline.getName(), null, kafka, 1L));
        var plan = new ReleasePlan(uuid(), uuid(), OWNER, id, 2L, PipelineExecutionSnapshots.targetFingerprint(target),
                null, "NONE", null, 1, "test-namespace", System.currentTimeMillis() + 60000,
                new ReleasePlan.Review("loopback", "http", "EXACTLY_ONCE", "test"), null);
        return coordinator.confirm(plan, key);
    }

    private DeploymentWorker worker() {
        return new DeploymentWorker(ledger, coordinator, pipelines, manual, snapshots, claims, runtime, metrics, tx, replacements, savepoints);
    }

    private ReleasePlan review() {
        return plans.prepare(OWNER, id, 1L, 2);
    }

    private Attempt row(Deployment accepted) {
        return ledger.find(OWNER, accepted.deploymentId()).orElseThrow();
    }

    private Deployment view(Deployment accepted) {
        return coordinator.find(OWNER, accepted.deploymentId()).orElseThrow();
    }

    private static JobObservation observed(String raw) {
        return new JobObservation("OK", raw, PipelineRunStatus.RUNNING, null, null, null);
    }

    private static String uuid() {
        return UUID.randomUUID().toString();
    }
}

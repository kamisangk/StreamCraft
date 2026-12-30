package com.streamcraft.service.pipeline.service;

import com.streamcraft.service.config.PipelineRuntimeProperties;
import com.streamcraft.service.config.PipelineDeploymentProperties;
import com.streamcraft.service.config.UiMessageService;
import com.streamcraft.service.pipeline.client.FlinkJobGateway;
import com.streamcraft.service.pipeline.client.PreviewFlinkJobRequest;
import com.streamcraft.service.pipeline.client.StopFlinkJobRequest;
import com.streamcraft.service.pipeline.client.StopFlinkJobResponse;
import com.streamcraft.service.pipeline.client.SubmitFlinkJobRequest;
import com.streamcraft.service.pipeline.client.SubmitFlinkJobResponse;
import com.streamcraft.service.pipeline.model.Pipeline;
import com.streamcraft.service.pipeline.model.PipelineRunClaim;
import com.streamcraft.service.pipeline.model.PipelineRunClaimStatus;
import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import com.streamcraft.service.pipeline.persistence.PipelineRepository;
import com.streamcraft.service.pipeline.web.PipelinePreviewRequest;
import com.streamcraft.service.pipeline.web.PipelinePreviewResponse;
import com.streamcraft.service.pipeline.web.RunPipelineRequest;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

@Service
public class PipelineExecutionService {

    // Allow for the 60s Core process timeout and delayed registration in Flink REST.
    private static final Duration SUBMISSION_GRACE = Duration.ofMinutes(2);

    private final PipelineRepository repository;
    private final PipelineDefinitionService definitionService;
    private final PipelineRuntimeStateSupport runtimeStateSupport;
    private final FlinkJobGateway flinkJobGateway;
    private final PipelineRuntimeProperties runtimeProperties;
    private final UiMessageService messages;
    private final PipelineRunClaimService claimService;
    private final PipelineDeploymentProperties deploymentProperties;
    private final PipelineExecutionSnapshots snapshots;

    @Autowired
    public PipelineExecutionService(
            PipelineRepository repository,
            PipelineDefinitionService definitionService,
            PipelineRuntimeStateSupport runtimeStateSupport,
            FlinkJobGateway flinkJobGateway,
            PipelineRuntimeProperties runtimeProperties,
            UiMessageService messages,
            PipelineRunClaimService claimService,
            PipelineDeploymentProperties deploymentProperties,
            PipelineExecutionSnapshots snapshots) {
        this.repository = repository;
        this.definitionService = definitionService;
        this.runtimeStateSupport = runtimeStateSupport;
        this.flinkJobGateway = flinkJobGateway;
        this.runtimeProperties = runtimeProperties;
        this.messages = messages == null ? UiMessageService.englishFallback() : messages;
        this.claimService = claimService;
        this.deploymentProperties = deploymentProperties;
        this.snapshots = Objects.requireNonNull(snapshots);
    }

    public PipelinePreviewResponse preview(PipelinePreviewRequest request) {
        String normalizedDefinition = definitionService.normalizeAndValidateForPreview(request.definitionJson());
        try {
            PipelinePreviewExecutionResult result = toPreviewExecutionResult(
                    flinkJobGateway.preview(new PreviewFlinkJobRequest(
                            normalizedDefinition,
                            1)));
            return definitionService.toPreviewResponse(normalizedDefinition, result);
        } catch (Exception exception) {
            throw new IllegalStateException(messages.get("pipeline.error.previewExecutionFailed"), exception);
        }
    }

    public Pipeline run(Long id, RunPipelineRequest request) {
        Pipeline pipeline = getStored(id);
        if (request != null && request.baseRevision() != null && request.baseRevision() != pipeline.getEditRevision()) {
            throw new PipelineRevisionConflictException(messages);
        }
        boolean requiresClaim = definitionService.validateForRun(pipeline.getDefinitionJson());
        FlinkRuntimeTarget runtimeTarget = runtimeStateSupport.requireRuntimeTarget();
        String deploymentNamespace = requiresClaim ? requireDeploymentNamespace() : null;
        String jobId = generateJobId();
        snapshots.assertManualRunAllowed(id);
        // A retired managed binding still names the only target and JobID that can prove termination.
        if (snapshots.managedJob(id, pipeline.getLastJobId()) && !snapshots.requiresDeploymentId(id)) {
            checkTarget(id, pipeline.getLastJobId(), runtimeTarget);
            if (confirmedStatus(pipeline, runtimeTarget) == PipelineRunStatus.RUNNING) throw alreadyRunning();
        }
        snapshots.reconcileTerminal(id);
        if (pipeline.getLastRunStatus() == PipelineRunStatus.RUNNING && !snapshots.hasJobBinding(pipeline)) {
            checkTarget(id, pipeline.getLastJobId(), runtimeTarget);
            if (confirmedStatus(pipeline, runtimeTarget) == PipelineRunStatus.RUNNING) {
                throw new IllegalArgumentException(messages.get("pipeline.error.executionActive"));
            }
            releaseTerminalClaim(id, pipeline.getLastJobId());
        }
        // A legacy Kafka submission can predate lastJobId and the editable graph may now be non-Kafka.
        if (!requiresClaim && claimService != null) {
            claimService.find(id).filter(PipelineRunClaim::isActive).ifPresent(existing -> {
                if (!isTerminal(existing, runtimeTarget)) throw alreadyRunning();
                claimService.releaseAfterTerminal(existing, "FLINK_JOB_TERMINAL");
            });
        }
        String reference = snapshots.prepare(pipeline, jobId, runtimeTarget);
        PipelineRunClaim claim = null;
        boolean submitting = false;
        boolean accepted = false;
        try {
            if (requiresClaim) {
                claim = claimOrReconcile(id, jobId, UUID.randomUUID().toString(), runtimeTarget);
            }
            SubmitFlinkJobRequest submission = buildSubmitRequest(id, request, runtimeTarget, jobId,
                    deploymentNamespace, reference);
            checkTarget(id, jobId, runtimeStateSupport.requireRuntimeTarget());
            submitting = true;
            SubmitFlinkJobResponse response = flinkJobGateway.submit(submission);
            requireMatchingSubmission(response, jobId);
            accepted = true;
            if (claim != null) claimService.markSubmitted(claim);
            return snapshots.submitted(pipeline, jobId, response.message());
        } catch (RuntimeException exception) {
            boolean uncertain = accepted || (submitting && isAmbiguousSubmissionFailure(exception));
            compensateClaimFailure(claim, uncertain, exception);
            if (!uncertain) {
                try {
                    snapshots.retire(id, jobId);
                } catch (RuntimeException cleanupFailure) {
                    exception.addSuppressed(cleanupFailure);
                }
            }
            throw exception;
        }
    }

    /** One call for a committed managed attempt. Only the coordinator may decide its outcome. */
    public SubmitFlinkJobResponse submitManaged(Long id, String reference, String jobId, int parallelism,
                                                 String namespace, FlinkRuntimeTarget target,
                                                 String identity, String restoreSavepoint) {
        checkTarget(id, jobId, runtimeStateSupport.requireRuntimeTarget());
        return flinkJobGateway.submit(new SubmitFlinkJobRequest(target.getJobManagerUrl(), buildDefinitionUrl(id, reference),
                false, parallelism, jobId, namespace, identity, restoreSavepoint));
    }

    private void checkTarget(Long pipelineId, String jobId, FlinkRuntimeTarget target) {
        if (!snapshots.targetMatches(pipelineId, jobId, target)) {
            throw new IllegalArgumentException(messages.get("pipeline.error.targetChanged"));
        }
    }

    private PipelineRunClaim claimOrReconcile(
            Long pipelineId,
            String jobId,
            String ownerToken,
            FlinkRuntimeTarget runtimeTarget) {
        for (int attempt = 0; attempt < 2; attempt++) {
            try {
                return claimServiceRequired().claim(pipelineId, jobId, ownerToken);
            } catch (PipelineRunClaimService.ClaimConflictException conflict) {
                PipelineRunClaim existing = conflict.claim();
                if (attempt > 0 || existing == null || !isTerminal(existing, runtimeTarget)) {
                    throw alreadyRunning();
                }
                try {
                    claimServiceRequired().releaseAfterTerminal(existing, "FLINK_JOB_TERMINAL");
                } catch (PipelineRunClaimService.ClaimConflictException raced) {
                    throw alreadyRunning();
                }
            }
        }
        throw alreadyRunning();
    }

    private boolean isTerminal(PipelineRunClaim claim, FlinkRuntimeTarget runtimeTarget) {
        if (claim.getJobId() == null || claim.getJobId().isBlank()) {
            return false;
        }
        if (claim.getStatus() == PipelineRunClaimStatus.SUBMITTING
                && (claim.getClaimedAt() == null || claim.getClaimedAt().plus(SUBMISSION_GRACE).isAfter(Instant.now()))) {
            return false;
        }
        snapshots.assertNoPendingDeployment(claim.getPipelineId());
        snapshots.assertClaimOwner(claim);
        checkTarget(claim.getPipelineId(), claim.getJobId(), runtimeTarget);
        Pipeline probe = new Pipeline();
        probe.setId(claim.getPipelineId());
        probe.setLastJobId(claim.getJobId());
        probe.setLastRunStatus(PipelineRunStatus.RUNNING);
        PipelineRunStatus status = confirmedStatus(probe, runtimeTarget);
        return status == PipelineRunStatus.FAILED || status == PipelineRunStatus.STOPPED;
    }

    private void requireMatchingSubmission(SubmitFlinkJobResponse response, String expectedJobId) {
        if (response == null || !expectedJobId.equalsIgnoreCase(response.jobId())) {
            throw new IllegalStateException(
                    "Flink gateway returned a different JobID than the claimed submission.");
        }
    }

    private void compensateClaimFailure(PipelineRunClaim claim, boolean uncertain, RuntimeException exception) {
        if (claim == null || claimService == null) {
            return;
        }
        try {
            if (uncertain) {
                claimService.recordUncertainSubmission(claim, exception.getMessage());
            } else {
                claimService.releaseAfterSubmitFailure(claim, exception.getMessage());
            }
        } catch (RuntimeException compensationFailure) {
            exception.addSuppressed(compensationFailure);
        }
    }

    private boolean isAmbiguousSubmissionFailure(RuntimeException exception) {
        if (exception.getCause() instanceof InterruptedException) {
            return true;
        }
        String message = exception.getMessage();
        if (message == null) {
            return false;
        }
        String normalized = message.toLowerCase(java.util.Locale.ROOT);
        return normalized.contains("timed out") || normalized.contains("timeout")
                || normalized.contains("different jobid") || normalized.contains("did not return streamcraft_job_id");
    }

    private String requireDeploymentNamespace() {
        if (deploymentProperties == null) {
            throw new IllegalStateException(
                    "streamcraft.deployment.namespace must be configured for Kafka EXACTLY_ONCE pipelines.");
        }
        return deploymentProperties.requiredNamespace();
    }

    private PipelineRunClaimService claimServiceRequired() {
        if (claimService == null) {
            throw new IllegalStateException("Pipeline run claim service is not configured.");
        }
        return claimService;
    }

    private IllegalArgumentException alreadyRunning() {
        return new IllegalArgumentException(messages.get("pipeline.error.alreadyRunning"));
    }

    private String generateJobId() {
        return UUID.randomUUID().toString().replace("-", "");
    }

    private PipelineRunStatus confirmedStatus(Pipeline pipeline, FlinkRuntimeTarget target) {
        var observation = runtimeStateSupport.observeJob(target, pipeline.getLastJobId());
        if (observation == null || !"OK".equals(observation.reason())) {
            throw new IllegalArgumentException(messages.get("pipeline.error.jobUnconfirmed"));
        }
        return PipelineExecutionSnapshots.terminal(observation) ? observation.status() : PipelineRunStatus.RUNNING;
    }

    public Pipeline stop(Long id) {
        // Single Service instance. Serialize cancellation with the transfer of the active execution fence.
        synchronized (snapshots) {
            return stopCurrent(id);
        }
    }

    private Pipeline stopCurrent(Long id) {
        snapshots.assertNoPendingDeployment(id);
        Pipeline pipeline = getStored(id);
        if (!hasText(pipeline.getLastJobId())) {
            throw new IllegalArgumentException(messages.get("pipeline.error.runningJobIdMissing"));
        }
        if (pipeline.getLastRunStatus() != PipelineRunStatus.RUNNING) {
            return pipeline;
        }
        FlinkRuntimeTarget runtimeTarget = runtimeStateSupport.requireRuntimeTarget();
        checkTarget(id, pipeline.getLastJobId(), runtimeTarget);
        PipelineRunStatus status = confirmedStatus(pipeline, runtimeTarget);
        if (status != PipelineRunStatus.RUNNING) {
            return terminalSnapshot(pipeline, status);
        }

        checkTarget(id, pipeline.getLastJobId(), runtimeStateSupport.requireRuntimeTarget());
        snapshots.assertNoPendingDeployment(id);
        StopFlinkJobResponse response;
        try {
            response = flinkJobGateway.stop(new StopFlinkJobRequest(
                    runtimeTarget.getJobManagerUrl(), pipeline.getLastJobId()));
        } catch (RuntimeException exception) {
            status = confirmedStatus(pipeline, runtimeTarget);
            if (status == PipelineRunStatus.RUNNING) {
                throw exception;
            }
            return terminalSnapshot(pipeline, status);
        }

        // Flink accepts cancellation asynchronously. A later stop or run can reconcile the claim.
        status = confirmedStatus(pipeline, runtimeTarget);
        pipeline.setLastRunMessage(response.message());
        if (status == PipelineRunStatus.RUNNING) {
            return pipeline;
        }
        return terminalSnapshot(pipeline, status);
    }

    private Pipeline terminalSnapshot(Pipeline pipeline, PipelineRunStatus status) {
        String message = status == PipelineRunStatus.FAILED
                ? messages.get("pipeline.error.flinkJobNotRunning")
                : pipeline.getLastRunMessage();
        repository.updateRunStatus(pipeline.getId(), pipeline.getLastJobId(), status, message, Instant.now());
        snapshots.retire(pipeline.getId(), pipeline.getLastJobId());
        releaseTerminalClaim(pipeline.getId(), pipeline.getLastJobId());
        return runtimeStateSupport.copyWithRunStatus(pipeline, status, message);
    }

    private void releaseTerminalClaim(Long pipelineId, String jobId) {
        if (claimService == null || !hasText(jobId)) {
            return;
        }
        PipelineRunClaim claim = claimService.find(pipelineId)
                .filter(candidate -> candidate.isActive() && Objects.equals(jobId, candidate.getJobId()))
                .orElse(null);
        if (claim == null) {
            return;
        }
        snapshots.assertClaimOwner(claim);
        try {
            claimService.releaseAfterTerminal(claim, "FLINK_JOB_TERMINAL");
        } catch (PipelineRunClaimService.ClaimConflictException ignored) {
            // A concurrent terminal reconciliation already fenced this claim.
        }
    }

    private Pipeline getStored(Long id) {
        return repository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException(messages.get("pipeline.error.notFound")));
    }

    private String buildDefinitionUrl(Long id, String reference) {
        String baseUrl = runtimeProperties.serviceBaseUrl();
        String normalizedBaseUrl = baseUrl.endsWith("/")
                ? baseUrl.substring(0, baseUrl.length() - 1)
                : baseUrl;
        return normalizedBaseUrl + "/api/pipelines/" + id + "/definition?deploymentId=" + reference;
    }

    private SubmitFlinkJobRequest buildSubmitRequest(
            Long id,
            RunPipelineRequest request,
            FlinkRuntimeTarget runtimeTarget,
            String jobId,
            String deploymentNamespace,
            String reference) {
        return new SubmitFlinkJobRequest(
                runtimeTarget.getJobManagerUrl(),
                buildDefinitionUrl(id, reference),
                resolveTestMode(request),
                resolveParallelism(request),
                jobId,
                deploymentNamespace);
    }

    private boolean resolveTestMode(RunPipelineRequest request) {
        return request != null && request.testMode() != null
                ? request.testMode()
                : runtimeProperties.testMode();
    }

    private int resolveParallelism(RunPipelineRequest request) {
        return request != null && request.parallelism() != null
                ? request.parallelism()
                : runtimeProperties.parallelism();
    }

    private PipelinePreviewExecutionResult toPreviewExecutionResult(
            com.streamcraft.service.pipeline.client.PreviewFlinkJobResponse response) {
        return new PipelinePreviewExecutionResult(response.outputs().stream()
                .map(output -> new PipelinePreviewExecutionResult.Output(output.nodeId(), output.records()))
                .toList());
    }

    private boolean hasText(String value) {
        return value != null && !value.isBlank();
    }
}

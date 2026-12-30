package com.streamcraft.service.automation;

import com.streamcraft.service.config.PipelineDeploymentProperties;
import com.streamcraft.service.pipeline.client.FlinkMetricsClient;
import com.streamcraft.service.pipeline.model.Pipeline;
import com.streamcraft.service.pipeline.persistence.PipelineRepository;
import com.streamcraft.service.pipeline.service.PipelineDefinitionNormalizer;
import com.streamcraft.service.pipeline.service.PipelineDefinitionService;
import com.streamcraft.service.pipeline.service.PipelineExecutionSnapshots;
import com.streamcraft.service.pipeline.service.PipelineRevisionService;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import com.streamcraft.service.runtime.service.FlinkRuntimeTargetService;
import com.streamcraft.shared.flink.FlinkEndpoint;
import java.time.Duration;
import java.util.UUID;
import org.springframework.stereotype.Service;

@Service
class ReleasePlans {
    private static final long LIFETIME_MS = Duration.ofMinutes(5).toMillis();
    private final PipelineRepository pipelines;
    private final PipelineDefinitionService definitions;
    private final PipelineDefinitionNormalizer normalizer;
    private final PipelineExecutionSnapshots snapshots;
    private final PipelineRevisionService revisions;
    private final FlinkRuntimeTargetService targets;
    private final FlinkMetricsClient metrics;
    private final PipelineDeploymentProperties deployment;
    private final DeploymentCoordinator coordinator;
    private final ReleaseReviews reviews;

    ReleasePlans(PipelineRepository pipelines, PipelineDefinitionService definitions, PipelineDefinitionNormalizer normalizer,
                 PipelineExecutionSnapshots snapshots, PipelineRevisionService revisions, FlinkRuntimeTargetService targets,
                 FlinkMetricsClient metrics, PipelineDeploymentProperties deployment, DeploymentCoordinator coordinator,
                 ReleaseReviews reviews) {
        this.pipelines = pipelines;
        this.definitions = definitions;
        this.normalizer = normalizer;
        this.snapshots = snapshots;
        this.revisions = revisions;
        this.targets = targets;
        this.metrics = metrics;
        this.deployment = deployment;
        this.coordinator = coordinator;
        this.reviews = reviews;
    }

    ReleasePlan prepare(String owner, Long id, long base, int parallelism) {
        String last = coordinator.latestId(id);
        Pipeline pipeline = pipelines.findById(id).orElseThrow(() -> new Rejected(404, "NOT_FOUND"));
        if (pipeline.getEditRevision() != base) throw new Rejected(409, "CONFLICT");
        FlinkRuntimeTarget target = targets.findTarget().orElseThrow(() -> new Rejected(422, "NEEDS_INPUT"));
        String fingerprint = PipelineExecutionSnapshots.targetFingerprint(target);
        String prior = priorState(pipeline, target);
        Long old = snapshots.acceptedRevisionFor(pipeline);
        String previous = old == null ? null : revisions.read(id, old);
        String namespace;
        ReleasePlan.Review review;
        try {
            namespace = definitions.validateForRun(pipeline.getDefinitionJson()) ? deployment.requiredNamespace() : null;
            var endpoint = FlinkEndpoint.parse(target.getJobManagerUrl());
            String label = endpoint.getScheme() + "://" + endpoint.getRawAuthority() + " · " + fingerprint.substring(0, 12);
            review = reviews.describe(label, normalizer.normalizeTree(pipeline.getDefinitionJson()), old,
                    previous == null ? null : normalizer.normalizeTree(previous));
        } catch (IllegalArgumentException | IllegalStateException invalid) {
            throw new Rejected(422, "NEEDS_INPUT");
        }
        if (pipelines.findEditRevision(id).orElse(-1L) != base) throw new Rejected(409, "CONFLICT");
        return new ReleasePlan(UUID.randomUUID().toString(), UUID.randomUUID().toString(), owner, id, base,
                fingerprint, pipeline.getLastJobId(), prior, last, parallelism, namespace,
                System.currentTimeMillis() + LIFETIME_MS, review);
    }

    private String priorState(Pipeline pipeline, FlinkRuntimeTarget target) {
        // Before acknowledgement the stored job may still be the previous, terminal execution.
        try {
            snapshots.assertNoPendingDeployment(pipeline.getId());
        } catch (IllegalArgumentException pending) {
            throw new Rejected(409, "JOB_UNCONFIRMED");
        }
        if (pipeline.getLastJobId() == null && pipeline.getLastRunStatus() == null && pipeline.getLastSubmittedAt() == null) {
            if (snapshots.requiresDeploymentId(pipeline.getId())) throw new Rejected(409, "JOB_UNCONFIRMED");
            return "NONE";
        }
        if (!snapshots.hasJobBinding(pipeline) || !snapshots.targetMatches(pipeline, target)) {
            throw new Rejected(409, "JOB_UNCONFIRMED");
        }
        var job = metrics.observeJob(target, pipeline.getLastJobId());
        if (job == null || !"OK".equals(job.reason())) throw new Rejected(409, "JOB_UNCONFIRMED");
        if (!PipelineExecutionSnapshots.terminal(job)) throw new Rejected(409, "JOB_ACTIVE");
        return job.rawState();
    }

    static class Rejected extends RuntimeException {
        final int status;
        final String code;

        Rejected(int status, String code) {
            this.status = status;
            this.code = code;
        }
    }
}

package com.streamcraft.service.automation;

import com.streamcraft.service.automation.DeploymentLedger.Attempt;
import com.streamcraft.service.automation.DeploymentLedger.Phase;
import com.streamcraft.service.config.PipelineDeploymentProperties;
import com.streamcraft.service.pipeline.client.FlinkMetricsClient;
import com.streamcraft.service.pipeline.model.Pipeline;
import com.streamcraft.service.pipeline.model.PipelineRunClaim;
import com.streamcraft.service.pipeline.persistence.PipelineRepository;
import com.streamcraft.service.pipeline.service.PipelineDefinitionService;
import com.streamcraft.service.pipeline.service.PipelineExecutionSnapshots;
import com.streamcraft.service.pipeline.service.PipelineRevisionService;
import com.streamcraft.service.pipeline.service.PipelineRunClaimService;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import com.streamcraft.service.runtime.service.FlinkRuntimeTargetService;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

@Service
public class DeploymentCoordinator {
    private final DeploymentLedger ledger;
    private final ReleaseAccess access;
    private final PipelineRepository pipelines;
    private final PipelineRevisionService revisions;
    private final PipelineExecutionSnapshots snapshots;
    private final PipelineRunClaimService claims;
    private final FlinkRuntimeTargetService targets;
    private final FlinkMetricsClient metrics;
    private final TransactionTemplate transactions;
    private final PipelineDefinitionService definitions;
    private final PipelineDeploymentProperties properties;

    DeploymentCoordinator(DeploymentLedger ledger, ReleaseAccess access, PipelineRepository pipelines,
                          PipelineRevisionService revisions, PipelineExecutionSnapshots snapshots,
                          PipelineRunClaimService claims, FlinkRuntimeTargetService targets, FlinkMetricsClient metrics,
                          TransactionTemplate transactions, PipelineDefinitionService definitions,
                          PipelineDeploymentProperties properties) {
        this.ledger = ledger;
        this.access = access;
        this.pipelines = pipelines;
        this.revisions = revisions;
        this.snapshots = snapshots;
        this.claims = claims;
        this.targets = targets;
        this.metrics = metrics;
        this.transactions = transactions;
        this.definitions = definitions;
        this.properties = properties;
    }

    public String latestId(Long pipelineId) {
        return ledger.latestId(pipelineId);
    }

    public Optional<Deployment> replay(String owner, String planId, String revision, String key) {
        return ledger.byKey(owner, key).map(row -> {
            ReleasePlan plan = row.plan();
            if (!owner.equals(plan.owner()) || !planId.equals(plan.planId()) || !revision.equals(plan.planRevision())) {
                throw new IllegalArgumentException();
            }
            return ledger.view(row);
        });
    }

    public Optional<Deployment> find(String owner, String id) {
        return ledger.find(owner, id).map(ledger::view);
    }

    public List<Deployment> history(String owner, Long pipelineId) {
        return ledger.history(owner, pipelineId);
    }

    public Deployment recheck(String owner, String id) {
        if (!access.allowed(owner)) throw new SecurityException();
        Attempt row = ledger.find(owner, id).orElseThrow(IllegalArgumentException::new);
        if (row.phase() != Phase.NEEDS_REVIEW) throw new IllegalArgumentException();
        transactions.executeWithoutResult(status -> {
            if (!ledger.move(row, Phase.RECONCILING, "PENDING", "UNKNOWN", 0, System.currentTimeMillis())) {
                throw new IllegalArgumentException();
            }
        });
        return find(owner, id).orElseThrow();
    }

    public Deployment confirm(ReleasePlan plan, String key) {
        if (!access.allowed(plan.owner())) throw new SecurityException();
        var existing = replay(plan.owner(), plan.planId(), plan.planRevision(), key);
        if (existing.isPresent()) return existing.get();
        try {
            authorize(plan);
            Pipeline pipeline = pipelines.findById(plan.pipelineId()).orElseThrow(IllegalArgumentException::new);
            if (pipeline.getEditRevision() != plan.baseRevision()
                    || !Objects.equals(plan.priorJobId(), pipeline.getLastJobId())) throw new IllegalArgumentException();
            String namespace = definitions.validateForRun(pipeline.getDefinitionJson()) ? properties.requiredNamespace() : null;
            if (!Objects.equals(plan.namespace(), namespace)) throw new IllegalArgumentException();
            FlinkRuntimeTarget target = targets.requireTarget();
            checkPrior(plan, pipeline, target);
            return transactions.execute(status -> accept(plan, key, pipeline, target));
        } catch (RuntimeException conflict) {
            // A concurrent winner may have advanced lastJobId or occupied the key during the remote probe.
            var winner = replay(plan.owner(), plan.planId(), plan.planRevision(), key);
            if (winner.isPresent()) return winner.get();
            if (conflict instanceof DataIntegrityViolationException || conflict instanceof PipelineRunClaimService.ClaimConflictException) {
                throw new IllegalArgumentException();
            }
            throw conflict;
        }
    }

    private Deployment accept(ReleasePlan plan, String key, Pipeline pipeline, FlinkRuntimeTarget target) {
        // Start with the same write as manual run and deletion, including on single-connection SQLite.
        revisions.pin(pipeline);
        if (!Objects.equals(plan.lastDeploymentId(), ledger.latestId(plan.pipelineId()))) throw new IllegalArgumentException();
        authorize(plan);
        String token = UUID.randomUUID().toString();
        String job = UUID.randomUUID().toString().replace("-", "");
        String id = snapshots.reserveManaged(pipeline, job, target);
        claims.find(plan.pipelineId()).filter(PipelineRunClaim::isActive).ifPresent(claim -> {
            if (!claim.getJobId().equals(plan.priorJobId())) throw new IllegalArgumentException();
            snapshots.assertClaimOwner(claim);
            claims.releaseAfterTerminal(claim, "FLINK_JOB_TERMINAL");
        });
        if (plan.namespace() != null) claims.claim(plan.pipelineId(), job, token);
        ledger.insert(plan, key, id, token);
        return find(plan.owner(), id).orElseThrow();
    }

    void authorize(ReleasePlan plan) {
        if (!access.enabled() || !access.allowed(plan.owner())) throw new SecurityException();
        if (plan.expiresAt() <= System.currentTimeMillis()) throw new IllegalArgumentException();
    }

    void checkPrior(ReleasePlan plan, Pipeline pipeline, FlinkRuntimeTarget target) {
        if (!plan.targetFingerprint().equals(PipelineExecutionSnapshots.targetFingerprint(target))
                || !Objects.equals(plan.priorJobId(), pipeline.getLastJobId())) throw new IllegalArgumentException();
        if (plan.priorJobId() == null) {
            if (!"NONE".equals(plan.priorState()) || pipeline.getLastSubmittedAt() != null
                    || pipeline.getLastRunStatus() != null) throw new IllegalArgumentException();
            return;
        }
        if (!snapshots.hasJobBinding(pipeline) || !snapshots.targetMatches(pipeline, target)) throw new IllegalArgumentException();
        var observation = metrics.observeJob(target, plan.priorJobId());
        if (!PipelineExecutionSnapshots.terminal(observation) || !observation.rawState().equals(plan.priorState())) {
            throw new IllegalArgumentException();
        }
    }
}

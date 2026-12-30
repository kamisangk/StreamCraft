package com.streamcraft.service.automation;

import com.streamcraft.service.automation.DeploymentLedger.Attempt;
import com.streamcraft.service.automation.DeploymentLedger.Phase;
import com.streamcraft.service.flink.client.FlinkSavepointClient;
import com.streamcraft.service.pipeline.client.FlinkMetricsClient;
import com.streamcraft.service.pipeline.client.FlinkMetricsClient.JobObservation;
import com.streamcraft.service.pipeline.client.SubmitFlinkJobResponse;
import com.streamcraft.service.pipeline.model.PipelineRunClaim;
import com.streamcraft.service.pipeline.model.PipelineRunClaimStatus;
import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import com.streamcraft.service.pipeline.persistence.PipelineRepository;
import com.streamcraft.service.pipeline.service.PipelineExecutionService;
import com.streamcraft.service.pipeline.service.PipelineExecutionSnapshots;
import com.streamcraft.service.pipeline.service.PipelineRunClaimService;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import com.streamcraft.service.runtime.service.FlinkRuntimeTargetService;
import jakarta.annotation.PreDestroy;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/** Single-instance worker. Only committed SUBMITTING and RESTORING transitions grant one call to Core. */
@Component
class DeploymentWorker {
    private static final Logger LOG = LoggerFactory.getLogger(DeploymentWorker.class);
    private static final int POLL_LIMIT = 12;
    private final long startedAt = System.currentTimeMillis();
    private final DeploymentLedger ledger;
    private final DeploymentCoordinator coordinator;
    private final PipelineRepository pipelines;
    private final PipelineExecutionService execution;
    private final PipelineExecutionSnapshots snapshots;
    private final PipelineRunClaimService claims;
    private final FlinkRuntimeTargetService targets;
    private final FlinkMetricsClient metrics;
    private final TransactionTemplate transactions;
    private final ReplacementPolicy replacements;
    private final FlinkSavepointClient savepoints;
    private final AtomicBoolean busy = new AtomicBoolean();
    private final ExecutorService worker = Executors.newSingleThreadExecutor();

    DeploymentWorker(DeploymentLedger ledger, DeploymentCoordinator coordinator, PipelineRepository pipelines,
                     PipelineExecutionService execution, PipelineExecutionSnapshots snapshots, PipelineRunClaimService claims,
                     FlinkRuntimeTargetService targets, FlinkMetricsClient metrics, TransactionTemplate transactions,
                     ReplacementPolicy replacements, FlinkSavepointClient savepoints) {
        this.replacements = replacements;
        this.savepoints = savepoints;
        this.ledger = ledger;
        this.coordinator = coordinator;
        this.pipelines = pipelines;
        this.execution = execution;
        this.snapshots = snapshots;
        this.claims = claims;
        this.targets = targets;
        this.metrics = metrics;
        this.transactions = transactions;
    }

    @Scheduled(fixedDelay = 1000)
    public void tick() {
        if (!busy.compareAndSet(false, true)) return;
        worker.execute(() -> {
            try {
                for (Attempt row : ledger.due()) {
                    if (worker.isShutdown()) return;
                    try {
                        process(row);
                    } catch (RuntimeException ignored) {
                        LOG.warn("Deployment {} could not commit a transition", row.id());
                    }
                }
            } catch (RuntimeException ignored) {
                LOG.warn("Deployment ledger unavailable");
            } finally {
                busy.set(false);
            }
        });
    }

    @PreDestroy
    void shutdown() {
        worker.shutdownNow();
    }

    void process(Attempt row) {
        try {
            switch (row.phase()) {
                case PREFLIGHT -> submit(row);
                case STOPPING, SAVEPOINT_PENDING -> poll(row);
                case VERIFY_OLD_TERMINAL -> verifyOld(row);
                case SUBMITTING, RESTORING -> uncertain(row, "INTERRUPTED");
                case VERIFYING, RECONCILING -> observe(row);
                default -> { }
            }
        } catch (ClaimLost lost) {
            // Roll back the attempted transition first. Never mutate a successor's claim or send another job.
            Attempt current = lost.attempt;
            transactions.executeWithoutResult(status -> {
                if (current.phase() == Phase.PREFLIGHT) {
                    if (ledger.move(current, Phase.FAILED, "PREFLIGHT_FAILED", "UNKNOWN", 0, null)) {
                        snapshots.retire(current.plan().pipelineId(), current.jobId());
                    }
                } else {
                    ledger.move(current, Phase.NEEDS_REVIEW, "UNCONFIRMED", "UNKNOWN", current.polls(), null);
                }
            });
        }
    }

    private void submit(Attempt row) {
        if (row.issuedAt() < startedAt) {
            reject(row, "INTERRUPTED");
            return;
        }
        var plan = row.plan();
        FlinkRuntimeTarget target;
        try {
            coordinator.authorize(plan);
            target = targets.requireTarget();
            if (!matches(plan, target)) {
                reject(row, "TARGET_CHANGED");
                return;
            }
            replacements.requireAvailable(plan.transition());
            if (row.savepoint() != null) replacements.requireReadable(plan.transition(), row.savepoint());
            coordinator.checkPrior(plan, pipelines.findById(plan.pipelineId()).orElseThrow(), target);
            snapshots.resolve(plan.pipelineId(), row.id());
            coordinator.authorize(plan);
        } catch (SecurityException revoked) {
            reject(row, "ACCESS_REVOKED");
            return;
        } catch (RuntimeException rejected) {
            reject(row, "PREFLIGHT_FAILED");
            return;
        }
        if (plan.stopsJob()) {
            Attempt stopping = advance(row, Phase.STOPPING, "RUNNING");
            if (stopping == null) return;
            try {
                savepoints.stop(target, plan.priorJobId(), plan.transition().directory(), row.triggerId());
            } catch (FlinkSavepointClient.Refused refusal) {
                // Only an explicit refusal AND the original writer still running can return its fence.
                if ("RUNNING".equals(oldState(stopping, target))) reject(stopping, "SAVEPOINT_FAILED");
                else pending(stopping, Phase.SAVEPOINT_PENDING, "SAVEPOINT_FAILED", "UNKNOWN");
                return;
            } catch (RuntimeException unknown) {
                // The preallocated trigger is the only safe way to resolve a lost response.
                pending(stopping, Phase.SAVEPOINT_PENDING, "UNCONFIRMED", "UNKNOWN");
                return;
            }
            advance(stopping, Phase.SAVEPOINT_PENDING, "RUNNING");
        } else {
            send(row, target);
        }
    }

    private Attempt advance(Attempt row, Phase next, String state) {
        return transactions.execute(status -> {
            if (!ledger.move(row, next, next.name(), state, 0, System.currentTimeMillis(),
                    row.savepoint(), row.plan().stopsJob() ? state : row.oldState())) return null;
            ownedClaim(row);
            return ledger.find(row.plan().owner(), row.id()).orElseThrow();
        });
    }

    private void poll(Attempt row) {
        var plan = row.plan();
        FlinkSavepointClient.Result result;
        FlinkRuntimeTarget target = targets.findTarget().orElse(null);
        if (!matches(plan, target)) {
            pending(row, Phase.SAVEPOINT_PENDING, "TARGET_CHANGED", "UNKNOWN");
            return;
        }
        try {
            result = savepoints.poll(target, plan.priorJobId(), row.triggerId());
        } catch (RuntimeException unavailable) {
            pending(row, Phase.SAVEPOINT_PENDING, "UNAVAILABLE", "UNKNOWN");
            return;
        }
        if ("FAILED".equals(result.status())) {
            String state = oldState(row, target);
            if ("RUNNING".equals(state)) reject(row, "SAVEPOINT_FAILED");
            else pending(row, Phase.SAVEPOINT_PENDING, "SAVEPOINT_FAILED", state);
            return;
        }
        if (!"COMPLETED".equals(result.status()) || !replacements.validLocation(plan.transition(), result.location())) {
            pending(row, Phase.SAVEPOINT_PENDING, "SAVEPOINT_PENDING", "UNKNOWN");
            return;
        }
        transactions.executeWithoutResult(status -> ledger.move(row, Phase.VERIFY_OLD_TERMINAL,
                "VERIFY_OLD_TERMINAL", "UNKNOWN", 0, System.currentTimeMillis(), result.location(), "UNKNOWN"));
    }

    private String oldState(Attempt row, FlinkRuntimeTarget target) {
        try {
            JobObservation observation = metrics.observeJob(target, row.plan().priorJobId());
            if (observation != null && "OK".equals(observation.reason())) return observation.rawState();
        } catch (RuntimeException ignored) {
            // A lost observation never authorizes another writer.
        }
        return "UNKNOWN";
    }

    private void verifyOld(Attempt row) {
        var plan = row.plan();
        FlinkRuntimeTarget target = targets.findTarget().orElse(null);
        if (!matches(plan, target)) {
            pending(row, Phase.VERIFY_OLD_TERMINAL, "TARGET_CHANGED", "UNKNOWN");
            return;
        }
        String state = oldState(row, target);
        if (!"FINISHED".equals(state)) {
            pending(row, Phase.VERIFY_OLD_TERMINAL, "VERIFY_OLD_TERMINAL", state);
            return;
        }
        try {
            replacements.requireReadable(plan.transition(), row.savepoint());
        } catch (RuntimeException unavailable) {
            pending(row, Phase.VERIFY_OLD_TERMINAL, "STORAGE_UNAVAILABLE", state);
            return;
        }
        if (ledger.exhausted(row.id())) {
            recovery(row, "VERIFY_OLD_TERMINAL", state);
            return;
        }
        try {
            replacements.requireAvailable(plan.transition());
            snapshots.resolve(plan.pipelineId(), row.id());
            coordinator.authorize(plan);
        } catch (SecurityException revoked) {
            recovery(row, "ACCESS_REVOKED", state);
            return;
        } catch (RuntimeException refused) {
            recovery(row, "PREFLIGHT_FAILED", state);
            return;
        }
        send(row, target);
    }

    private void recovery(Attempt row, String reason, String state) {
        transactions.executeWithoutResult(status -> ledger.move(row, Phase.RECOVERY_REQUIRED, reason, state,
                0, null, row.savepoint(), state));
    }

    private void send(Attempt row, FlinkRuntimeTarget target) {
        var plan = row.plan();
        Attempt submitting = advance(row, row.savepoint() == null ? Phase.SUBMITTING : Phase.RESTORING,
                plan.stopsJob() ? "FINISHED" : "UNKNOWN");
        if (submitting == null) return;
        SubmitFlinkJobResponse result;
        try {
            result = execution.submitManaged(plan.pipelineId(), row.id(), row.jobId(), plan.parallelism(), plan.namespace(),
                    target, plan.transition().identity(), row.savepoint());
        } catch (RuntimeException noReply) {
            // No exception text or process output can prove that Flink did not accept the job.
            uncertain(submitting, "UNCONFIRMED");
            return;
        }
        if (result == null || !row.jobId().equalsIgnoreCase(result.jobId())) {
            uncertain(submitting, "JOB_ID_MISMATCH");
            return;
        }
        transactions.executeWithoutResult(status -> {
            if (ledger.move(submitting, Phase.VERIFYING, "ACKNOWLEDGED", "UNKNOWN", 0, System.currentTimeMillis())) {
                publish(submitting, null);
            }
        });
    }

    private void reject(Attempt row, String reason) {
        if (row.savepoint() != null) {
            recovery(row, reason, row.oldState());
            return;
        }
        transactions.executeWithoutResult(status -> {
            String state = "SAVEPOINT_FAILED".equals(reason) ? "RUNNING" : "UNKNOWN";
            if (!ledger.move(row, Phase.FAILED, reason, state, 0, null, null,
                    row.plan().stopsJob() ? state : row.oldState())) return;
            var claim = ownedClaim(row);
            if (claim != null) claims.releaseAfterSubmitFailure(claim, reason);
            if (row.plan().stopsJob()) {
                snapshots.restoreFence(row.plan().pipelineId(), row.jobId(), row.plan().priorJobId());
            } else {
                snapshots.retire(row.plan().pipelineId(), row.jobId());
            }
        });
    }

    private void uncertain(Attempt row, String reason) {
        transactions.executeWithoutResult(status -> {
            if (!ledger.move(row, Phase.RECONCILING, reason, "UNKNOWN", 0, System.currentTimeMillis())) return;
            var claim = ownedClaim(row);
            if (claim != null) claims.recordUncertainSubmission(claim, reason);
        });
    }

    private void observe(Attempt row) {
        JobObservation job;
        try {
            FlinkRuntimeTarget target = targets.findTarget().orElse(null);
            if (!matches(row.plan(), target)) {
                pending(row, Phase.RECONCILING, "TARGET_CHANGED", "UNKNOWN");
                return;
            }
            job = metrics.observeJob(target, row.jobId());
            if (row.savepoint() != null && job != null && "OK".equals(job.reason()) && "RUNNING".equals(job.rawState())
                    && !savepoints.restored(target, row.jobId(), row.savepoint())) {
                pending(row, Phase.RECONCILING, "RESTORE_UNVERIFIED", "RUNNING");
                return;
            }
        } catch (RuntimeException unavailable) {
            job = null;
        }
        if (job == null || !"OK".equals(job.reason())) {
            pending(row, Phase.RECONCILING, job == null ? "UNAVAILABLE" : job.reason(), "UNKNOWN");
            return;
        }
        boolean running = "RUNNING".equals(job.rawState());
        if (!running && !PipelineExecutionSnapshots.terminal(job)) {
            pending(row, Phase.VERIFYING, "OBSERVED", job.rawState());
            return;
        }
        String state = job.rawState();
        transactions.executeWithoutResult(status -> {
            Phase failure = row.savepoint() == null ? Phase.FAILED : Phase.RECOVERY_REQUIRED;
            String success = row.savepoint() == null ? "OBSERVED" : "RESTORED";
            if (!ledger.move(row, running ? Phase.RUNNING : failure, running ? success : "STARTUP_FAILED",
                    state, row.polls() + 1, null)) return;
            if (!matches(row.plan(), targets.findTarget().orElse(null))) throw new IllegalArgumentException();
            PipelineRunStatus result = running ? PipelineRunStatus.RUNNING
                    : "FAILED".equals(state) ? PipelineRunStatus.FAILED : PipelineRunStatus.STOPPED;
            var claim = publish(row, result);
            if (!running && row.savepoint() == null) {
                if (claim != null) claims.releaseAfterTerminal(claim, "FLINK_JOB_TERMINAL");
                snapshots.retire(row.plan().pipelineId(), row.jobId());
            }
        });
    }

    private PipelineRunClaim publish(Attempt row, PipelineRunStatus result) {
        var claim = ownedClaim(row);
        if (row.submitted()) {
            snapshots.observed(row.plan().pipelineId(), row.jobId(), result);
        } else {
            snapshots.publish(row.plan().pipelineId(), row.plan().priorJobId(), row.jobId(), result, null);
            if (claim != null) claims.markSubmitted(claim);
        }
        return claim;
    }

    private void pending(Attempt row, Phase phase, String reason, String state) {
        int polls = row.polls() + 1;
        boolean exhausted = polls >= POLL_LIMIT;
        Long next = exhausted ? null : System.currentTimeMillis() + (1000L << Math.min(3, polls - 1));
        transactions.executeWithoutResult(status -> ledger.move(row, exhausted ? Phase.NEEDS_REVIEW : phase,
                reason, state, polls, next, row.savepoint(), phase == Phase.VERIFY_OLD_TERMINAL
                        || phase == Phase.SAVEPOINT_PENDING ? state : row.oldState()));
    }

    private PipelineRunClaim ownedClaim(Attempt row) {
        if (row.plan().namespace() == null) return null;
        PipelineRunClaimStatus expected = row.submitted() ? PipelineRunClaimStatus.RUNNING : PipelineRunClaimStatus.SUBMITTING;
        return claims.find(row.plan().pipelineId()).filter(claim -> claim.getStatus() == expected)
                .filter(claim -> row.token().equals(claim.getOwnerToken()) && row.jobId().equals(claim.getJobId()))
                .orElseThrow(() -> new ClaimLost(row));
    }

    private static class ClaimLost extends RuntimeException {
        final Attempt attempt;

        ClaimLost(Attempt attempt) {
            this.attempt = attempt;
        }
    }

    private boolean matches(ReleasePlan plan, FlinkRuntimeTarget target) {
        return target != null && plan.targetFingerprint().equals(PipelineExecutionSnapshots.targetFingerprint(target));
    }
}

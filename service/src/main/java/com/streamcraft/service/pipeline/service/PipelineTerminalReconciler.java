package com.streamcraft.service.pipeline.service;

import com.streamcraft.service.pipeline.client.FlinkMetricsClient;
import com.streamcraft.service.pipeline.model.PipelineRunClaim;
import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import com.streamcraft.service.pipeline.persistence.PipelineRepository;
import com.streamcraft.service.runtime.service.FlinkRuntimeTargetService;
import jakarta.annotation.PreDestroy;
import java.time.Instant;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/** Reconcile accepted jobs outside the read paths. Never submits, cancels or retries a deployment. */
@Component
@ConditionalOnProperty(name = "streamcraft.pipeline.reconciliation.enabled", matchIfMissing = true)
class PipelineTerminalReconciler {
    private static final org.slf4j.Logger LOG = LoggerFactory.getLogger(PipelineTerminalReconciler.class);
    private static final String CANDIDATES = """
            select e.pipeline_id, e.job_id, e.revision, e.deployment_id
            from pipeline_executions e join pipelines p on e.active_pipeline_id = p.id and e.job_id = p.last_job_id
            left join deployments d on e.deployment_id = d.deployment_id
            where p.last_run_status = 'RUNNING' and e.submitted_at_ms is not null and e.target_fingerprint = ?
              and (d.deployment_id is null or d.phase = 'RUNNING')
            """;
    private record Execution(long id, String job, long revision, String deployment) {}

    private final JdbcTemplate jdbc;
    private final PipelineRepository pipelines;
    private final PipelineExecutionSnapshots snapshots;
    private final PipelineRunClaimService claims;
    private final FlinkRuntimeTargetService targets;
    private final FlinkMetricsClient metrics;
    private final TransactionTemplate transactions;
    private final AtomicBoolean busy = new AtomicBoolean();
    private final java.util.concurrent.ExecutorService worker = Executors.newSingleThreadExecutor();
    private long cursor;

    PipelineTerminalReconciler(JdbcTemplate jdbc, PipelineRepository pipelines, PipelineExecutionSnapshots snapshots,
            PipelineRunClaimService claims, FlinkRuntimeTargetService targets, FlinkMetricsClient metrics,
            TransactionTemplate transactions) {
        this.jdbc = jdbc;
        this.pipelines = pipelines;
        this.snapshots = snapshots;
        this.claims = claims;
        this.targets = targets;
        this.metrics = metrics;
        this.transactions = transactions;
    }

    @Scheduled(initialDelayString = "${streamcraft.pipeline.reconciliation.interval:10000}",
            fixedDelayString = "${streamcraft.pipeline.reconciliation.interval:10000}")
    void schedule() {
        if (worker.isShutdown() || !busy.compareAndSet(false, true)) return;
        worker.execute(() -> {
            try {
                scan();
            } catch (RuntimeException unavailable) {
                LOG.warn("Pipeline terminal reconciliation unavailable");
            } finally {
                busy.set(false);
            }
        });
    }

    @PreDestroy
    void close() {
        worker.shutdownNow();
    }

    void scan() {
        var target = targets.findTarget().orElse(null);
        if (target == null) return;
        String fingerprint = PipelineExecutionSnapshots.targetFingerprint(target);
        var batch = jdbc.query(CANDIDATES + " and e.pipeline_id > ? order by e.pipeline_id limit 8",
                (rs, i) -> new Execution(rs.getLong(1), rs.getString(2), rs.getLong(3), rs.getString(4)),
                fingerprint, cursor);
        for (var row : batch) {
            if (worker.isShutdown()) return;
            cursor = row.id();
            try {
                var claim = claims.find(row.id()).filter(PipelineRunClaim::isActive);
                if (claim.isPresent() && !row.job().equals(claim.get().getJobId())) continue;
                var observed = metrics.observeJob(target, row.job());
                if (!PipelineExecutionSnapshots.terminal(observed)) continue;
                var terminal = "FAILED".equals(observed.rawState()) ? PipelineRunStatus.FAILED : PipelineRunStatus.STOPPED;
                transactions.executeWithoutResult(tx -> {
                    // First statement is a conditional write, including on SQLite. Recheck the execution
                    // under the pipeline lock. A stale response must roll back the whole transition.
                    if (pipelines.updateRunStatus(row.id(), row.job(), terminal, observed.rawState(), Instant.now()) != 1) return;
                    if (!fingerprint.equals(PipelineExecutionSnapshots.targetFingerprint(targets.requireTarget()))
                            || jdbc.update("""
                            update pipeline_executions set active_pipeline_id = null
                            where active_pipeline_id = ? and job_id = ? and revision = ? and deployment_id = ?
                            and target_fingerprint = ? and submitted_at_ms is not null
                            and not exists (select 1 from deployments where deployment_id = ? and phase <> 'RUNNING')
                            """, row.id(), row.job(), row.revision(), row.deployment(), fingerprint, row.deployment()) != 1) {
                        tx.setRollbackOnly();
                        return;
                    }
                    if (claim.isEmpty() && claims.find(row.id()).filter(PipelineRunClaim::isActive).isPresent()) {
                        tx.setRollbackOnly();
                        return;
                    }
                    claim.ifPresent(owner -> {
                        snapshots.assertClaimOwner(owner);
                        claims.releaseAfterTerminal(owner, "FLINK_JOB_TERMINAL");
                    });
                });
            } catch (RuntimeException conflict) {
                LOG.warn("Terminal reconciliation deferred for pipeline {}", row.id());
            }
        }
        if (batch.size() < 8) cursor = 0;
    }
}

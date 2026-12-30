package com.streamcraft.service.pipeline.service;

import com.streamcraft.service.config.UiMessageService;
import com.streamcraft.service.pipeline.client.FlinkMetricsClient;
import com.streamcraft.service.pipeline.model.Pipeline;
import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import com.streamcraft.service.runtime.service.FlinkRuntimeTargetService;
import jakarta.persistence.EntityManager;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** The Core read window is short. The job fence and the provenance of metrics outlive it. */
@Service
public class PipelineExecutionSnapshots {
    private static final Pattern REFERENCE = Pattern.compile("[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}");
    private static final Duration READ_WINDOW = Duration.ofMinutes(5);
    private final PipelineRevisionService revisions;
    private final JdbcTemplate jdbc;
    private final EntityManager entities;
    private final FlinkRuntimeTargetService targets;
    private final FlinkMetricsClient metrics;
    private final UiMessageService messages;
    private final PipelineRunClaimService claims;
    private final boolean enabled;

    public PipelineExecutionSnapshots(PipelineRevisionService revisions, JdbcTemplate jdbc, EntityManager entities,
            FlinkRuntimeTargetService targets, FlinkMetricsClient metrics, UiMessageService messages,
            PipelineRunClaimService claims, @Value("${streamcraft.pipeline.snapshots.enabled:true}") boolean enabled) {
        this.revisions = revisions;
        this.jdbc = jdbc;
        this.entities = entities;
        this.targets = targets;
        this.metrics = metrics;
        this.messages = messages;
        this.claims = claims;
        this.enabled = enabled;
    }

    private record Execution(Long pipelineId, String jobId, long revision, String fingerprint, boolean submitted) {
        boolean matches(FlinkRuntimeTarget target) {
            return target != null && fingerprint.equals(targetFingerprint(target));
        }
    }

    private static final RowMapper<Execution> EXECUTION = (row, index) -> new Execution(
            row.getLong("pipeline_id"), row.getString("job_id"),
            row.getLong("revision"), row.getString("target_fingerprint"), row.getObject("submitted_at_ms") != null);

    @Transactional
    public String prepare(Pipeline pipeline, String jobId, FlinkRuntimeTarget target) {
        if (!enabled) throw unavailable();
        Long id = pipeline.getId();
        // pin takes the same short write lock as edits and deletion. No external calls in this transaction.
        long revision = revisions.pin(pipeline);
        if (requiresDeploymentId(id)) throw new IllegalArgumentException(messages.get("pipeline.error.executionActive"));
        String fingerprint = targetFingerprint(target);
        if (!fingerprint.equals(targetFingerprint(targets.requireTarget()))) throw targetChanged();
        String reference = UUID.randomUUID().toString();
        Instant issued = Instant.now();
        jdbc.update("""
                insert into pipeline_executions (deployment_id, pipeline_id, revision, job_id, target_fingerprint,
                    issued_at_ms, expires_at_ms, active_pipeline_id) values (?, ?, ?, ?, ?, ?, ?, ?)
                """, reference, id, revision, jobId, fingerprint, issued.toEpochMilli(),
                issued.plus(READ_WINDOW).toEpochMilli(), id);
        return reference;
    }

    @Transactional
    public Pipeline submitted(Pipeline previous, String jobId, String message) {
        Long id = previous.getId();
        Instant now = Instant.now();
        int changed = jdbc.update("""
                update pipeline_executions set submitted_at_ms = ?
                where active_pipeline_id = ? and job_id = ? and submitted_at_ms is null
                """, now.toEpochMilli(), id, jobId);
        if (changed != 1) throw unavailable();
        // An edit can commit while Core starts. Never merge the entity read before submission.
        int updated = entities.createQuery("""
                update Pipeline p set p.lastJobId = :job, p.lastRunStatus = :status, p.lastRunMessage = :message,
                    p.lastSubmittedAt = :now, p.updatedAt = :now
                where p.id = :id and (p.lastJobId = :previous or (p.lastJobId is null and :previous is null))
                """).setParameter("job", jobId).setParameter("status", PipelineRunStatus.RUNNING)
                .setParameter("message", message).setParameter("now", now).setParameter("id", id)
                .setParameter("previous", previous.getLastJobId()).executeUpdate();
        if (updated != 1) throw unavailable();
        return entities.find(Pipeline.class, id);
    }

    @Transactional(readOnly = true)
    public String resolve(Long pipelineId, String deploymentId) {
        if (deploymentId == null || !REFERENCE.matcher(deploymentId).matches()) throw unavailable();
        Execution execution = jdbc.query("""
                select * from pipeline_executions where deployment_id = ? and active_pipeline_id = ?
                    and pipeline_id = ? and expires_at_ms > ?
                """, EXECUTION, deploymentId, pipelineId, pipelineId, System.currentTimeMillis())
                .stream().findFirst().orElseThrow(this::unavailable);
        if (!execution.matches(targets.findTarget().orElse(null))) throw unavailable();
        try {
            return revisions.read(pipelineId, execution.revision());
        } catch (IllegalStateException | IllegalArgumentException ex) {
            throw unavailable();
        }
    }

    public boolean requiresDeploymentId(Long pipelineId) {
        return active(pipelineId).isPresent();
    }

    public void assertDeletable(Long pipelineId) {
        if (requiresDeploymentId(pipelineId)) {
            throw new IllegalArgumentException(messages.get("pipeline.error.stopBeforeDeletion"));
        }
    }

    public void retire(Long pipelineId, String jobId) {
        jdbc.update("update pipeline_executions set active_pipeline_id = null where active_pipeline_id = ? and job_id = ?",
                pipelineId, jobId);
    }

    /** For async cancellation or natural completion. A missing job is not evidence of termination. */
    public void reconcileTerminal(Long pipelineId) {
        Execution current = active(pipelineId).orElse(null);
        if (current == null) return;
        FlinkRuntimeTarget target = targets.requireTarget();
        if (!current.matches(target)) throw targetChanged();
        var observation = metrics.observeJob(target, current.jobId());
        if (!terminal(observation)) return;
        claims.find(pipelineId).filter(claim -> claim.isActive() && current.jobId().equals(claim.getJobId()))
                .ifPresent(claim -> claims.releaseAfterTerminal(claim, "FLINK_JOB_TERMINAL"));
        retire(pipelineId, current.jobId());
    }

    static boolean terminal(FlinkMetricsClient.JobObservation observation) {
        return observation != null && "OK".equals(observation.reason()) && switch (observation.rawState()) {
            case "CANCELED", "FINISHED", "FAILED" -> true;
            default -> false;
        };
    }

    boolean hasJobBinding(Pipeline pipeline) {
        return forJob(pipeline.getId(), pipeline.getLastJobId()).isPresent();
    }

    public Long acceptedRevisionFor(Pipeline pipeline) {
        return forJob(pipeline.getId(), pipeline.getLastJobId()).filter(Execution::submitted)
                .map(Execution::revision).orElse(null);
    }

    public Long revisionFor(Pipeline pipeline, FlinkRuntimeTarget target) {
        return forJob(pipeline.getId(), pipeline.getLastJobId()).filter(Execution::submitted)
                .filter(execution -> execution.matches(target)).map(Execution::revision).orElse(null);
    }

    public String definitionFor(Pipeline pipeline, FlinkRuntimeTarget target) {
        Long revision = revisionFor(pipeline, target);
        return revision == null ? null : revisions.read(pipeline.getId(), revision);
    }

    public boolean targetMatches(Pipeline pipeline, FlinkRuntimeTarget target) {
        return targetMatches(pipeline.getId(), pipeline.getLastJobId(), target);
    }

    public boolean targetMatches(Long pipelineId, String jobId, FlinkRuntimeTarget target) {
        return byJobId(jobId).map(execution -> execution.pipelineId().equals(pipelineId)
                && execution.matches(target)).orElse(true);
    }

    private Optional<Execution> forJob(Long pipelineId, String jobId) {
        return byJobId(jobId).filter(execution -> execution.pipelineId().equals(pipelineId));
    }

    private Optional<Execution> byJobId(String jobId) {
        if (jobId == null || jobId.isBlank()) return Optional.empty();
        return jdbc.query("select * from pipeline_executions where job_id = ?", EXECUTION, jobId)
                .stream().findFirst();
    }

    private Optional<Execution> active(Long pipelineId) {
        return jdbc.query("select * from pipeline_executions where active_pipeline_id = ?", EXECUTION, pipelineId)
                .stream().findFirst();
    }

    private IllegalArgumentException unavailable() {
        return new IllegalArgumentException(messages.get("pipeline.error.snapshotUnavailable"));
    }

    private IllegalArgumentException targetChanged() {
        return new IllegalArgumentException(messages.get("pipeline.error.targetChanged"));
    }

    // Connection identity includes ciphertext rotation even for old targets with no connectionRevision.
    // Length prefixes distinguish null and empty fields. Health checks only change excluded observations.
    static String targetFingerprint(FlinkRuntimeTarget target) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            Object[] fields = {target.getId(), target.getType(), target.getJobManagerUrl(), target.getConnectionRevision(),
                    target.getAuthType(), target.getAuthUsername(), target.getHeaderNames(), target.getEncryptedHeaders(),
                    target.getTokenUrl(), target.getClientId(), target.getOauthScope(), target.isCustomCa(),
                    target.isMtls(), target.getEncryptedTls()};
            for (Object field : fields) {
                byte[] bytes = field == null ? null : field.toString().getBytes(StandardCharsets.UTF_8);
                digest.update(ByteBuffer.allocate(4).putInt(bytes == null ? -1 : bytes.length).array());
                if (bytes != null) digest.update(bytes);
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException(ex);
        }
    }
}

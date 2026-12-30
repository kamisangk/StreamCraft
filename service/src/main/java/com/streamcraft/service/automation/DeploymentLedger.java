package com.streamcraft.service.automation;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.Optional;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/** A single writer compares the attempt, owner and phase before appending its event in the same transaction. */
@Repository
class DeploymentLedger {
    enum Phase { PREFLIGHT, SUBMITTING, VERIFYING, RECONCILING, RUNNING, FAILED, NEEDS_REVIEW,
        STOPPING, SAVEPOINT_PENDING, VERIFY_OLD_TERMINAL, RESTORING, RECOVERY_REQUIRED }

    record Attempt(String id, String jobId, String token, ReleasePlan plan, Phase phase, long version,
                   int polls, boolean submitted, long issuedAt, String triggerId, String savepoint,
                   String oldState, String resumePhase) {}

    private static final String SELECT = """
            select d.*, e.job_id, e.submitted_at_ms, e.issued_at_ms
            from deployments d join pipeline_executions e on d.deployment_id = e.deployment_id
            """;
    private final JdbcTemplate jdbc;
    private final ObjectMapper mapper;
    private final RowMapper<Attempt> attempt = (row, index) -> new Attempt(row.getString("deployment_id"),
            row.getString("job_id"), row.getString("owner_token"), decode(row.getString("plan_json")),
            Phase.valueOf(row.getString("phase")), row.getLong("version"), row.getInt("polls"),
            row.getObject("submitted_at_ms") != null, row.getLong("issued_at_ms"), row.getString("trigger_id"),
            row.getString("savepoint_uri"), row.getString("old_state"), row.getString("resume_phase"));

    DeploymentLedger(JdbcTemplate jdbc, ObjectMapper mapper) {
        this.jdbc = jdbc;
        this.mapper = mapper;
    }

    String latestId(Long pipelineId) {
        return jdbc.queryForList("""
                select deployment_id from deployments where pipeline_id = ? order by attempt_no desc limit 1
                """, String.class, pipelineId).stream().findFirst().orElse(null);
    }

    Optional<Attempt> byKey(String owner, String key) {
        return jdbc.query(SELECT + "where d.username = ? and d.request_key = ?", attempt, owner, key)
                .stream().findFirst();
    }

    Optional<Attempt> find(String owner, String id) {
        return jdbc.query(SELECT + "where d.username = ? and d.deployment_id = ?", attempt, owner, id)
                .stream().filter(row -> row.plan().owner().equals(owner)).findFirst();
    }

    Optional<Attempt> verified(String owner, Long pipelineId, String jobId) {
        return jdbc.query(SELECT + "where d.pipeline_id = ? and e.job_id = ? and d.phase = 'RUNNING'",
                attempt, pipelineId, jobId).stream().filter(row -> owner.equals(row.plan().owner())).findFirst();
    }

    List<Deployment> history(String owner, Long pipelineId) {
        return jdbc.query(SELECT + "where d.username = ? and d.pipeline_id = ? order by d.attempt_no desc limit 20",
                attempt, owner, pipelineId).stream().filter(row -> row.plan().owner().equals(owner))
                .map(this::view).toList();
    }

    Deployment view(Attempt row) {
        var events = jdbc.query("""
                select recorded_at_ms, phase, reason, raw_state from deployment_events
                where deployment_id = ? and version <= ? order by version
                """, (rs, index) -> new Deployment.Event(rs.getLong(1), rs.getString(2), rs.getString(3), rs.getString(4)),
                row.id(), row.version());
        Deployment.Event last = events.get(events.size() - 1);
        ReleasePlan plan = row.plan();
        return new Deployment(row.id(), plan.pipelineId(), plan.revision(), row.jobId(), last.phase(), last.reason(),
                last.rawState(), last.at(), plan.review(), List.copyOf(events), plan.planId(), plan.parallelism(),
                plan.priorState(), plan.priorJobId(), plan.transition().mode(), plan.transition().recoveryRevision(),
                plan.transition().fromThreshold(), plan.transition().toThreshold(), row.savepoint(), row.triggerId(), row.oldState());
    }

    // A manual recheck may resolve evidence but must never revive authority to submit.
    boolean exhausted(String id) {
        return !jdbc.queryForList("""
                select version from deployment_events where deployment_id = ? and phase = 'NEEDS_REVIEW' limit 1
                """, Long.class, id).isEmpty();
    }

    List<Attempt> due() {
        return jdbc.query(SELECT + "where d.next_check_ms <= ? order by d.next_check_ms limit 4", attempt,
                System.currentTimeMillis());
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void insert(ReleasePlan plan, String key, String id, String token) {
        Long attemptNo = jdbc.queryForObject("select coalesce(max(attempt_no), 0) + 1 from deployments where pipeline_id = ?",
                Long.class, plan.pipelineId());
        jdbc.update("""
                insert into deployments (deployment_id, pipeline_id, attempt_no, plan_id, plan_json, username,
                    request_key, owner_token, phase, version, polls, next_check_ms, trigger_id, savepoint_uri, old_state)
                values (?, ?, ?, ?, ?, ?, ?, ?, 'PREFLIGHT', 0, 0, ?, ?, ?, ?)
                """, id, plan.pipelineId(), attemptNo, plan.planId(), encode(plan), plan.owner(), key, token,
                System.currentTimeMillis(), plan.stopsJob() ? java.util.UUID.randomUUID().toString().replace("-", "") : null,
                plan.transition().position(), plan.transition().identity() == null ? null : plan.priorState());
        event(id, 0, Phase.PREFLIGHT, "PENDING", "UNKNOWN");
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public boolean move(Attempt row, Phase phase, String reason, String state, int polls, Long nextCheck) {
        return move(row, phase, reason, state, polls, nextCheck, row.savepoint(), row.oldState());
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public boolean move(Attempt row, Phase phase, String reason, String state, int polls, Long nextCheck,
                        String location, String oldState) {
        int updated = jdbc.update("""
                update deployments set phase = ?, version = version + 1, polls = ?, next_check_ms = ?,
                    savepoint_uri = ?, old_state = ?, resume_phase = ?
                where deployment_id = ? and owner_token = ? and phase = ? and version = ?
                    and exists (select 1 from pipeline_executions e where e.deployment_id = ?
                        and e.active_pipeline_id = ? and e.job_id = ? and e.revision = ? and e.target_fingerprint = ?)
                """, phase.name(), polls, nextCheck, location, oldState, row.phase().name(),
                row.id(), row.token(), row.phase().name(), row.version(),
                row.id(), row.plan().pipelineId(), row.jobId(), row.plan().revision(), row.plan().targetFingerprint());
        if (updated != 1) return false;
        event(row.id(), row.version() + 1, phase, reason, state);
        return true;
    }

    private void event(String id, long version, Phase phase, String reason, String state) {
        jdbc.update("""
                insert into deployment_events (deployment_id, version, recorded_at_ms, phase, reason, raw_state)
                values (?, ?, ?, ?, ?, ?)
                """, id, version, System.currentTimeMillis(), phase.name(), reason, state);
    }

    private String encode(ReleasePlan plan) {
        try {
            return mapper.writeValueAsString(plan);
        } catch (JsonProcessingException invalid) {
            throw new IllegalStateException("Invalid release plan");
        }
    }

    private ReleasePlan decode(String json) {
        try {
            return mapper.readValue(json, ReleasePlan.class);
        } catch (JsonProcessingException invalid) {
            throw new IllegalStateException("Invalid release plan");
        }
    }
}

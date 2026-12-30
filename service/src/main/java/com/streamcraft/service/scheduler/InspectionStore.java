package com.streamcraft.service.scheduler;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.UUID;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
class InspectionStore {
    record Owned(String owner, InspectionSchedule schedule) {}

    private final JdbcTemplate jdbc;
    private final ObjectMapper mapper;
    private final RowMapper<Owned> schedules = (row, index) -> new Owned(row.getString("username"),
            new InspectionSchedule(row.getString("schedule_id"), decode(row.getString("plan_json"), InspectionPlan.class),
                    row.getLong("revision"), row.getBoolean("enabled"), row.getObject("next_due_ms") == null
                    ? null : Instant.ofEpochMilli(row.getLong("next_due_ms"))));
    private final RowMapper<InspectionRun> runs = (row, index) -> new InspectionRun(row.getString("run_id"),
            row.getString("schedule_id"), row.getLong("revision"), Instant.ofEpochMilli(row.getLong("due_ms")),
            row.getString("request_id") != null, row.getString("status"),
            decode(row.getString("report_json"), InspectionReport.class));

    InspectionStore(JdbcTemplate jdbc, ObjectMapper mapper) {
        this.jdbc = jdbc;
        this.mapper = mapper;
    }

    InspectionSchedule create(String owner, String id, InspectionPlan plan, Instant first) {
        try {
            jdbc.update("""
                    insert into inspection_schedules (schedule_id, username, plan_json, revision, enabled, next_due_ms)
                    values (?, ?, ?, 1, true, ?)
                    """, id, owner, encode(plan), first.toEpochMilli());
            return new InspectionSchedule(id, plan, 1, true, first);
        } catch (DataAccessException replay) {
            // SQLite maps a duplicate key to UncategorizedSQLException. Verify the winner on every dialect.
            InspectionSchedule previous = find(owner, id).orElseThrow(() -> replay);
            if (!previous.plan().equals(plan)) throw new IllegalStateException("Preview already used");
            return previous;
        }
    }

    InspectionSchedule owned(String owner, String id) {
        return find(owner, id).orElseThrow();
    }

    private Optional<InspectionSchedule> find(String owner, String id) {
        return jdbc.query("select * from inspection_schedules where username = ? and schedule_id = ?", schedules, owner, id)
                .stream().filter(row -> row.owner().equals(owner)).map(Owned::schedule).findFirst();
    }

    List<InspectionSchedule> list(String owner) {
        return jdbc.query("select * from inspection_schedules where username = ? order by schedule_id", schedules, owner)
                .stream().filter(row -> row.owner().equals(owner)).map(Owned::schedule).toList();
    }

    InspectionSchedule change(String owner, InspectionSchedule schedule, long revision, Instant next) {
        boolean enabled = next != null;
        int count = jdbc.update("""
                update inspection_schedules set enabled = ?, revision = revision + 1, next_due_ms = ?
                where schedule_id = ? and username = ? and revision = ? and enabled = ?
                """, enabled, enabled ? next.toEpochMilli() : null, schedule.id(), owner, revision, !enabled);
        if (count != 1) throw new IllegalStateException("Inspection changed");
        return new InspectionSchedule(schedule.id(), schedule.plan(), revision + 1, enabled, next);
    }

    List<Owned> due(Instant now) {
        return jdbc.query("""
                select * from inspection_schedules where next_due_ms <= ? and enabled = true and active_run_id is null
                order by next_due_ms limit 8
                """, schedules, now.toEpochMilli());
    }

    // Advance and claim in one transaction. Bound the write lock even after a long outage.
    @Transactional
    public Optional<InspectionRun> claimDue(Owned row, Instant now) {
        InspectionSchedule schedule = row.schedule();
        Instant due = schedule.nextDue();
        if (due == null || due.isAfter(now)) return Optional.empty();
        String token = UUID.randomUUID().toString();
        if (jdbc.update("""
                update inspection_schedules set active_run_id = ? where schedule_id = ? and username = ?
                    and revision = ? and enabled = true and active_run_id is null and next_due_ms = ?
                """, token, schedule.id(), row.owner(), schedule.revision(), due.toEpochMilli()) == 0) {
            return Optional.empty();
        }
        for (int i = 0; i < 128; i++) {
            Instant next = schedule.plan().next(due);
            if (next.isAfter(now)) {
                jdbc.update("update inspection_schedules set next_due_ms = ? where schedule_id = ?",
                        next.toEpochMilli(), schedule.id());
                return Optional.of(insert(schedule, token, due, null, "RUNNING"));
            }
            insert(schedule, UUID.randomUUID().toString(), due, null, "SKIPPED");
            due = next;
        }
        jdbc.update("update inspection_schedules set next_due_ms = ?, active_run_id = null where schedule_id = ?",
                due.toEpochMilli(), schedule.id());
        return Optional.empty();
    }

    @Transactional
    public Optional<InspectionRun> claimManual(String owner, InspectionSchedule schedule, String request, Instant now) {
        String token = UUID.randomUUID().toString();
        if (jdbc.update("""
                update inspection_schedules set active_run_id = ? where schedule_id = ? and username = ?
                    and revision = ? and enabled = true and active_run_id is null
                """, token, schedule.id(), owner, schedule.revision()) == 0) return Optional.empty();
        return Optional.of(insert(schedule, token, now, request, "RUNNING"));
    }

    private InspectionRun insert(InspectionSchedule schedule, String id, Instant due, String request, String status) {
        long millis = due.toEpochMilli();
        jdbc.update("""
                insert into inspection_runs (run_id, schedule_id, revision, due_ms, scheduled_ms, request_id, status)
                values (?, ?, ?, ?, ?, ?, ?)
                """, id, schedule.id(), schedule.revision(), millis, request == null ? millis : null, request, status);
        return new InspectionRun(id, schedule.id(), schedule.revision(), Instant.ofEpochMilli(millis), request != null,
                status, null);
    }

    boolean active(InspectionRun run) {
        return !jdbc.queryForList("""
                select 1 from inspection_schedules where schedule_id = ? and revision = ? and enabled = true
                    and active_run_id = ?
                """, Integer.class, run.scheduleId(), run.revision(), run.id()).isEmpty();
    }

    @Transactional
    public void finish(InspectionRun run, String status, InspectionReport report) {
        // Keep the slot locked until publication. A pause invalidates even a run that was resumed in the interim.
        if (jdbc.update("""
                update inspection_schedules set active_run_id = null where schedule_id = ? and active_run_id = ?
                    and revision = ? and enabled = true
                """, run.scheduleId(), run.id(), run.revision()) != 1) {
            if (jdbc.update("""
                    update inspection_schedules set active_run_id = null where schedule_id = ? and active_run_id = ?
                    """, run.scheduleId(), run.id()) == 0) return;
            status = "CANCELLED";
            report = null;
        }
        jdbc.update("""
                update inspection_runs set status = ?, report_json = ? where run_id = ? and status = 'RUNNING'
                """, status, report == null ? null : encode(report), run.id());
    }

    @Transactional
    public void recover() {
        jdbc.update("update inspection_runs set status = 'INTERRUPTED' where status = 'RUNNING'");
        jdbc.update("update inspection_schedules set active_run_id = null where active_run_id is not null");
    }

    Optional<InspectionRun> manual(String id, String request) {
        return jdbc.query("select * from inspection_runs where schedule_id = ? and request_id = ?", runs, id, request)
                .stream().findFirst();
    }

    List<InspectionRun> history(String id) {
        return jdbc.query("select * from inspection_runs where schedule_id = ? order by due_ms desc, run_id limit 100",
                runs, id);
    }

    InspectionRun detail(String id, String runId) {
        return jdbc.query("select * from inspection_runs where schedule_id = ? and run_id = ?", runs, id, runId)
                .stream().findFirst().orElseThrow(NoSuchElementException::new);
    }

    private String encode(Object value) {
        try {
            return mapper.writeValueAsString(value);
        } catch (JsonProcessingException invalid) {
            throw new IllegalStateException("Invalid inspection data");
        }
    }

    private <T> T decode(String json, Class<T> type) {
        try {
            return json == null ? null : mapper.readValue(json, type);
        } catch (JsonProcessingException invalid) {
            throw new IllegalStateException("Invalid inspection data");
        }
    }
}

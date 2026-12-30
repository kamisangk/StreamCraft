package com.streamcraft.service.scheduler;

import com.streamcraft.service.ai.service.AssistantAccess;
import com.streamcraft.service.pipeline.persistence.PipelineRepository;
import java.time.Instant;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.TransactionException;

@Service
public class InspectionService {
    private static final Logger LOG = LoggerFactory.getLogger(InspectionService.class);
    private final InspectionStore store;
    private final AssistantAccess access;
    private final PipelineRepository pipelines;
    private final InspectionEvidence evidence;
    private final boolean assistantEnabled;
    private final boolean inspectionsEnabled;

    InspectionService(InspectionStore store, AssistantAccess access, PipelineRepository pipelines,
                      InspectionEvidence evidence, @Value("${streamcraft.ai.enabled:false}") boolean assistantEnabled,
                      @Value("${streamcraft.ai.inspections.enabled:false}") boolean inspectionsEnabled) {
        this.store = store;
        this.access = access;
        this.pipelines = pipelines;
        this.evidence = evidence;
        this.assistantEnabled = assistantEnabled;
        this.inspectionsEnabled = inspectionsEnabled;
    }

    public List<Instant> preview(String owner, InspectionPlan plan) {
        verify(owner, true);
        requireScope(plan);
        return plan.nextThree(Instant.now());
    }

    public InspectionSchedule create(String owner, String previewId, InspectionPlan plan) {
        verify(owner, true);
        requireId(previewId);
        requireScope(plan);
        var schedule = store.create(owner, previewId, plan, plan.next(Instant.now()));
        if (!schedule.plan().equals(plan)) throw new IllegalStateException("Preview already used");
        return schedule;
    }

    public List<InspectionSchedule> list(String owner) {
        verify(owner, false);
        return store.list(owner);
    }

    public InspectionSchedule pause(String owner, String id, long revision) {
        verify(owner, true);
        return change(owner, store.owned(owner, id), revision, null);
    }

    public InspectionSchedule resume(String owner, String id, long revision) {
        verify(owner, true);
        var schedule = store.owned(owner, id);
        requireScope(schedule.plan());
        return change(owner, schedule, revision, schedule.plan().next(Instant.now()));
    }

    private InspectionSchedule change(String owner, InspectionSchedule schedule, long revision, Instant next) {
        if (!store.change(owner, schedule.id(), revision, next)) throw new IllegalStateException("Inspection changed");
        return new InspectionSchedule(schedule.id(), schedule.plan(), revision + 1, next != null, next);
    }

    public List<InspectionRun> history(String owner, String id) {
        verify(owner, false);
        store.owned(owner, id);
        return store.history(id);
    }

    public InspectionRun detail(String owner, String id, String runId) {
        verify(owner, false);
        store.owned(owner, id);
        return store.detail(id, runId);
    }

    public InspectionRun runNow(String owner, String id, long revision, String requestId) {
        verify(owner, true);
        requireId(requestId);
        var schedule = store.owned(owner, id);
        var replay = store.manual(id, requestId);
        if (replay.isPresent()) return matching(replay.get(), revision);
        if (schedule.revision() != revision || !schedule.enabled()) throw new IllegalStateException("Inspection changed");
        requireScope(schedule.plan());
        Optional<InspectionRun> claim;
        try {
            claim = store.claimManual(owner, schedule, requestId, Instant.now());
        } catch (DataAccessException concurrentReplay) {
            return matching(store.manual(id, requestId).orElseThrow(() -> concurrentReplay), revision);
        }
        if (claim.isEmpty()) {
            return matching(store.manual(id, requestId).orElseThrow(() -> new IllegalStateException("Inspection busy")),
                    revision);
        }
        InspectionRun run = claim.get();
        collect(owner, schedule.plan(), run);
        return detail(owner, id, run.id());
    }

    private InspectionRun matching(InspectionRun run, long revision) {
        if (run.revision() != revision) throw new IllegalStateException("Request already used");
        return run;
    }

    void dispatch(Instant now) {
        if (!assistantEnabled || !inspectionsEnabled) return;
        for (var row : store.due(now)) {
            try {
                store.claimDue(row, now).ifPresent(run -> collect(row.owner(), row.schedule().plan(), run));
            } catch (RuntimeException unavailable) {
                LOG.warn("Inspection dispatch failed for schedule {}", row.schedule().id());
            }
        }
    }

    private void collect(String owner, InspectionPlan plan, InspectionRun run) {
        InspectionReport report = null;
        String status = "REVOKED";
        try {
            if (eligible(owner, plan) && store.active(run)) {
                InspectionReport result = evidence.collect(plan);
                if (eligible(owner, plan)) {
                    report = result;
                    status = "COMPLETED";
                }
            }
        } catch (RuntimeException unavailable) {
            LOG.warn("Evidence unavailable for inspection run {}", run.id());
            status = "FAILED";
        }
        try {
            store.finish(run, status, report);
        } catch (DataAccessException | TransactionException failure) {
            // Retry only publication in a fresh transaction. The run token also fences an uncertain commit.
            LOG.warn("Retrying publication of inspection run {}", run.id());
            if (report != null && !eligible(owner, plan)) {
                store.finish(run, "REVOKED", null);
            } else {
                store.finish(run, status, report);
            }
        }
    }

    private boolean eligible(String owner, InspectionPlan plan) {
        return access.currentAdmin(owner) && exists(plan);
    }

    private void verify(String owner, boolean write) {
        if (!assistantEnabled || (write && !inspectionsEnabled) || !access.currentAdmin(owner)) {
            throw new AccessDeniedException("Inspection access denied");
        }
    }

    private void requireScope(InspectionPlan plan) {
        if (plan == null) throw new IllegalArgumentException("Inspection plan required");
        if (!exists(plan)) throw new NoSuchElementException();
    }

    private boolean exists(InspectionPlan plan) {
        return plan.pipelineId() == null || pipelines.existsById(plan.pipelineId());
    }

    private void requireId(String id) {
        if (id == null || !UUID.fromString(id).toString().equals(id)) {
            throw new IllegalArgumentException("Invalid inspection key");
        }
    }
}

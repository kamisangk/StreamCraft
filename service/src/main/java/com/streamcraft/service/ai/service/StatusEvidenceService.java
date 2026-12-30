package com.streamcraft.service.ai.service;

import com.streamcraft.service.ai.service.StatusEvidence.Metric;
import com.streamcraft.service.pipeline.client.FlinkMetricsClient.JobObservation;
import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import com.streamcraft.service.pipeline.persistence.PipelineRepository.StoredJob;
import com.streamcraft.service.pipeline.service.PipelineRuntimeQueryService;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.springframework.stereotype.Service;

/** Caller verifies administrator access to the single platform before selection or counting. */
@Service
public class StatusEvidenceService {
    private final PipelineRuntimeQueryService queries;

    public StatusEvidenceService(PipelineRuntimeQueryService queries) {
        this.queries = queries;
    }

    public StatusEvidence query(Long pipelineId, String pipelineName) {
        if (pipelineId == null && pipelineName == null) return platform();
        if (pipelineId != null && pipelineName != null) return needsInput("AMBIGUOUS");
        if (pipelineName != null && (pipelineName.isBlank() || pipelineName.length() > 255)) {
            return needsInput("PIPELINE_NOT_FOUND");
        }
        List<StoredJob> matches = queries.findStoredJobs(pipelineId, pipelineName);
        if (matches.isEmpty()) return needsInput("PIPELINE_NOT_FOUND");
        if (matches.size() != 1) return needsInput("AMBIGUOUS");
        StoredJob stored = matches.get(0);
        JobObservation job = queries.observeJob(stored);
        Map<String, Metric> metrics = Map.of("durationMs", Metric.of(job.durationMs()),
                "runningTasks", Metric.of(job.runningTasks()), "totalTasks", Metric.of(job.totalTasks()));
        boolean complete = metrics.values().stream().allMatch(Metric::available);
        String source = switch (job.reason()) {
            case "OK" -> "FLINK";
            case "JOB_NOT_FOUND" -> "FLINK_NOT_FOUND";
            default -> "STORED";
        };
        String coverage = job.status() == null ? "UNAVAILABLE" : complete ? "COMPLETE" : "PARTIAL";
        return new StatusEvidence(Instant.now(), source, coverage,
                coverage.equals("PARTIAL") ? "MISSING_METRICS" : job.reason(), stored.getId(),
                status(stored.getLastRunStatus()), job.rawState(), status(job.status()), metrics, Map.of(),
                List.of("NO_TARGET", "TARGET_CHANGED", "MISSING_JOB_ID", "INVALID_JOB_ID").contains(job.reason()) ? "UNKNOWN" : "STANDALONE");
    }

    public record StoredJobs(Instant observedAt, long total, long observed, long failures) {}

    /** A saved pipeline can have a display status without ever receiving a JobID. */
    public StoredJobs storedJobs() {
        long total = 0;
        long observed = 0;
        long failures = 0;
        for (var group : queries.countStoredStatuses()) {
            total += group.getTotal();
            if (group.getRunStatus() == null) continue;
            observed += group.getWithJobId();
            if (group.getRunStatus() == PipelineRunStatus.FAILED) failures += group.getWithJobId();
        }
        return new StoredJobs(Instant.now(), total, observed, failures);
    }

    private StatusEvidence platform() {
        Map<String, Long> counts = new HashMap<>(Map.of("TOTAL", 0L, "RUNNING", 0L,
                "FAILED", 0L, "STOPPED", 0L, "UNKNOWN", 0L));
        for (var group : queries.countStoredStatuses()) {
            counts.put(status(group.getRunStatus()), group.getTotal());
            counts.merge("TOTAL", group.getTotal(), Long::sum);
        }
        return new StatusEvidence(Instant.now(), "STORED", "COMPLETE", "OK", null, "UNKNOWN", "UNKNOWN",
                "UNKNOWN", Map.of(), Map.copyOf(counts), "PLATFORM");
    }

    private static StatusEvidence needsInput(String reason) {
        return new StatusEvidence(Instant.now(), "STORED", "NEEDS_INPUT", reason, null, "UNKNOWN", "UNKNOWN",
                "UNKNOWN", Map.of(), Map.of(), "UNKNOWN");
    }

    private static String status(PipelineRunStatus status) {
        return status == null ? "UNKNOWN" : status.name();
    }
}

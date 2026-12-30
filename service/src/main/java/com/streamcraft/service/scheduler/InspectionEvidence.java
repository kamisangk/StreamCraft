package com.streamcraft.service.scheduler;

import com.streamcraft.service.ai.model.ModelGateway;
import com.streamcraft.service.ai.service.StatusEvidence;
import com.streamcraft.service.ai.service.StatusEvidenceService;
import java.util.Locale;
import org.springframework.stereotype.Component;

/** The scheduler authorizes the owner before collecting these read-only projections. */
@Component
public class InspectionEvidence {
    private final StatusEvidenceService evidence;
    private final ModelGateway model;

    public InspectionEvidence(StatusEvidenceService evidence, ModelGateway model) {
        this.evidence = evidence;
        this.model = model;
    }

    public InspectionReport collect(InspectionPlan plan) {
        if (plan.scope() == InspectionPlan.Scope.PLATFORM) {
            var counts = evidence.storedJobs();
            String coverage = counts.observed() == 0 ? "UNAVAILABLE"
                    : counts.observed() == counts.total() ? "COMPLETE" : "PARTIAL";
            return new InspectionReport(counts.observedAt(), "STORED", coverage, counts.total(), counts.observed(),
                    counts.observed() == 0 ? null : counts.failures(), null);
        }
        StatusEvidence job = evidence.query(plan.pipelineId(), null);
        if (!"FLINK".equals(job.source()) || "UNKNOWN".equals(job.rawState())) {
            return new InspectionReport(job.observedAt(), "UNAVAILABLE", "UNAVAILABLE", 1, 0, null, null);
        }
        return new InspectionReport(job.observedAt(), "FLINK", job.coverage(), 1, 1,
                "FAILED".equals(job.rawState()) ? 1L : 0L, summary(job));
    }

    private String summary(StatusEvidence job) {
        int available = (int) job.metrics().values().stream().filter(StatusEvidence.Metric::available).count();
        var facts = new ModelGateway.Facts(job.rawState(), available, job.metrics().size());
        try {
            var result = model.explain(facts, Locale.ROOT);
            if (!"OK".equals(result.code())) return null;
            if ("SNAPSHOT".equals(result.caveat())) return "SNAPSHOT";
            return "METRIC_GAP".equals(result.caveat()) && available < facts.totalMetrics() ? "METRIC_GAP" : null;
        } catch (RuntimeException unavailable) {
            return null;
        }
    }
}

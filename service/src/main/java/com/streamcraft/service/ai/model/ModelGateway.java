package com.streamcraft.service.ai.model;

import com.streamcraft.service.ai.draft.DraftIntent;
import com.streamcraft.service.ai.draft.PipelinePlan;
import java.util.Locale;

public interface ModelGateway {
    record Facts(String rawState, int availableMetrics, int totalMetrics) {}

    /** Only OK carries an explanation. All other codes leave the original observation unchanged. */
    record Result(String code, String explanation, String caveat) {
        public Result(String code, String explanation) {
            this(code, explanation, null);
        }
    }

    Result explain(Facts facts, Locale locale);

    record Proposal(String code, PipelinePlan plan) {}

    Proposal plan(DraftIntent intent, Locale locale);

    /** Local configuration or last model outcome. Never probes the endpoint. */
    String health();
}

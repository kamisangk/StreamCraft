package com.streamcraft.service.ai.model;

import java.util.Locale;

public interface ModelGateway {
    record Facts(String rawState, int availableMetrics, int totalMetrics) {}

    /** Only OK carries an explanation. All other codes leave the original observation unchanged. */
    record Result(String code, String explanation) {}

    Result explain(Facts facts, Locale locale);

    /** Local configuration or last model outcome. Never probes the endpoint. */
    String health();
}

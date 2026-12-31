package com.streamcraft.service.pipeline.web;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonUnwrapped;

public record PipelineVersionsResponse(long editableRevision, Long acceptedRevision, Long runningRevision,
        String jobId, @JsonUnwrapped PipelineRuntimeEvidence evidence) {
    @JsonProperty("runningVerified")
    public boolean runningVerified() {
        return runningRevision != null;
    }
}

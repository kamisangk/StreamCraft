package com.streamcraft.service.pipeline.web;

import com.fasterxml.jackson.annotation.JsonProperty;

public record PipelineVersionsResponse(long editableRevision, Long acceptedRevision, Long runningRevision) {
    @JsonProperty("runningVerified")
    public boolean runningVerified() {
        return runningRevision != null;
    }
}

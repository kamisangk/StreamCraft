package com.streamcraft.service.pipeline.web;

public record RunPipelineRequest(
        Integer parallelism,
        Boolean testMode,
        Long baseRevision) {
    public RunPipelineRequest(Integer parallelism, Boolean testMode) {
        this(parallelism, testMode, null);
    }
}

package com.streamcraft.service.pipeline.service;

import com.streamcraft.service.config.UiMessageService;

public class PipelineRevisionConflictException extends RuntimeException {
    public PipelineRevisionConflictException(UiMessageService messages) {
        super(messages.get("pipeline.error.revisionConflict"));
    }
}

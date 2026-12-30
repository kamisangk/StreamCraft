package com.streamcraft.service.pipeline.web;

import com.streamcraft.service.pipeline.service.PipelineRevisionConflictException;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice(assignableTypes = PipelineApiController.class)
public class PipelineRevisionConflictHandler {
    @ExceptionHandler(PipelineRevisionConflictException.class)
    public ResponseEntity<Map<String, String>> conflict(PipelineRevisionConflictException exception) {
        return ResponseEntity.status(HttpStatus.CONFLICT).body(Map.of("message", exception.getMessage()));
    }
}

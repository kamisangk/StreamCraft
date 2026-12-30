package com.streamcraft.service.ai.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.service.ai.draft.DraftCompiler;
import com.streamcraft.service.pipeline.service.PipelineExecutionService;
import com.streamcraft.service.pipeline.web.PipelinePreviewRequest;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Semaphore;
import org.springframework.stereotype.Service;

@Service
public class DraftPreview {
    private static final List<Integer> AMOUNTS = List.of(99, 100, 120, 200, 360);
    private final Semaphore capacity = new Semaphore(1);
    private final DraftCompiler compiler;
    private final PipelineExecutionService execution;
    private final ObjectMapper json;

    public DraftPreview(DraftCompiler compiler, PipelineExecutionService execution, ObjectMapper json) {
        this.compiler = compiler;
        this.execution = execution;
        this.json = json;
    }

    public record Sample(int amount, String before, String after) {}

    public List<Sample> compare(String beforeExpression, String expression) {
        if (!capacity.tryAcquire()) {
            throw new IllegalStateException();
        }
        try {
            Map<Integer, String> before = beforeExpression == null ? Map.of() : routes(beforeExpression);
            Map<Integer, String> after = routes(expression);
            return AMOUNTS.stream().map(amount -> new Sample(amount, before.get(amount), after.get(amount))).toList();
        } finally {
            capacity.release();
        }
    }

    private Map<Integer, String> routes(String expression) {
        // Only canonical synthetic graphs reach Core PREVIEW (mock sources, collecting sinks).
        String graph = compiler.preview(expression).toString();
        var result = execution.preview(new PipelinePreviewRequest("orders", null, graph));
        Map<Integer, String> routes = new HashMap<>();
        for (var output : result.outputs()) {
            String destination = switch (output.nodeId()) {
                case "mysql-1" -> "MYSQL_SINK";
                case "kafka-1" -> "KAFKA_SINK";
                default -> throw new IllegalStateException();
            };
            for (String record : output.records()) {
                int amount = amount(record);
                if (!AMOUNTS.contains(amount) || routes.put(amount, destination) != null) {
                    throw new IllegalStateException();
                }
            }
        }
        if (routes.size() != AMOUNTS.size()) {
            throw new IllegalStateException();
        }
        return routes;
    }

    private int amount(String record) {
        try {
            var amount = json.readTree(record).path("amount");
            if (amount.isIntegralNumber() && amount.canConvertToInt()) {
                return amount.intValue();
            }
        } catch (JsonProcessingException invalid) {
            // Discard parser diagnostics, including the raw record.
        }
        throw new IllegalStateException();
    }
}

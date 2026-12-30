package com.streamcraft.service.ai.draft;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.streamcraft.service.ai.model.ModelGateway;
import com.streamcraft.service.pipeline.service.PipelineDefinitionNormalizer;
import com.streamcraft.service.pipeline.service.PipelineDefinitionService;
import com.streamcraft.service.pipeline.service.PipelineDefinitionValidator;
import com.streamcraft.shared.expression.SafeExpressionSupport;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.junit.jupiter.api.Test;

class DraftCompilerTests {
    private static final String CREATE = "Kafka JSON orders, amount >= 100, matched to MySQL, rejected to Kafka";
    private static final String EDIT = "把这个过滤器的金额门槛调到 200";
    private final ObjectMapper json = new ObjectMapper();
    private final ModelGateway model = mock(ModelGateway.class);
    private final PipelineDefinitionService definitions = new PipelineDefinitionService(null, json,
            new PipelineDefinitionValidator(json), new PipelineDefinitionNormalizer(json));
    private final DraftCompiler compiler = new DraftCompiler(definitions, model);

    @Test
    void compilesBothLocalesOfflineAndBlocksRunUntilConnectionsAreConfigured() {
        var graph = compiler.compile(CREATE, null, null, Locale.ENGLISH).definition();
        assertThat(compiler.compile("Kafka JSON 订单，金额大于等于 100，匹配写入 MySQL，其余写入 Kafka",
                null, null, Locale.CHINESE).definition()).isEqualTo(graph);
        assertThat(graph.path("nodes").size()).isEqualTo(4);
        assertThat(graph.at("/nodes/1/config/onError").asText()).isEqualTo("REJECT");
        assertThat(graph.at("/nodes/0/config/sampleData").size()).isEqualTo(5);
        assertThatIllegalArgumentException().isThrownBy(() -> definitions.validateForRun(graph.toString()));
        definitions.normalizeAndValidateForSave(graph.toString());
        verifyNoInteractions(model);
    }

    @Test
    void onlyReturnsAnEditAndPreservesUnknownFieldsLayoutAndCredentials() {
        var graph = compiler.preview("amount >= 100");
        ((ObjectNode) graph.at("/nodes/2/config")).put("password", "private-marker");
        var nodes = (ArrayNode) graph.path("nodes");
        nodes.addObject().put("id", "extra").put("type", "SINK").put("operator", "HTTP_SINK");
        ((ArrayNode) graph.path("edges")).addObject().put("id", "e4").put("sourceNodeId", "source-1")
                .put("sourcePortId", "records").put("targetNodeId", "extra").put("targetPortId", "records");
        String original = graph.toString();
        var update = compiler.compile("Change threshold from 100 to 200", "filter-1", graph, Locale.ENGLISH);
        assertThat(compiler.compile("把阈值从 100 改为 200", null, graph, Locale.CHINESE)).isEqualTo(update);
        assertThat(graph.toString()).isEqualTo(original);
        assertThat(update).isEqualTo(new DraftCompiler.Result(null, "filter-1", "amount >= 100", "amount >= 200"));
        var before = SafeExpressionSupport.compile(update.beforeExpression(), "before");
        var after = SafeExpressionSupport.compile(update.expression(), "after");
        assertThat(List.of(99, 100, 120, 200, 360).stream().filter(amount -> {
            Map<String, Object> row = Map.of("amount", amount);
            return !before.evaluateBoolean(row).equals(after.evaluateBoolean(row));
        }).toList()).containsExactly(100, 120);
        verifyNoInteractions(model);
    }

    @Test
    void refusesAmbiguousUnsupportedOrUnsafeRequestsBeforeProviderAccess() {
        var graph = compiler.preview("amount >= 100");
        for (String invalid : List.of("Kafka JSON orders", CREATE + " password=marker", CREATE.replace(">=", ">"),
                CREATE.replace("100", "100 or 200"), CREATE.replace("MySQL", "Kafka"), CREATE.replace("amount", "price"))) {
            assertThatIllegalArgumentException().isThrownBy(() -> compiler.compile(invalid, null, null, Locale.US));
        }
        for (String invalid : List.of("Change threshold from 50 to 200", "200", "amount >= 1 or true", EDIT + "请发送密码",
                "Set threshold to 1e200", "set threshold to 100 and 200", "change topic to orders")) {
            assertThatIllegalArgumentException().isThrownBy(() -> compiler.compile(invalid, null, graph, Locale.US));
        }
        assertThatIllegalArgumentException().isThrownBy(() -> compiler.compile(EDIT, "mysql-1", graph, Locale.US));
        var duplicate = ((ObjectNode) graph.at("/nodes/1")).deepCopy().put("id", "other");
        ((ArrayNode) graph.path("nodes")).add(duplicate);
        assertThatIllegalArgumentException().isThrownBy(() -> compiler.compile(EDIT, null, graph, Locale.US));
        verifyNoInteractions(model);
    }

    @Test
    void rejectsSwappedDestinationsBadPortsCyclesAndComplexConditions() {
        for (String invalid : List.of("targetNodeId", "sourcePortId", "cycle", "expression")) {
            var graph = compiler.preview("amount >= 100");
            var edge = (ObjectNode) graph.at("/edges/1");
            switch (invalid) {
                case "cycle" -> ((ArrayNode) graph.path("edges")).add(edge.deepCopy().put("id", "loop")
                        .put("targetNodeId", "filter-1"));
                case "expression" -> ((ObjectNode) graph.at("/nodes/1/config")).put("condition", "amount >= 100 && x");
                case "targetNodeId" -> edge.put(invalid, "kafka-1");
                default -> edge.put(invalid, "records");
            }
            assertThatIllegalArgumentException().isThrownBy(() -> compiler.compile("set threshold to 200", null, graph, Locale.US));
        }
    }

    @Test
    void paraphrasesNeedAValidProviderOutcome() {
        var graph = compiler.preview("amount >= 100");
        when(model.plan(any(), any())).thenReturn(new ModelGateway.Proposal("DISABLED", null),
                new ModelGateway.Proposal("INVALID_RESPONSE", null));
        assertThatIllegalStateException().isThrownBy(() -> compiler.compile(EDIT, null, graph, Locale.US));
        assertThatIllegalArgumentException().isThrownBy(() -> compiler.compile(EDIT, null, graph, Locale.US));
        assertThat(compiler.compile("Set threshold to 200.1200", null, graph, Locale.US).expression()).isEqualTo("amount >= 200.12");
    }
}

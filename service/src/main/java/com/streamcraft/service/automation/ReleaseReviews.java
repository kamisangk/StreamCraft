package com.streamcraft.service.automation;

import com.fasterxml.jackson.databind.JsonNode;
import com.streamcraft.service.ai.draft.PipelinePlan;
import com.streamcraft.service.config.UiMessageService;
import com.streamcraft.shared.http.HttpSinkConfig;
import com.streamcraft.shared.http.HttpSourceConfig;
import com.streamcraft.shared.jdbc.MysqlConnectorConfig;
import com.streamcraft.shared.kafka.KafkaOptions;
import com.streamcraft.shared.transforms.FilterErrorPolicy;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.springframework.stereotype.Component;

/** Projects validated, runnable graphs to a small review. Never copy user-supplied config text. */
@Component
class ReleaseReviews {
    private final UiMessageService messages;

    ReleaseReviews(UiMessageService messages) {
        this.messages = messages;
    }

    ReleasePlan.Review describe(String target, JsonNode graph, Long previousRevision, JsonNode previous) {
        Map<String, JsonNode> nodes = new HashMap<>();
        Map<String, String> operators = new HashMap<>();
        for (JsonNode node : graph.path("nodes")) {
            String operator = node.path("operator").asText();
            if (nodes.put(operator, node.path("config")) != null) throw new IllegalArgumentException();
            operators.put(node.path("id").asText(), operator);
        }
        Set<String> routes = new HashSet<>();
        for (JsonNode edge : graph.path("edges")) {
            String from = operators.get(edge.path("sourceNodeId").asText());
            String to = operators.get(edge.path("targetNodeId").asText());
            if (!routes.add(from + "/" + edge.path("sourcePortId").asText() + "/" + to)) {
                throw new IllegalArgumentException();
            }
        }
        String change = previousRevision == null ? messages.get("release.first")
                : messages.get("release.restart", previousRevision.toString());
        if (previous != null && !connectors(previous).equals(connectors(graph))) {
            change += " " + messages.get("release.connectorsChanged");
        }
        if (nodes.size() == 2 && routes.equals(Set.of("HTTP_SOURCE/records/HTTP_SINK"))) {
            var source = HttpSourceConfig.parse(nodes.get("HTTP_SOURCE"));
            var sink = HttpSinkConfig.parse(nodes.get("HTTP_SINK"));
            if (source.paginationMode() != HttpSourceConfig.PaginationMode.NONE) throw new IllegalArgumentException();
            return new ReleasePlan.Review(target,
                    messages.get("release.httpInput", source.request().method(), String.valueOf(source.maxPolls()),
                            String.valueOf(source.pollIntervalMillis())),
                    messages.get("release.httpOutput", sink.request().method(), String.valueOf(sink.request().maxRetries())),
                    change + " HTTP → HTTP");
        }
        if (nodes.size() != 4 || !routes.equals(Set.of("KAFKA_SOURCE/records/FILTER", "FILTER/matched/MYSQL_SINK",
                "FILTER/rejected/KAFKA_SINK"))) throw new IllegalArgumentException();
        JsonNode source = nodes.get("KAFKA_SOURCE");
        JsonNode filter = nodes.get("FILTER");
        JsonNode mysql = nodes.get("MYSQL_SINK");
        if (!"JSON".equals(source.path("format").asText()) || FilterErrorPolicy.parse(filter) != FilterErrorPolicy.REJECT
                || mysql.path("writeMode").asText("").isBlank()) throw new IllegalArgumentException();
        String position = source.path("consumeMode").asText();
        if (!Set.of("earliest", "latest", "committed", "timestamp").contains(position)) throw new IllegalArgumentException();
        if ("timestamp".equals(position)) position += " " + KafkaOptions.parseSource(source).startupTimestampMillis() + " ms";
        var write = MysqlConnectorConfig.parseSink(mysql, IllegalArgumentException::new).writeMode();
        String delivery = nodes.get("KAFKA_SINK").path("deliveryGuarantee").asText().toUpperCase(Locale.ROOT);
        if (!Set.of("NONE", "AT_LEAST_ONCE", "EXACTLY_ONCE").contains(delivery)) throw new IllegalArgumentException();
        String threshold = PipelinePlan.condition(filter.path("condition").textValue()).toPlainString();
        String old = previousThreshold(previous);
        if (old != null && !old.equals(threshold)) threshold = old + " → " + threshold;
        return new ReleasePlan.Review(target, messages.get("release.kafkaInput", position),
                messages.get("release.kafkaOutput", write, delivery), change + " Kafka JSON → amount >= " + threshold);
    }

    ReleasePlan.Review restore(ReleasePlan.Review review, ReleasePlan.Transition transition) {
        return new ReleasePlan.Review(review.target(), messages.get("release.restorePosition"), review.outputPolicy(),
                messages.get("release.handover") + " Kafka JSON → amount >= " + transition.fromThreshold()
                        + " → " + transition.toThreshold());
    }

    private Map<String, JsonNode> connectors(JsonNode graph) {
        var configs = new HashMap<String, JsonNode>();
        for (JsonNode node : graph.path("nodes")) {
            if (!"TRANSFORM".equals(node.path("type").asText())) {
                configs.put(node.path("operator").asText() + "/" + node.path("id").asText(), node.path("config"));
            }
        }
        return configs;
    }

    private String previousThreshold(JsonNode previous) {
        if (previous == null) return null;
        String threshold = null;
        for (JsonNode node : previous.path("nodes")) {
            if (!"FILTER".equals(node.path("operator").asText())) continue;
            if (threshold != null) return null;
            try {
                threshold = PipelinePlan.condition(node.path("config").path("condition").textValue()).toPlainString();
            } catch (IllegalArgumentException unsupported) {
                return null;
            }
        }
        return threshold;
    }
}

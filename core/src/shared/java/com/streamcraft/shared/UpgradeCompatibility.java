package com.streamcraft.shared;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.math.BigDecimal;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/** Additional state-compatibility gate on graphs already validated for execution. */
public final class UpgradeCompatibility {
    public static final String IDENTITY = "filter-v1";
    private static final Pattern CONDITION = Pattern.compile(
            "amount\\s*>=\\s*((?:0|[1-9][0-9]{0,8})(?:\\.[0-9]{1,6})?)");
    private static final Map<String, String> TYPES = Map.of(
            "KAFKA_SOURCE", "SOURCE", "FILTER", "TRANSFORM", "MYSQL_SINK", "SINK", "KAFKA_SINK", "SINK");

    private UpgradeCompatibility() {}

    public static boolean compatible(JsonNode before, JsonNode after) {
        String from = threshold(before);
        String to = threshold(after);
        return from != null && to != null && !from.equals(to)
                && withoutThreshold(before).equals(withoutThreshold(after));
    }

    private static JsonNode withoutThreshold(JsonNode graph) {
        JsonNode copy = graph.deepCopy();
        for (JsonNode node : copy.path("nodes")) {
            if ("FILTER".equals(node.path("operator").textValue())) {
                ((ObjectNode) node.path("config")).remove("condition");
            }
        }
        return copy;
    }

    public static String threshold(JsonNode graph) {
        if (graph == null || !graph.path("nodes").isArray() || graph.path("nodes").size() != 4
                || !graph.path("edges").isArray() || graph.path("edges").size() != 3) return null;
        Map<String, JsonNode> configs = new HashMap<>();
        Map<String, String> operators = new HashMap<>();
        for (JsonNode node : graph.path("nodes")) {
            String id = node.path("id").textValue();
            String op = node.path("operator").asText("");
            if (id == null || id.isBlank() || operators.put(id, op) != null
                    || !TYPES.containsKey(op) || !TYPES.get(op).equals(node.path("type").textValue())
                    || !node.path("config").isObject() || configs.put(op, node.path("config")) != null) return null;
        }
        var routes = new HashSet<>(Set.of("KAFKA_SOURCE/records/FILTER", "FILTER/matched/MYSQL_SINK",
                "FILTER/rejected/KAFKA_SINK"));
        for (JsonNode edge : graph.path("edges")) {
            String from = operators.get(edge.path("sourceNodeId").textValue());
            String to = operators.get(edge.path("targetNodeId").textValue());
            if (!"records".equals(edge.path("targetPortId").textValue())
                    || !routes.remove(from + "/" + edge.path("sourcePortId").textValue() + "/" + to)) return null;
        }
        JsonNode source = configs.get("KAFKA_SOURCE");
        JsonNode sink = configs.get("KAFKA_SINK");
        JsonNode filter = configs.get("FILTER");
        JsonNode topics = source.path("topics");
        if (!topics.isArray() || topics.isEmpty() || !source.path("groupId").isTextual()
                || source.path("groupId").textValue().isBlank()) return null;
        for (JsonNode topic : topics) {
            if (!topic.isTextual() || topic.textValue().isBlank()) return null;
        }
        if (source.path("useMockSource").asBoolean(false) || !"JSON".equals(source.path("format").textValue())
                || !"JSON".equals(sink.path("format").textValue())
                || !"AT_LEAST_ONCE".equals(sink.path("deliveryGuarantee").textValue())
                || !"REJECT".equals(filter.path("onError").asText("REJECT"))) return null;
        var match = CONDITION.matcher(filter.path("condition").asText("").strip());
        return match.matches() ? new BigDecimal(match.group(1)).stripTrailingZeros().toPlainString() : null;
    }
}

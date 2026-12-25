package com.streamcraft.shared.transforms;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public record FillNullConfig(List<Rule> rules, boolean fillMissing, boolean fillEmptyString) implements Serializable {

    public record Rule(String field, JsonNode value) implements Serializable {
    }

    public static FillNullConfig parse(JsonNode config) {
        TextTransformConfig.requireObject(config);
        JsonNode rules = config.path("rules");
        if (!rules.isArray() || rules.isEmpty()) {
            throw new IllegalArgumentException("rules must be a non-empty array");
        }
        List<Rule> parsed = new ArrayList<>();
        Set<String> fields = new HashSet<>();
        for (int i = 0; i < rules.size(); i++) {
            JsonNode rule = rules.get(i);
            String path = "rules[" + i + "]";
            String field = TextTransformConfig.field(rule.path("field"), path + ".field");
            if (!fields.add(field)) {
                throw new IllegalArgumentException(path + ".field must be unique");
            }
            if (!rule.hasNonNull("value")) {
                throw new IllegalArgumentException(path + ".value must be a non-null JSON value");
            }
            parsed.add(new Rule(field, rule.get("value").deepCopy()));
        }
        return new FillNullConfig(List.copyOf(parsed),
                TransformBooleanOptions.read(config, "fillMissing", true),
                TransformBooleanOptions.read(config, "fillEmptyString", false));
    }
}

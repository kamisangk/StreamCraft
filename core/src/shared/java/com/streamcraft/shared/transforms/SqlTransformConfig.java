package com.streamcraft.shared.transforms;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.Serializable;
import java.util.Map;

public record SqlTransformConfig(String query) implements Serializable {

    public static SqlTransformConfig parse(JsonNode config) {
        String query = config == null ? null : config.path("query").textValue();
        if (query == null || query.isBlank()) {
            throw new IllegalArgumentException("SQL_TRANSFORM query must be a non-empty string.");
        }
        SqlTransformConfig parsed = new SqlTransformConfig(query.strip());
        parsed.compile();
        return parsed;
    }

    public Query compile() {
        return new SqlRowQueryParser(query).parse();
    }

    @FunctionalInterface
    public interface Query {
        /** A null result means the WHERE predicate excluded this row. */
        Map<String, Object> project(Map<String, Object> fields);
    }
}

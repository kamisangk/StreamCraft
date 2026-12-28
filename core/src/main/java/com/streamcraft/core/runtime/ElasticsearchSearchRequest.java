package com.streamcraft.core.runtime;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.streamcraft.shared.elasticsearch.ElasticsearchSourceConfig;
import com.streamcraft.shared.elasticsearch.ElasticsearchSourceConfig.CursorType;
import com.streamcraft.shared.elasticsearch.ElasticsearchSourceConfig.ReadMode;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/** Builds the initial search for each slice using its last emitted cursor. */
final class ElasticsearchSearchRequest {
    private final ElasticsearchSourceConfig config;
    private final ObjectMapper objectMapper;
    private final JsonNode baseQuery;

    ElasticsearchSearchRequest(ElasticsearchSourceConfig config, ObjectMapper objectMapper) {
        this.config = config;
        this.objectMapper = objectMapper;
        this.baseQuery = effectiveQuery(config.query());
    }

    ObjectNode body(ElasticsearchSourceSplit split) {
        ObjectNode body = objectMapper.createObjectNode();
        body.put("size", config.scrollSize());
        body.set("query", config.readMode() == ReadMode.FULL ? baseQuery : incrementalQuery(split.state()));
        appendSlice(body, split);
        appendSourceFilter(body);
        appendSort(body);
        return body;
    }

    private JsonNode incrementalQuery(IncrementalSourceState state) {
        if (state.cursorValue() == null) {
            return baseQuery;
        }
        JsonNode cursor = objectMapper.valueToTree(coerceCursor(state.cursorValue(), config.cursorType()));
        ObjectNode query = objectMapper.createObjectNode();
        ObjectNode bool = query.putObject("bool");
        ArrayNode must = bool.putArray("must").add(baseQuery);
        ObjectNode greaterCursor = objectMapper.createObjectNode();
        greaterCursor.putObject("range").putObject(config.cursorField()).set("gt", cursor);
        if (state.uniqueIdValue() == null || config.idField().isBlank()) {
            must.add(greaterCursor);
            return query;
        }

        // Resume after (cursor, id), including later records with the same cursor.
        ArrayNode should = bool.putArray("should").add(greaterCursor);
        ArrayNode tie = should.addObject().putObject("bool").putArray("must");
        tie.addObject().putObject("term").set(config.cursorField(), cursor);
        tie.addObject().putObject("range").putObject(config.idField()).put("gt", state.uniqueIdValue());
        bool.put("minimum_should_match", 1);
        return query;
    }

    private JsonNode effectiveQuery(JsonNode query) {
        if (query == null || query.isMissingNode() || query.isNull() || (query.isObject() && query.isEmpty())) {
            return objectMapper.createObjectNode().set("match_all", objectMapper.createObjectNode());
        }
        return query;
    }

    private void appendSort(ObjectNode body) {
        if (config.cursorField().isBlank()) {
            return;
        }
        ArrayNode sort = body.putArray("sort");
        sort.add(objectMapper.createObjectNode().put(config.cursorField(), "asc"));
        if (!config.idField().isBlank()) {
            sort.add(objectMapper.createObjectNode().put(config.idField(), "asc"));
        }
    }

    private void appendSourceFilter(ObjectNode body) {
        List<String> includes = new ArrayList<>();
        if (!config.sourceFields().isEmpty()) {
            config.sourceFields().stream().filter(field -> !"_id".equals(field)).forEach(includes::add);
            addRequiredField(includes, config.cursorField());
            addRequiredField(includes, config.idField());
            addRequiredField(includes, config.timestampField());
        }
        if (!config.excludeFields().isEmpty()) {
            ObjectNode source = body.putObject("_source");
            if (!includes.isEmpty()) {
                source.set("includes", objectMapper.valueToTree(includes));
            }
            source.set("excludes", objectMapper.valueToTree(config.excludeFields()));
        } else if (!includes.isEmpty()) {
            body.set("_source", objectMapper.valueToTree(includes));
        }
    }

    private void appendSlice(ObjectNode body, ElasticsearchSourceSplit split) {
        if (split.sliceMax() <= 1) return;
        ObjectNode slice = body.putObject("slice");
        slice.put("id", split.sliceId());
        slice.put("max", split.sliceMax());
    }

    private static void addRequiredField(List<String> fields, String field) {
        if (field != null && !field.isBlank() && !"_id".equals(field) && !fields.contains(field)) {
            fields.add(field);
        }
    }

    private static Object coerceCursor(String value, CursorType type) {
        return switch (type) {
            case LONG -> Long.parseLong(value);
            case DOUBLE -> Double.parseDouble(value);
            case TIMESTAMP -> {
                try {
                    yield Timestamp.from(Instant.parse(value));
                } catch (Exception exception) {
                    yield Timestamp.from(Instant.ofEpochMilli(Long.parseLong(value)));
                }
            }
            case STRING -> value;
        };
    }
}

package com.streamcraft.shared.elasticsearch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.streamcraft.shared.validation.PipelineNodeConfigValidationSupport;
import java.util.List;
import org.junit.jupiter.api.Test;

class ElasticsearchOptionsTestCase {
    private final ObjectNode config = new ObjectMapper().createObjectNode()
            .put("hosts", "http://localhost:9200").put("index", "orders");

    @Test
    void defaultsApplyToLegacyDefinitions() {
        var source = ElasticsearchSourceConfigParser.parse(config, IllegalArgumentException::new);
        var sink = ElasticsearchSinkConfigParser.parse(config, IllegalArgumentException::new);
        assertEquals(10_000, source.connectTimeoutMillis());
        assertEquals(30_000, source.requestTimeoutMillis());
        assertEquals(1_000, source.retryBackoffMillis());
        assertEquals(source.connectTimeoutMillis(), sink.connectTimeoutMillis());
        assertEquals(source.requestTimeoutMillis(), sink.requestTimeoutMillis());
        assertEquals(source.retryBackoffMillis(), sink.retryBackoffMillis());
        assertEquals(3, source.maxRetries());
        assertEquals(List.of(), source.excludeFields());
        assertEquals(ElasticsearchSinkConfig.WriteMode.INDEX, sink.writeMode());
        assertEquals(0, sink.maxBatchBytes());
        assertEquals("", sink.routingField());
    }

    @Test
    void parsesBothRequestPoliciesAndBulkOptions() {
        config.put("connectTimeoutMillis", 350).put("requestTimeoutMillis", 9500).put("retryBackoffMillis", 0);
        var source = ElasticsearchSourceConfigParser.parse(config.deepCopy().put("maxRetries", 0)
                .put("excludeFields", "private, profile.secret"), IllegalArgumentException::new);
        var sink = ElasticsearchSinkConfigParser.parse(config.deepCopy().put("primaryKeys", "id")
                .put("writeMode", "upsert").put("routingField", "tenant.id").put("maxBatchBytes", 65536),
                IllegalArgumentException::new);
        assertEquals(350, source.connectTimeoutMillis());
        assertEquals(9500, source.requestTimeoutMillis());
        assertEquals(0, source.retryBackoffMillis());
        assertEquals(source.connectTimeoutMillis(), sink.connectTimeoutMillis());
        assertEquals(source.requestTimeoutMillis(), sink.requestTimeoutMillis());
        assertEquals(source.retryBackoffMillis(), sink.retryBackoffMillis());
        assertEquals(0, source.maxRetries());
        assertEquals(List.of("private", "profile.secret"), source.excludeFields());
        assertEquals(ElasticsearchSinkConfig.WriteMode.UPSERT, sink.writeMode());
        assertEquals("tenant.id", sink.routingField());
        assertEquals(65536, sink.maxBatchBytes());
    }

    @Test
    void validatesBothOperatorsThroughTheSharedEntryPoint() {
        for (ObjectNode invalid : List.of(config.deepCopy().put("connectTimeoutMillis", 0),
                config.deepCopy().put("requestTimeoutMillis", -1), config.deepCopy().put("retryBackoffMillis", -1),
                config.deepCopy().put("requestTimeoutMillis", 1.5))) {
            assertThrows(IllegalArgumentException.class, () -> PipelineNodeConfigValidationSupport.validateSourceConfig(
                    "ELASTICSEARCH_SOURCE", invalid, issue -> new IllegalArgumentException(issue.defaultMessage())));
            assertThrows(IllegalArgumentException.class, () -> PipelineNodeConfigValidationSupport.validateSinkConfig(
                    "ELASTICSEARCH_SINK", invalid, issue -> new IllegalArgumentException(issue.defaultMessage())));
        }
    }

    @Test
    void rejectsInvalidExclusionsAndProtectsRequiredFields() {
        config.put("cursorField", "updated").put("idField", "profile.id").put("timestampField", "created");
        for (String field : List.of("bad field", "profile", "updated", "profile.id", "created")) {
            config.putArray("excludeFields").add(field);
            assertThrows(IllegalArgumentException.class,
                    () -> ElasticsearchSourceConfigParser.parse(config, IllegalArgumentException::new), field);
        }
        config.remove("excludeFields");
        assertThrows(IllegalArgumentException.class, () -> ElasticsearchSourceConfigParser.parse(
                config.put("maxRetries", -1), IllegalArgumentException::new));
    }

    @Test
    void rejectsInvalidBulkOptionsAndKeylessUpdatesOrDeletes() {
        for (ObjectNode invalid : List.of(config.deepCopy().put("maxBatchBytes", -1),
                config.deepCopy().put("routingField", "bad field"), config.deepCopy().put("writeMode", "MERGE"),
                config.deepCopy().put("writeMode", "DELETE"), config.deepCopy().put("writeMode", "UPDATE"),
                config.deepCopy().put("writeMode", "UPSERT"))) {
            assertThrows(IllegalArgumentException.class,
                    () -> ElasticsearchSinkConfigParser.parse(invalid, IllegalArgumentException::new), invalid.toString());
        }
    }
}

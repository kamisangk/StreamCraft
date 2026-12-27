package com.streamcraft.core.runtime;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.shared.elasticsearch.ElasticsearchSinkConfig;
import com.streamcraft.shared.elasticsearch.ElasticsearchSinkConfig.AuthType;
import com.streamcraft.shared.elasticsearch.ElasticsearchSinkConfig.WriteMode;
import com.streamcraft.shared.elasticsearch.ElasticsearchSinkConfigParser;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.datastream.DataStream;

public class ElasticsearchSinkFactory {

    public void attach(DataStream<DataEntity> stream, PipelineNode sinkNode) {
        ElasticsearchSinkConfig config = ElasticsearchSinkConfigParser.parse(
                sinkNode.config(),
                IllegalArgumentException::new);
        stream.addSink(new ElasticsearchSinkFunction(config))
                .name(sinkNode.name());
    }

    /**
     * Checkpoint-aware legacy sink with at-least-once delivery semantics.
     * Elasticsearch bulk responses are handled per input record.
     * Writes finish before a checkpoint snapshot returns; aborted checkpoints
     * may expose writes that are replayed after recovery.
     */
    static final class ElasticsearchSinkFunction extends CheckpointedBatchSink {

        private static final long serialVersionUID = 1L;
        private static final Pattern INDEX_PLACEHOLDER = Pattern.compile("\\$\\{([A-Za-z_][A-Za-z0-9_.]*)}");

        private final ElasticsearchSinkConfig config;
        private transient ElasticsearchHttpClient httpClient;
        private transient ObjectMapper objectMapper;
        private transient Counter writeRetries;

        ElasticsearchSinkFunction(ElasticsearchSinkConfig config) {
            super(config.maxBatchSize(), config.flushIntervalMillis(), config.maxBatchBytes());
            this.config = config;
        }

        @Override
        public void open(OpenContext openContext) throws Exception {
            httpClient = new ElasticsearchHttpClient(config.connectTimeoutMillis(), config.requestTimeoutMillis());
            objectMapper = new ObjectMapper();
            super.open(openContext);
            writeRetries = counter("write_retries");
        }

        @Override
        int recordBytes(DataEntity record) {
            return bulkBody(List.of(record)).getBytes(StandardCharsets.UTF_8).length;
        }

        private String bulkBody(List<DataEntity> records) {
            StringBuilder body = new StringBuilder();
            try {
                for (DataEntity record : records) {
                    body.append(objectMapper.writeValueAsString(action(record))).append('\n');
                    if (config.writeMode() != WriteMode.DELETE) {
                        body.append(objectMapper.writeValueAsString(payload(record))).append('\n');
                    }
                }
            } catch (java.io.IOException exception) {
                throw new ElasticsearchBulkResponseException(
                        "Elasticsearch Sink record cannot be serialized to bulk JSON.",
                        exception);
            }
            return body.toString();
        }

        private String operationName() {
            return config.writeMode() == WriteMode.UPSERT ? "update" : config.writeMode().name().toLowerCase(Locale.ROOT);
        }

        private ObjectNode action(DataEntity record) {
            ObjectNode root = objectMapper.createObjectNode();
            ObjectNode action = root.putObject(operationName());
            action.put("_index", resolveIndex(record.fields()));
            if (!config.indexType().isBlank()) {
                action.put("_type", config.indexType());
            }
            String documentId = documentId(record);
            if (!documentId.isBlank()) {
                action.put("_id", documentId);
            }
            if (!config.routingField().isBlank()) {
                Object routing = resolveField(record.fields(), config.routingField());
                if (routing == null || routing.toString().isBlank()) {
                    throw new IllegalArgumentException(
                            "Elasticsearch Sink routingField is blank or missing: " + config.routingField());
                }
                action.put("routing", routing.toString());
            }
            return root;
        }

        private ObjectNode payload(DataEntity record) {
            ObjectNode document = document(record);
            if (config.writeMode() != WriteMode.UPDATE && config.writeMode() != WriteMode.UPSERT) {
                return document;
            }
            ObjectNode update = objectMapper.createObjectNode();
            update.set("doc", document);
            if (config.writeMode() == WriteMode.UPSERT) {
                update.put("doc_as_upsert", true);
            }
            return update;
        }

        private ObjectNode document(DataEntity record) {
            Map<String, Object> fields = record.fields();
            if (config.fields().isEmpty()) {
                return objectMapper.valueToTree(fields);
            }
            ObjectNode document = objectMapper.createObjectNode();
            for (String field : config.fields()) {
                Object value = resolveField(fields, field);
                if (value != null) {
                    document.set(field, objectMapper.valueToTree(value));
                }
            }
            return document;
        }

        private String resolveIndex(Map<String, Object> fields) {
            Matcher matcher = INDEX_PLACEHOLDER.matcher(config.index());
            StringBuffer resolved = new StringBuffer();
            while (matcher.find()) {
                Object value = resolveField(fields, matcher.group(1));
                if (value == null) {
                    throw new IllegalArgumentException(
                            "Elasticsearch Sink index placeholder field is null or missing: " + matcher.group(1));
                }
                matcher.appendReplacement(resolved, Matcher.quoteReplacement(String.valueOf(value)));
            }
            matcher.appendTail(resolved);
            return resolved.toString().toLowerCase(Locale.ROOT);
        }

        private String documentId(DataEntity record) {
            if (config.primaryKeys().isEmpty()) {
                return "";
            }
            List<String> values = new ArrayList<>();
            for (String primaryKey : config.primaryKeys()) {
                Object value = resolveField(record.fields(), primaryKey);
                if (value == null || value.toString().isBlank()) {
                    throw new IllegalArgumentException(
                            "Elasticsearch Sink primary key field is blank or missing: " + primaryKey);
                }
                values.add(String.valueOf(value));
            }
            return String.join(config.keyDelimiter(), values);
        }

        @Override
        void writeBatch(List<DataEntity> pending) throws Exception {
            for (int attempt = 0; ; attempt++) {
                if (attempt > 0) {
                    ElasticsearchHttpClient.backoff(config.retryBackoffMillis(), attempt);
                    writeRetries.inc();
                }
                try {
                    pending = executeBulk(pending);
                } catch (Exception exception) {
                    if (attempt >= config.maxRetryCount() || !isRetryable(exception)) {
                        throw exception;
                    }
                    continue;
                }
                if (pending.isEmpty()) {
                    return;
                }
                if (attempt >= config.maxRetryCount()) {
                    throw new ElasticsearchBulkResponseException(
                            "Elasticsearch Sink bulk response contains retryable item failures.");
                }
            }
        }

        private boolean isRetryable(Exception exception) {
            if (exception instanceof ElasticsearchBulkException bulkException) {
                return ElasticsearchHttpClient.retryableStatus(bulkException.statusCode());
            }
            return exception instanceof java.io.IOException;
        }

        private List<DataEntity> executeBulk(List<DataEntity> records) throws Exception {
            String body = bulkBody(records);
            HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(firstHost() + "/_bulk"))
                    .header("Content-Type", "application/x-ndjson")
                    .POST(HttpRequest.BodyPublishers.ofString(body));
            applyAuth(builder);
            HttpResponse<String> response = httpClient.send(builder.build());
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                throw new ElasticsearchBulkException(
                        response.statusCode(),
                        "Elasticsearch Sink bulk request failed with status " + response.statusCode() + ": "
                                + response.body());
            }
            JsonNode root;
            try {
                root = objectMapper.readTree(response.body());
            } catch (java.io.IOException exception) {
                throw malformedResponse("response is not valid JSON", exception);
            }
            if (root == null || !root.isObject()) {
                throw malformedResponse("response must be a JSON object");
            }
            JsonNode items = root.get("items");
            if (items == null || !items.isArray()) {
                throw malformedResponse("response is missing an items array");
            }
            if (items.size() != records.size()) {
                throw malformedResponse(
                        "response item count " + items.size() + " does not match request record count " + records.size());
            }
            List<DataEntity> retryRecords = new ArrayList<>();
            for (int index = 0; index < records.size(); index++) {
                JsonNode item = items.get(index);
                if (item == null || !item.isObject() || item.size() != 1) {
                    throw malformedResponse("item " + index + " must contain exactly one operation object");
                }
                String operationName = item.fieldNames().next();
                if (!operationName().equals(operationName)) {
                    throw malformedResponse("item " + index + " has unsupported operation: " + operationName);
                }
                JsonNode operation = item.get(operationName);
                if (operation == null || !operation.isObject()) {
                    throw malformedResponse("item " + index + " operation is not an object");
                }
                JsonNode statusNode = operation.get("status");
                if (statusNode == null || !statusNode.isIntegralNumber()) {
                    throw malformedResponse("item " + index + " is missing a numeric status");
                }
                int status = statusNode.intValue();
                if (status < 100 || status > 599) {
                    throw malformedResponse("item " + index + " has invalid status " + status);
                }
                if (status >= 200 && status < 300) {
                    continue;
                }
                if (config.writeMode() == WriteMode.DELETE && status == 404
                        && "not_found".equals(operation.path("result").asText()) && !operation.hasNonNull("error")) {
                    continue;
                }
                if (ElasticsearchHttpClient.retryableStatus(status)) {
                    retryRecords.add(records.get(index));
                    continue;
                }
                throw new ElasticsearchBulkResponseException(
                        "Elasticsearch Sink bulk item " + index + " failed with status " + status + ": " + operation);
            }
            return retryRecords;
        }

        private ElasticsearchBulkResponseException malformedResponse(String detail) {
            return malformedResponse(detail, null);
        }

        private ElasticsearchBulkResponseException malformedResponse(String detail, Throwable cause) {
            return new ElasticsearchBulkResponseException(
                    "Elasticsearch Sink bulk response is invalid: " + detail,
                    cause);
        }

        private static final class ElasticsearchBulkException extends IllegalStateException {

            private final int statusCode;

            private ElasticsearchBulkException(int statusCode, String message) {
                super(message);
                this.statusCode = statusCode;
            }

            private int statusCode() {
                return statusCode;
            }
        }

        private static final class ElasticsearchBulkResponseException extends IllegalStateException {

            private ElasticsearchBulkResponseException(String message) {
                this(message, null);
            }

            private ElasticsearchBulkResponseException(String message, Throwable cause) {
                super(message, cause);
            }
        }

        private void applyAuth(HttpRequest.Builder builder) {
            if (config.authType() == AuthType.BASIC) {
                String token = Base64.getEncoder().encodeToString(
                        (config.username() + ":" + config.password()).getBytes(StandardCharsets.UTF_8));
                builder.header("Authorization", "Basic " + token);
                return;
            }
            if (config.authType() == AuthType.API_KEY) {
                String token = Base64.getEncoder().encodeToString(
                        (config.apiKeyId() + ":" + config.apiKey()).getBytes(StandardCharsets.UTF_8));
                builder.header("Authorization", "ApiKey " + token);
                return;
            }
            if (config.authType() == AuthType.API_KEY_ENCODED) {
                builder.header("Authorization", "ApiKey " + config.apiKeyEncoded());
            }
        }

        private String firstHost() {
            return config.hosts().get(0);
        }
    }

    @SuppressWarnings("unchecked")
    private static Object resolveField(Map<String, Object> fields, String fieldName) {
        if (fields == null || fieldName == null || fieldName.isBlank()) {
            return null;
        }
        if (fields.containsKey(fieldName)) {
            return fields.get(fieldName);
        }
        Object current = fields;
        for (String segment : fieldName.split("\\.", -1)) {
            if (segment.isEmpty()) {
                return null;
            }
            if (!(current instanceof Map<?, ?> currentMap)) {
                return null;
            }
            current = ((Map<String, Object>) currentMap).get(segment);
            if (current == null) {
                return null;
            }
        }
        return current;
    }
}

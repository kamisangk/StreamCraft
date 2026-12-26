package com.streamcraft.core.runtime;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.shared.fields.FieldPathSupport;
import com.streamcraft.shared.http.HttpSinkConfig;
import java.io.IOException;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.sink.legacy.RichSinkFunction;

public final class HttpSinkFactory {
    public void attach(DataStream<DataEntity> input, PipelineNode node) {
        input.addSink(new HttpSinkFunction(HttpSinkConfig.parse(node.config()))).name(node.name());
    }

    /** Synchronous per-record writes may replay after a restart. */
    static final class HttpSinkFunction extends RichSinkFunction<DataEntity> {
        private static final long serialVersionUID = 1L;
        private static final ObjectMapper JSON = new ObjectMapper();
        private static final Pattern REFERENCE = Pattern.compile("\\$\\{([^{}]+)}");
        private final HttpSinkConfig config;
        private transient HttpTransport transport;
        private transient JsonNode template;

        HttpSinkFunction(HttpSinkConfig config) {
            this.config = config;
        }

        @Override
        public void open(OpenContext context) throws IOException {
            transport = new HttpTransport(config.request());
            template = config.bodyTemplate() == null ? null : JSON.readTree(config.bodyTemplate());
        }

        @Override
        public void invoke(DataEntity entity, Context context) throws Exception {
            Map<String, Object> fields = entity.fields();
            String body;
            try {
                body = JSON.writeValueAsString(template == null ? fields : render(template, fields));
            } catch (IOException | IllegalArgumentException invalid) {
                throw new IOException("HTTP sink could not serialize record as JSON.");
            }
            transport.send(Map.of(), body, idempotencyHeader(fields), false);
        }

        private Map<String, String> idempotencyHeader(Map<String, Object> fields) {
            if (config.idempotencyKeyField().isEmpty()) {
                return Map.of();
            }
            Object value = FieldPathSupport.lookup(fields, config.idempotencyKeyField()).value();
            if (!(value instanceof String || value instanceof Number || value instanceof Boolean)
                    || value.toString().isBlank()) {
                throw new IllegalArgumentException("HTTP idempotencyKeyField requires a nonblank scalar value.");
            }
            return Map.of("Idempotency-Key", value.toString());
        }

        private static JsonNode render(JsonNode node, Map<String, Object> fields) {
            if (node.isObject()) {
                ObjectNode result = JSON.createObjectNode();
                node.fields().forEachRemaining(entry -> result.set(entry.getKey(), render(entry.getValue(), fields)));
                return result;
            }
            if (node.isArray()) {
                ArrayNode result = JSON.createArrayNode();
                node.forEach(item -> result.add(render(item, fields)));
                return result;
            }
            if (!node.isTextual()) {
                return node;
            }
            Matcher matcher = REFERENCE.matcher(node.textValue());
            if (matcher.matches()) {
                return JSON.valueToTree(FieldPathSupport.lookup(fields, matcher.group(1)).value());
            }
            String value = matcher.replaceAll(match -> Matcher.quoteReplacement(
                    String.valueOf(FieldPathSupport.lookup(fields, match.group(1)).value())));
            return JSON.getNodeFactory().textNode(value);
        }
    }
}

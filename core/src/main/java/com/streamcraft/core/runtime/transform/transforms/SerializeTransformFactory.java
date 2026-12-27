package com.streamcraft.core.runtime.transform.transforms;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.runtime.transform.TransformFactory;
import com.streamcraft.core.runtime.transform.TransformOutputs;
import com.streamcraft.shared.transforms.CodecTransformConfig;
import com.streamcraft.shared.transforms.CodecTransformConfig.Serialize;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SerializeTransformFactory implements TransformFactory {

    private static final Logger LOG = LoggerFactory.getLogger(SerializeTransformFactory.class);

    @Override
    public TransformOutputs apply(DataStream<DataEntity> input, PipelineNode node) {
        return TransformOutputs.single(input.map(new SerializeFields(node.config())).name(node.name()));
    }

    static final class SerializeFields extends RichMapFunction<DataEntity, DataEntity> {
        private static final long serialVersionUID = 1L;
        private final String targetField;
        private final String format;
        private final String delimiter;
        private final List<String> sourceFields = new ArrayList<>();
        private final Serialize options;
        private transient ObjectMapper objectMapper;

        SerializeFields(JsonNode config) {
            targetField = config.path("targetField").asText();
            format = config.path("format").asText("JSON");
            delimiter = config.path("delimiter").asText(",");
            config.path("sourceFields").forEach(f -> sourceFields.add(f.asText()));
            options = CodecTransformConfig.parseSerialize(config);
        }

        @Override
        public void open(OpenContext openContext) {
            objectMapper = new ObjectMapper();
            if (options.ignoreNullFields()) {
                objectMapper.setSerializationInclusion(JsonInclude.Include.NON_NULL);
            }
            if (options.dateFormat() != null) {
                objectMapper.setDateFormat(options.dateFormat());
            }
        }

        @Override
        public DataEntity map(DataEntity entity) {
            try {
                Map<String, Object> selected = new LinkedHashMap<>();
                for (String field : sourceFields) {
                    if (entity.fields().containsKey(field)) {
                        selected.put(field, entity.fields().get(field));
                    }
                }
                String serialized = switch (format) {
                    case "KV" -> toKv(resolveSerializationInput(sourceFields, selected, options));
                    case "CSV" -> toCsv(resolveSerializationInput(sourceFields, selected, options), delimiter);
                    case "XML" -> toXml(resolveSerializationInput(sourceFields, selected, options));
                    default -> objectMapper.writeValueAsString(selected);
                };
                return entity.withField(targetField, serialized);
            } catch (Exception exception) {
                LOG.warn("Skipping Serialize transform for record '{}' on target field '{}' because {}",
                        entity.id(), targetField, exception.getMessage());
                return entity;
            }
        }
    }

    private static String toKv(SerializationInput serializationInput) {
        List<String> parts = new ArrayList<>();
        for (FieldEntry entry : serializationInput.entries()) {
            parts.add(entry.name() + "=" + entry.value());
        }
        return String.join("&", parts);
    }

    private static String toCsv(SerializationInput serializationInput, String delimiter) {
        List<String> parts = new ArrayList<>();
        for (FieldEntry entry : serializationInput.entries()) {
            parts.add(entry.value());
        }
        return String.join(resolveDelimiter(delimiter), parts);
    }

    private static String toXml(SerializationInput serializationInput) {
        StringBuilder builder = new StringBuilder("<").append(serializationInput.rootName()).append('>');
        for (FieldEntry entry : serializationInput.entries()) {
            builder.append('<')
                    .append(entry.name())
                    .append('>')
                    .append(escapeXml(entry.value()))
                    .append("</")
                    .append(entry.name())
                    .append('>');
        }
        builder.append("</").append(serializationInput.rootName()).append('>');
        return builder.toString();
    }

    private static SerializationInput resolveSerializationInput(
            List<String> sourceFields, Map<String, Object> fields, Serialize options) {
        List<FieldEntry> entries = new ArrayList<>();
        if (sourceFields.size() == 1) {
            String rootField = sourceFields.get(0);
            if (fields.get(rootField) instanceof Map<?, ?> nestedMap) {
                nestedMap.forEach((key, value) -> addEntry(entries, String.valueOf(key), value, options));
                return new SerializationInput(rootField, entries);
            }
        }
        for (String field : sourceFields) {
            if (fields.containsKey(field)) {
                addEntry(entries, field, fields.get(field), options);
            }
        }
        return new SerializationInput("root", entries);
    }

    private static void addEntry(List<FieldEntry> entries, String name, Object value, Serialize options) {
        if (value == null && options.ignoreNullFields()) {
            return;
        }
        String text = value instanceof Date date && options.dateFormat() != null
                ? options.dateFormat().format(date) : Objects.toString(value, "null");
        entries.add(new FieldEntry(name, text));
    }

    private static String resolveDelimiter(String delimiter) {
        return delimiter == null || delimiter.isEmpty() ? "," : delimiter;
    }

    private static String escapeXml(String value) {
        return value
                .replace("&", "&amp;")
                .replace("<", "&lt;")
                .replace(">", "&gt;")
                .replace("\"", "&quot;")
                .replace("'", "&apos;");
    }

    private record FieldEntry(String name, String value) {}

    private record SerializationInput(String rootName, List<FieldEntry> entries) {}
}

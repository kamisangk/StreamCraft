package com.streamcraft.core.runtime.transform.transforms;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.runtime.transform.TransformFactory;
import com.streamcraft.core.runtime.transform.TransformOutputs;
import com.streamcraft.shared.transforms.CodecTransformConfig;
import com.streamcraft.shared.transforms.CodecTransformConfig.OnError;
import java.io.StringReader;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import javax.xml.parsers.DocumentBuilderFactory;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;
import org.xml.sax.InputSource;

public class DeserializeTransformFactory implements TransformFactory {

    private static final ObjectMapper JSON = new ObjectMapper();

    @Override
    public TransformOutputs apply(DataStream<DataEntity> input, PipelineNode node) {
        String field = node.config().path("field").asText();
        String targetField = node.config().path("targetField").asText();
        String format = node.config().path("format").asText("JSON");
        String delimiter = node.config().path("delimiter").asText(",");
        List<String> fieldNames = new ArrayList<>();
        node.config().path("fieldNames").forEach(item -> fieldNames.add(item.asText()));

        OnError policy = CodecTransformConfig.parseDeserialize(node.config());
        return TransformOutputs.single(input.map(entity ->
                map(entity, field, targetField, format, fieldNames, delimiter, policy)).name(node.name()));
    }

    static DataEntity map(DataEntity entity, String field, String targetField, String format,
            List<String> fieldNames, String delimiter, OnError policy) {
        Object value = entity.fields().get(field);
        if (value == null) {
            return entity;
        }
        Object parsed = null;
        if (value instanceof String text) {
            try {
                parsed = parseValue(text, format, fieldNames, delimiter);
            } catch (Exception malformed) {
                // Both parser exceptions and unsupported shapes follow the same policy below.
            }
        }
        if (parsed != null || policy == OnError.SET_NULL) {
            return entity.withField(targetField, parsed);
        }
        if (policy == OnError.FAIL) {
            throw new IllegalArgumentException("DESERIALIZE cannot parse field '" + field + "' as " + format);
        }
        return entity;
    }

    private static Object parseValue(String value, String format, List<String> fieldNames, String delimiter)
            throws Exception {
        return switch (format) {
            case "JSON" -> parseJsonObject(value);
            case "KV" -> parseKv(value);
            case "CSV" -> parseCsv(value, fieldNames, delimiter);
            case "XML" -> parseXml(value);
            default -> null;
        };
    }

    private static Map<String, Object> parseJsonObject(String value) throws Exception {
        JsonNode json = JSON.readTree(value);
        if (!json.isObject()) {
            return null;
        }
        return JSON.convertValue(json, new TypeReference<Map<String, Object>>() {});
    }

    private static Map<String, Object> parseKv(String value) {
        Map<String, Object> parsed = new LinkedHashMap<>();
        if (value.isBlank()) {
            return parsed;
        }
        String separator = value.contains("&") ? "&" : ",";
        for (String token : value.split(Pattern.quote(separator))) {
            String pair = token.trim();
            int equalsIndex = pair.indexOf('=');
            if (equalsIndex <= 0 || equalsIndex == pair.length() - 1) {
                return null;
            }
            String key = pair.substring(0, equalsIndex).trim();
            String itemValue = pair.substring(equalsIndex + 1).trim();
            if (key.isBlank()) {
                return null;
            }
            parsed.put(key, itemValue);
        }
        return parsed;
    }

    private static Map<String, Object> parseCsv(String value, List<String> fieldNames, String delimiter) {
        if (fieldNames == null || fieldNames.isEmpty()) {
            return null;
        }
        String[] values = value.split(Pattern.quote(resolveDelimiter(delimiter)), -1);
        if (values.length != fieldNames.size()) {
            return null;
        }
        Map<String, Object> parsed = new LinkedHashMap<>();
        for (int index = 0; index < fieldNames.size(); index++) {
            String fieldName = fieldNames.get(index) == null ? "" : fieldNames.get(index).trim();
            if (fieldName.isBlank()) {
                return null;
            }
            parsed.put(fieldName, values[index].trim());
        }
        return parsed;
    }

    private static String resolveDelimiter(String delimiter) {
        return delimiter == null || delimiter.isEmpty() ? "," : delimiter;
    }

    private static Map<String, Object> parseXml(String value) throws Exception {
        DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
        factory.setNamespaceAware(false);
        factory.setExpandEntityReferences(false);
        Document document = factory.newDocumentBuilder().parse(new InputSource(new StringReader(value)));
        Element root = document.getDocumentElement();
        if (root == null) {
            return null;
        }

        Map<String, Object> parsed = new LinkedHashMap<>();
        NodeList children = root.getChildNodes();
        for (int index = 0; index < children.getLength(); index++) {
            Node child = children.item(index);
            if (child.getNodeType() != Node.ELEMENT_NODE) {
                continue;
            }
            Element element = (Element) child;
            if (element.hasAttributes()) {
                return null;
            }
            if (hasNestedElement(element)) {
                return null;
            }
            parsed.put(element.getTagName(), element.getTextContent());
        }
        return parsed;
    }

    private static boolean hasNestedElement(Element element) {
        NodeList children = element.getChildNodes();
        for (int index = 0; index < children.getLength(); index++) {
            if (children.item(index).getNodeType() == Node.ELEMENT_NODE) {
                return true;
            }
        }
        return false;
    }
}

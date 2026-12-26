package com.streamcraft.shared.redis;

import com.fasterxml.jackson.databind.JsonNode;
import com.streamcraft.shared.fields.FieldPathSupport;
import java.io.Serializable;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public record RedisKeyTemplate(String template) implements Serializable {

    private static final Pattern REFERENCE = Pattern.compile("\\$\\{([^{}]+)}");

    static RedisKeyTemplate parse(JsonNode config) {
        String key = RedisConfig.text(config, "key", "");
        if (key.isBlank()) {
            throw new IllegalArgumentException("Redis key must be non-empty.");
        }
        int offset = 0;
        Matcher matcher = REFERENCE.matcher(key);
        while ((offset = key.indexOf("${", offset)) >= 0) {
            if (!matcher.region(offset, key.length()).lookingAt()) {
                throw new IllegalArgumentException("Redis key contains a malformed placeholder.");
            }
            String path = matcher.group(1);
            if (path.isBlank() || !path.equals(path.strip()) || path.startsWith(".")
                    || path.endsWith(".") || path.contains("..")) {
                throw new IllegalArgumentException("Redis key placeholder requires a valid field path.");
            }
            offset = matcher.end();
        }
        return new RedisKeyTemplate(key);
    }

    public String resolve(Map<String, Object> fields) {
        Matcher matcher = REFERENCE.matcher(template);
        StringBuilder result = new StringBuilder();
        while (matcher.find()) {
            Object value = FieldPathSupport.lookup(fields, matcher.group(1)).value();
            if (!(value instanceof CharSequence || value instanceof Number || value instanceof Boolean)
                    || value.toString().isBlank()) {
                return null;
            }
            matcher.appendReplacement(result, Matcher.quoteReplacement(value.toString()));
        }
        return matcher.appendTail(result).toString();
    }

    @Override
    public String toString() {
        return "RedisKeyTemplate[redacted]";
    }
}

package com.streamcraft.shared.transforms;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.function.BiFunction;
import java.util.function.Function;

public final class TransformConfigValues {

    private TransformConfigValues() {
    }

    private static JsonNode field(JsonNode config, String name) {
        JsonNode value = config == null ? null : config.path(name);
        return value == null || value.isNull() || value.isMissingNode() ? null : value;
    }

    public static String text(JsonNode config, String name, String fallback) {
        JsonNode value = field(config, name);
        String text = value == null ? fallback : value.asText(fallback);
        return text == null ? "" : text.trim();
    }

    public static List<String> textArray(JsonNode config, String name) {
        JsonNode value = field(config, name);
        if (value == null || !value.isArray()) {
            return List.of();
        }
        List<String> result = new ArrayList<>();
        for (JsonNode item : value) {
            String text = item.asText("").trim();
            if (!text.isBlank()) {
                result.add(text);
            }
        }
        return result;
    }

    public static boolean booleanValue(JsonNode config, String name, boolean fallback) {
        JsonNode value = field(config, name);
        return value == null ? fallback : value.asBoolean(fallback);
    }

    public static long longValue(
            JsonNode config, String name, long fallback, Function<String, IllegalArgumentException> integerRequired) {
        JsonNode value = field(config, name);
        if (value == null) {
            return fallback;
        }
        if (value.isTextual()) {
            try {
                return Long.parseLong(value.asText().trim());
            } catch (NumberFormatException exception) {
                throw integerRequired.apply(name);
            }
        }
        if (!value.isIntegralNumber() || !value.canConvertToLong()) {
            throw integerRequired.apply(name);
        }
        return value.asLong();
    }

    public static int intValue(
            JsonNode config, String name, int fallback, Function<String, IllegalArgumentException> integerRequired) {
        long value = longValue(config, name, fallback, integerRequired);
        if (value < Integer.MIN_VALUE || value > Integer.MAX_VALUE) {
            throw integerRequired.apply(name);
        }
        return (int) value;
    }

    public static <T extends Enum<T>> T enumValue(
            JsonNode config, String name, T fallback, BiFunction<String, String, IllegalArgumentException> unsupported) {
        return parseEnum(text(config, name, fallback.name()), fallback.getDeclaringClass(), name, unsupported);
    }

    public static <T extends Enum<T>> T parseEnum(
            String value, Class<T> type, String name, BiFunction<String, String, IllegalArgumentException> unsupported) {
        try {
            return Enum.valueOf(type, value.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException exception) {
            throw unsupported.apply(name, value);
        }
    }
}

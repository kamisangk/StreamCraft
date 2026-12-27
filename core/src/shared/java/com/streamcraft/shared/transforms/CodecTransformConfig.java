package com.streamcraft.shared.transforms;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.Serializable;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.text.ParsePosition;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.Locale;
import java.util.TimeZone;

/** Options shared by validation and the runtime, in addition to the existing field and format checks. */
public final class CodecTransformConfig {
    private CodecTransformConfig() {
    }

    public enum OnError { KEEP_ORIGINAL, SET_NULL, FAIL, USE_DEFAULT }

    public record Cast(String targetType, OnError onError, Object defaultValue, SimpleDateFormat dateFormat)
            implements Serializable {
        public Object convert(String value) {
            return switch (targetType) {
                case "STRING" -> value;
                case "INTEGER", "INT" -> truncate(value).intValueExact();
                case "LONG" -> truncate(value).longValueExact();
                case "DOUBLE" -> {
                    double result = Double.parseDouble(value);
                    if (!Double.isFinite(result)) {
                        throw new ArithmeticException("DOUBLE out of range");
                    }
                    yield result;
                }
                case "FLOAT" -> {
                    float result = Float.parseFloat(value);
                    if (!Float.isFinite(result)) {
                        throw new ArithmeticException("FLOAT out of range");
                    }
                    yield result;
                }
                case "BOOLEAN" -> {
                    if ("true".equalsIgnoreCase(value) || "1".equals(value)) {
                        yield true;
                    }
                    if ("false".equalsIgnoreCase(value) || "0".equals(value) || onError == OnError.KEEP_ORIGINAL) {
                        // Legacy CAST treated unrecognised boolean strings as false.
                        yield false;
                    }
                    throw new IllegalArgumentException("Invalid boolean");
                }
                case "DATE" -> {
                    ParsePosition position = new ParsePosition(0);
                    Date date = dateFormat.parse(value, position);
                    if (date == null || position.getIndex() != value.length()) {
                        throw new IllegalArgumentException("Invalid date");
                    }
                    yield date;
                }
                default -> throw new IllegalArgumentException("Unsupported targetType");
            };
        }

        private static BigDecimal truncate(String value) {
            BigDecimal number = new BigDecimal(value);
            // Bound the exponent before setScale can materialize a huge power of ten.
            long integerDigits = (long) number.precision() - number.scale();
            if (number.signum() == 0 || integerDigits <= 0) {
                return BigDecimal.ZERO;
            }
            if (integerDigits > 19) {
                throw new ArithmeticException("Integer out of range");
            }
            return number.setScale(0, RoundingMode.DOWN);
        }
    }

    public record Serialize(boolean ignoreNullFields, SimpleDateFormat dateFormat) implements Serializable {
    }

    public static Cast parseCast(JsonNode config) {
        TextTransformConfig.requireObject(config);
        String type = config.path("targetType").asText("STRING").strip().toUpperCase(Locale.ROOT);
        switch (type) {
            case "STRING", "INTEGER", "INT", "LONG", "DOUBLE", "FLOAT", "BOOLEAN", "DATE" -> { }
            default -> throw new IllegalArgumentException("Unsupported targetType");
        }
        OnError policy = onError(config);
        SimpleDateFormat format = dateFormat(config, "DATE".equals(type) ? "yyyy-MM-dd" : null);
        Cast cast = new Cast(type, policy, null, format);
        if (policy != OnError.USE_DEFAULT) {
            return cast;
        }
        JsonNode value = config.path("defaultValue");
        if (!value.isValueNode() || value.isNull()) {
            throw new IllegalArgumentException("defaultValue must be a scalar when onError is USE_DEFAULT");
        }
        try {
            return new Cast(type, policy, cast.convert(value.asText()), format);
        } catch (IllegalArgumentException | ArithmeticException invalid) {
            throw new IllegalArgumentException("defaultValue cannot be converted to " + type);
        }
    }

    public static OnError parseDeserialize(JsonNode config) {
        TextTransformConfig.requireObject(config);
        OnError policy = onError(config);
        if (policy == OnError.USE_DEFAULT) {
            throw new IllegalArgumentException("onError must be KEEP_ORIGINAL, SET_NULL or FAIL");
        }
        return policy;
    }

    public static Serialize parseSerialize(JsonNode config) {
        TextTransformConfig.requireObject(config);
        if (config.hasNonNull("ignoreNullFields") && !config.get("ignoreNullFields").isBoolean()) {
            throw new IllegalArgumentException("ignoreNullFields must be a boolean");
        }
        return new Serialize(config.path("ignoreNullFields").asBoolean(false), dateFormat(config, null));
    }

    private static OnError onError(JsonNode config) {
        try {
            return OnError.valueOf(config.path("onError").asText("KEEP_ORIGINAL").strip().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("Unsupported onError policy");
        }
    }

    private static SimpleDateFormat dateFormat(JsonNode config, String fallback) {
        if (config.hasNonNull("dateFormat") && !config.get("dateFormat").isTextual()) {
            throw new IllegalArgumentException("dateFormat must be a string");
        }
        String pattern = config.path("dateFormat").asText("");
        if (pattern.isBlank()) {
            pattern = fallback;
        }
        if (pattern == null) {
            return null;
        }
        try {
            SimpleDateFormat format = new SimpleDateFormat(pattern, Locale.ROOT);
            format.setLenient(false);
            format.setTimeZone(TimeZone.getTimeZone("UTC"));
            return format;
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("Invalid dateFormat pattern");
        }
    }
}

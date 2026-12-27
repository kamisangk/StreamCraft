package com.streamcraft.shared.streamjoin;

import static com.streamcraft.shared.transforms.TransformConfigValues.booleanValue;
import static com.streamcraft.shared.transforms.TransformConfigValues.enumValue;
import static com.streamcraft.shared.transforms.TransformConfigValues.longValue;
import static com.streamcraft.shared.transforms.TransformConfigValues.text;

import com.fasterxml.jackson.databind.JsonNode;
import com.streamcraft.shared.streamjoin.StreamJoinConfig.JoinType;
import com.streamcraft.shared.streamjoin.StreamJoinConfig.MissingStrategy;
import com.streamcraft.shared.streamjoin.StreamJoinConfig.TimeMode;
import com.streamcraft.shared.streamjoin.StreamJoinConfig.TimeUnit;
import com.streamcraft.shared.validation.ConfigValidationError;
import java.util.function.BiFunction;
import java.util.function.Function;

public final class StreamJoinConfigParser {

    private StreamJoinConfigParser() {
    }

    public static StreamJoinConfig parse(JsonNode config, Function<String, IllegalArgumentException> error) {
        return parseValidated(config, validationError -> error.apply(validationError.defaultMessage()));
    }

    public static StreamJoinConfig parseValidated(JsonNode config, ValidationErrorFactory error) {
        BiFunction<String, String, IllegalArgumentException> unsupported =
                (name, value) -> error.apply(ValidationError.unsupportedValue(name, value));
        Function<String, IllegalArgumentException> integerRequired =
                name -> error.apply(ValidationError.integerRequired(name));
        String leftKeyField = text(config, "leftKeyField", "");
        if (leftKeyField.isBlank()) {
            throw error.apply(ValidationError.leftKeyFieldRequired());
        }
        String rightKeyField = text(config, "rightKeyField", "");
        if (rightKeyField.isBlank()) {
            throw error.apply(ValidationError.rightKeyFieldRequired());
        }
        String targetField = text(config, "targetField", "");
        if (targetField.isBlank()) {
            throw error.apply(ValidationError.targetFieldRequired());
        }

        long windowBefore = longValue(config, "windowBefore", 0L, integerRequired);
        if (windowBefore < 0) {
            throw error.apply(ValidationError.windowBeforeNonNegative());
        }
        long windowAfter = longValue(config, "windowAfter", 0L, integerRequired);
        if (windowAfter < 0) {
            throw error.apply(ValidationError.windowAfterNonNegative());
        }
        if (windowBefore == 0L && windowAfter == 0L) {
            throw error.apply(ValidationError.windowRangeRequired());
        }

        long watermarkDelay = longValue(config, "watermarkDelay", 30L, integerRequired);
        if (watermarkDelay < 0) {
            throw error.apply(ValidationError.watermarkDelayNonNegative());
        }

        JsonNode lateDataStrategy = config.path("lateDataStrategy");
        if (!lateDataStrategy.isMissingNode() && !lateDataStrategy.isNull()
                && !"DROP".equalsIgnoreCase(lateDataStrategy.asText().trim())) {
            throw error.apply(ValidationError.unsupportedValue("lateDataStrategy", lateDataStrategy.toString()));
        }
        long idleTimeoutSeconds = longValue(config, "idleTimeoutSeconds", 0L, integerRequired);
        if (idleTimeoutSeconds < 0 || idleTimeoutSeconds > Long.MAX_VALUE / 1_000_000_000L) {
            throw error.apply(ValidationError.unsupportedValue("idleTimeoutSeconds", Long.toString(idleTimeoutSeconds)));
        }
        long maxRecordsPerKey = longValue(config, "maxRecordsPerKey", 0L, integerRequired);
        if (maxRecordsPerKey < 0) {
            throw error.apply(ValidationError.unsupportedValue("maxRecordsPerKey", Long.toString(maxRecordsPerKey)));
        }

        TimeUnit unit = enumValue(config, "timeUnit", TimeUnit.SECONDS, unsupported);
        long maximum = Long.MAX_VALUE / unit.millisPerUnit();
        if (windowBefore > maximum) {
            throw error.apply(ValidationError.unsupportedValue("windowBefore", Long.toString(windowBefore)));
        }
        if (windowAfter > maximum) {
            throw error.apply(ValidationError.unsupportedValue("windowAfter", Long.toString(windowAfter)));
        }
        if (watermarkDelay > maximum) {
            throw error.apply(ValidationError.unsupportedValue("watermarkDelay", Long.toString(watermarkDelay)));
        }
        return new StreamJoinConfig(
                leftKeyField,
                rightKeyField,
                targetField,
                enumValue(config, "joinType", JoinType.LEFT, unsupported),
                enumValue(config, "missingStrategy", MissingStrategy.KEEP_ORIGINAL, unsupported),
                booleanValue(config, "overwriteTargetField", false),
                enumValue(config, "timeMode", TimeMode.PROCESSING_TIME, unsupported),
                unit,
                windowBefore,
                windowAfter,
                watermarkDelay,
                idleTimeoutSeconds,
                maxRecordsPerKey);
    }

    @FunctionalInterface
    public interface ValidationErrorFactory {
        IllegalArgumentException apply(ValidationError error);
    }

    public record ValidationError(String messageKey, String defaultMessage, Object... args)
            implements ConfigValidationError {

        static ValidationError leftKeyFieldRequired() {
            return new ValidationError(
                    "pipeline.validation.streamJoin.leftKeyFieldRequired",
                    "Stream join config leftKeyField is required.");
        }

        static ValidationError rightKeyFieldRequired() {
            return new ValidationError(
                    "pipeline.validation.streamJoin.rightKeyFieldRequired",
                    "Stream join config rightKeyField is required.");
        }

        static ValidationError targetFieldRequired() {
            return new ValidationError(
                    "pipeline.validation.streamJoin.targetFieldRequired",
                    "Stream join config targetField is required.");
        }

        static ValidationError windowBeforeNonNegative() {
            return new ValidationError(
                    "pipeline.validation.streamJoin.windowBeforeNonNegative",
                    "Stream join config windowBefore must be greater than or equal to 0.");
        }

        static ValidationError windowAfterNonNegative() {
            return new ValidationError(
                    "pipeline.validation.streamJoin.windowAfterNonNegative",
                    "Stream join config windowAfter must be greater than or equal to 0.");
        }

        static ValidationError windowRangeRequired() {
            return new ValidationError(
                    "pipeline.validation.streamJoin.windowRangeRequired",
                    "Stream join config windowBefore and windowAfter cannot both be 0.");
        }

        static ValidationError watermarkDelayNonNegative() {
            return new ValidationError(
                    "pipeline.validation.streamJoin.watermarkDelayNonNegative",
                    "Stream join config watermarkDelay must be greater than or equal to 0.");
        }

        static ValidationError integerRequired(String fieldName) {
            return new ValidationError(
                    "pipeline.validation.streamJoin.integerRequired",
                    "Stream join config " + fieldName + " must be a valid integer.",
                    fieldName);
        }

        static ValidationError unsupportedValue(String fieldName, String value) {
            return new ValidationError(
                    "pipeline.validation.streamJoin.unsupportedValue",
                    "Stream join config " + fieldName + " has unsupported value: " + value,
                    fieldName,
                    value);
        }
    }
}

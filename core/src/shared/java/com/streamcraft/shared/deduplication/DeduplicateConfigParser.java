package com.streamcraft.shared.deduplication;

import static com.streamcraft.shared.transforms.TransformConfigValues.enumValue;
import static com.streamcraft.shared.transforms.TransformConfigValues.longValue;
import static com.streamcraft.shared.transforms.TransformConfigValues.parseEnum;
import static com.streamcraft.shared.transforms.TransformConfigValues.text;
import static com.streamcraft.shared.transforms.TransformConfigValues.textArray;

import com.fasterxml.jackson.databind.JsonNode;
import com.streamcraft.shared.deduplication.DeduplicateConfig.DuplicateStrategy;
import com.streamcraft.shared.deduplication.DeduplicateConfig.KeepStrategy;
import com.streamcraft.shared.deduplication.DeduplicateConfig.LateDataStrategy;
import com.streamcraft.shared.deduplication.DeduplicateConfig.TimeMode;
import com.streamcraft.shared.validation.ConfigValidationError;
import java.util.List;
import java.util.function.BiFunction;
import java.util.function.Function;

public final class DeduplicateConfigParser {

    private DeduplicateConfigParser() {
    }

    public static DeduplicateConfig parse(JsonNode config, Function<String, IllegalArgumentException> error) {
        return parseValidated(config, validationError -> error.apply(validationError.defaultMessage()));
    }

    public static DeduplicateConfig parseValidated(JsonNode config, ValidationErrorFactory error) {
        BiFunction<String, String, IllegalArgumentException> unsupported =
                (name, value) -> error.apply(ValidationError.unsupportedValue(name, value));
        Function<String, IllegalArgumentException> integerRequired =
                name -> error.apply(ValidationError.integerRequired(name));
        List<String> keyFields = textArray(config, "keyFields");
        TimeMode timeMode = enumValue(config, "timeMode", TimeMode.PROCESSING_TIME, unsupported);
        KeepStrategy keepStrategy = enumValue(config, "keepStrategy",
                timeMode == TimeMode.EVENT_TIME ? KeepStrategy.EVENT_TIME_LATEST : KeepStrategy.FIRST, unsupported);
        DuplicateStrategy duplicateStrategy = enumValue(config, "duplicateStrategy", DuplicateStrategy.DISCARD, unsupported);

        if (keyFields.isEmpty()) {
            throw error.apply(ValidationError.keyFieldsRequired());
        }
        Long ttlSeconds = optionalLong(config, "ttlSeconds", integerRequired);
        Long windowSeconds = optionalLong(config, "windowSeconds", integerRequired);
        Long watermarkDelaySeconds = optionalLong(config, "watermarkDelaySeconds", integerRequired);
        String eventTimeField = text(config, "eventTimeField", "");
        String strategyField = config.hasNonNull("onLateData") ? "onLateData" : "lateDataStrategy";
        String strategy = text(config, strategyField, "DISCARD");
        LateDataStrategy lateDataStrategy = "DROP".equalsIgnoreCase(strategy)
                ? LateDataStrategy.DISCARD : parseEnum(strategy, LateDataStrategy.class, strategyField, unsupported);
        long idleTimeoutSeconds = longValue(config, "idleTimeoutSeconds", 0L, integerRequired);
        if (idleTimeoutSeconds < 0 || idleTimeoutSeconds > Long.MAX_VALUE / 1_000_000_000L) {
            throw error.apply(ValidationError.unsupportedValue("idleTimeoutSeconds", Long.toString(idleTimeoutSeconds)));
        }

        if (timeMode == TimeMode.PROCESSING_TIME) {
            if (ttlSeconds == null || ttlSeconds <= 0) {
                throw error.apply(ValidationError.ttlSecondsPositive());
            }
            if (ttlSeconds > Long.MAX_VALUE / 1000) {
                throw error.apply(ValidationError.unsupportedValue("ttlSeconds", ttlSeconds.toString()));
            }
            if (keepStrategy == KeepStrategy.EVENT_TIME_LATEST) {
                throw error.apply(ValidationError.unsupportedValue("keepStrategy", keepStrategy.name()));
            }
            return new DeduplicateConfig(
                    keyFields,
                    timeMode,
                    ttlSeconds,
                    keepStrategy,
                    duplicateStrategy,
                    eventTimeField,
                    windowSeconds,
                    watermarkDelaySeconds,
                    lateDataStrategy,
                    idleTimeoutSeconds);
        }

        if (eventTimeField.isBlank()) {
            throw error.apply(ValidationError.eventTimeFieldRequired());
        }
        if (windowSeconds == null || windowSeconds <= 0) {
            throw error.apply(ValidationError.windowSecondsPositive());
        }
        if (watermarkDelaySeconds == null || watermarkDelaySeconds < 0) {
            throw error.apply(ValidationError.watermarkDelaySecondsNonNegative());
        }
        if (windowSeconds > Long.MAX_VALUE / 1000) {
            throw error.apply(ValidationError.unsupportedValue("windowSeconds", windowSeconds.toString()));
        }
        if (watermarkDelaySeconds > Long.MAX_VALUE / 1000) {
            throw error.apply(ValidationError.unsupportedValue("watermarkDelaySeconds", watermarkDelaySeconds.toString()));
        }
        return new DeduplicateConfig(
                keyFields,
                timeMode,
                ttlSeconds == null ? 0 : ttlSeconds,
                keepStrategy,
                duplicateStrategy,
                eventTimeField,
                windowSeconds,
                watermarkDelaySeconds,
                lateDataStrategy,
                idleTimeoutSeconds);
    }

    private static Long optionalLong(
            JsonNode config, String fieldName, Function<String, IllegalArgumentException> integerRequired) {
        JsonNode value = config == null ? null : config.path(fieldName);
        if (value == null || value.isMissingNode() || value.isNull() || value.asText("").isBlank()) {
            return null;
        }
        return longValue(config, fieldName, 0L, integerRequired);
    }

    @FunctionalInterface
    public interface ValidationErrorFactory {
        IllegalArgumentException apply(ValidationError error);
    }

    public record ValidationError(String messageKey, String defaultMessage, Object... args)
            implements ConfigValidationError {

        static ValidationError keyFieldsRequired() {
            return new ValidationError(
                    "pipeline.validation.deduplicate.keyFieldsRequired",
                    "Deduplicate config keyFields must contain at least one field.");
        }

        static ValidationError ttlSecondsPositive() {
            return new ValidationError(
                    "pipeline.validation.deduplicate.ttlSecondsPositive",
                    "Deduplicate config ttlSeconds must be greater than 0.");
        }

        static ValidationError eventTimeFieldRequired() {
            return new ValidationError(
                    "pipeline.validation.deduplicate.eventTimeFieldRequired",
                    "Deduplicate config eventTimeField is required when timeMode is EVENT_TIME.");
        }

        static ValidationError windowSecondsPositive() {
            return new ValidationError(
                    "pipeline.validation.deduplicate.windowSecondsPositive",
                    "Deduplicate config windowSeconds must be greater than 0.");
        }

        static ValidationError watermarkDelaySecondsNonNegative() {
            return new ValidationError(
                    "pipeline.validation.deduplicate.watermarkDelaySecondsNonNegative",
                    "Deduplicate config watermarkDelaySeconds must be greater than or equal to 0.");
        }

        static ValidationError integerRequired(String fieldName) {
            return new ValidationError(
                    "pipeline.validation.deduplicate.integerRequired",
                    "Deduplicate config " + fieldName + " must be a valid integer.",
                    fieldName);
        }

        static ValidationError unsupportedValue(String fieldName, String value) {
            return new ValidationError(
                    "pipeline.validation.deduplicate.unsupportedValue",
                    "Deduplicate config " + fieldName + " has unsupported value: " + value,
                    fieldName,
                    value);
        }
    }
}

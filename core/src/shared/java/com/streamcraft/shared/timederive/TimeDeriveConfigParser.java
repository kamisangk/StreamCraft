package com.streamcraft.shared.timederive;

import static com.streamcraft.shared.transforms.TransformConfigValues.enumValue;
import static com.streamcraft.shared.transforms.TransformConfigValues.text;

import com.fasterxml.jackson.databind.JsonNode;
import com.streamcraft.shared.timederive.TimeDeriveConfig.Derivation;
import com.streamcraft.shared.timederive.TimeDeriveConfig.DerivationType;
import com.streamcraft.shared.timederive.TimeDeriveConfig.ParseErrorStrategy;
import com.streamcraft.shared.timederive.TimeDeriveConfig.SourceFormat;
import com.streamcraft.shared.validation.ConfigValidationError;
import java.time.DateTimeException;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Function;

public final class TimeDeriveConfigParser {

    private TimeDeriveConfigParser() {
    }

    public static TimeDeriveConfig parse(JsonNode config, Function<String, IllegalArgumentException> error) {
        return parseValidated(config, validationError -> error.apply(validationError.defaultMessage()));
    }

    public static TimeDeriveConfig parseValidated(JsonNode config, ValidationErrorFactory error) {
        BiFunction<String, String, IllegalArgumentException> unsupported =
                (name, value) -> error.apply(ValidationError.unsupportedValue(name, value));
        String sourceField = text(config, "sourceField", "");
        if (sourceField.isBlank()) {
            throw error.apply(ValidationError.sourceFieldRequired());
        }

        SourceFormat sourceFormat = enumValue(config, "sourceFormat", SourceFormat.AUTO, unsupported);
        String sourcePattern = text(config, "sourcePattern", "");
        if (sourceFormat == SourceFormat.PATTERN && sourcePattern.isBlank()) {
            throw error.apply(ValidationError.patternRequired());
        }
        validatePattern(sourcePattern, error);

        String sourceTimeZone = text(config, "sourceTimeZone", "UTC");
        validateZone(sourceTimeZone, error);
        String outputTimeZone = text(config, "outputTimeZone", "UTC");
        validateZone(outputTimeZone, error);
        ParseErrorStrategy parseErrorStrategy = enumValue(
                config, "parseErrorStrategy", ParseErrorStrategy.KEEP_ORIGINAL, unsupported);

        List<Derivation> derivations = derivations(config, error);
        if (derivations.isEmpty()) {
            throw error.apply(ValidationError.derivationsRequired());
        }

        return new TimeDeriveConfig(
                sourceField,
                sourceFormat,
                sourcePattern,
                sourceTimeZone,
                outputTimeZone,
                parseErrorStrategy,
                derivations);
    }

    private static List<Derivation> derivations(JsonNode config, ValidationErrorFactory error) {
        BiFunction<String, String, IllegalArgumentException> unsupported =
                (name, value) -> error.apply(ValidationError.unsupportedValue(name, value));
        JsonNode value = config == null ? null : config.path("derivations");
        if (value == null || !value.isArray()) {
            return List.of();
        }

        List<Derivation> result = new ArrayList<>();
        Set<String> outputFields = new HashSet<>();
        for (JsonNode item : value) {
            String outputField = text(item, "outputField", "");
            if (outputField.isBlank()) {
                throw error.apply(ValidationError.outputFieldRequired());
            }
            if (!outputFields.add(outputField)) {
                throw error.apply(ValidationError.outputFieldUnique(outputField));
            }
            DerivationType type = enumValue(item, "type", DerivationType.DATE, unsupported);
            String pattern = text(item, "pattern", "");
            if (type == DerivationType.FORMAT && pattern.isBlank()) {
                throw error.apply(ValidationError.patternRequired());
            }
            validatePattern(pattern, error);
            result.add(new Derivation(outputField, type, pattern));
        }
        return result;
    }

    private static void validateZone(String zoneId, ValidationErrorFactory error) {
        try {
            ZoneId.of(zoneId);
        } catch (DateTimeException exception) {
            throw error.apply(ValidationError.invalidZoneId(zoneId));
        }
    }

    private static void validatePattern(String pattern, ValidationErrorFactory error) {
        if (pattern == null || pattern.isBlank()) {
            return;
        }
        try {
            DateTimeFormatter.ofPattern(pattern);
        } catch (IllegalArgumentException exception) {
            throw error.apply(ValidationError.invalidPattern(pattern));
        }
    }

    @FunctionalInterface
    public interface ValidationErrorFactory {
        IllegalArgumentException apply(ValidationError error);
    }

    public record ValidationError(String messageKey, String defaultMessage, Object... args)
            implements ConfigValidationError {

        static ValidationError sourceFieldRequired() {
            return new ValidationError(
                    "pipeline.validation.timeDerive.sourceFieldRequired",
                    "Time derive config sourceField is required.");
        }

        static ValidationError derivationsRequired() {
            return new ValidationError(
                    "pipeline.validation.timeDerive.derivationsRequired",
                    "Time derive config derivations must contain at least one item.");
        }

        static ValidationError outputFieldRequired() {
            return new ValidationError(
                    "pipeline.validation.timeDerive.outputFieldRequired",
                    "Time derive config derivation outputField is required.");
        }

        static ValidationError outputFieldUnique(String outputField) {
            return new ValidationError(
                    "pipeline.validation.timeDerive.outputFieldUnique",
                    "Time derive config derivation outputField must be unique: " + outputField,
                    outputField);
        }

        static ValidationError patternRequired() {
            return new ValidationError(
                    "pipeline.validation.timeDerive.patternRequired",
                    "Time derive config pattern is required for PATTERN or FORMAT.");
        }

        static ValidationError invalidPattern(String pattern) {
            return new ValidationError(
                    "pipeline.validation.timeDerive.invalidPattern",
                    "Time derive config pattern is invalid: " + pattern,
                    pattern);
        }

        static ValidationError invalidZoneId(String zoneId) {
            return new ValidationError(
                    "pipeline.validation.timeDerive.invalidZoneId",
                    "Time derive config zoneId is invalid: " + zoneId,
                    zoneId);
        }

        static ValidationError unsupportedValue(String fieldName, String value) {
            return new ValidationError(
                    "pipeline.validation.timeDerive.unsupportedValue",
                    "Time derive config " + fieldName + " has unsupported value: " + value,
                    fieldName,
                    value);
        }
    }
}

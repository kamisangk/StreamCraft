package com.streamcraft.shared.explode;

import static com.streamcraft.shared.transforms.TransformConfigValues.booleanValue;
import static com.streamcraft.shared.transforms.TransformConfigValues.text;

import com.fasterxml.jackson.databind.JsonNode;
import com.streamcraft.shared.validation.ConfigValidationError;
import java.util.function.Function;

public final class ExplodeConfigParser {

    private ExplodeConfigParser() {
    }

    public static ExplodeConfig parse(JsonNode config, Function<String, IllegalArgumentException> error) {
        return parseValidated(config, validationError -> error.apply(validationError.defaultMessage()));
    }

    public static ExplodeConfig parseValidated(JsonNode config, ValidationErrorFactory error) {
        String sourceField = text(config, "sourceField", "");
        if (sourceField.isBlank()) {
            throw error.apply(ValidationError.sourceFieldRequired());
        }

        String targetField = text(config, "targetField", "");
        if (targetField.isBlank()) {
            throw error.apply(ValidationError.targetFieldRequired());
        }

        return new ExplodeConfig(sourceField, targetField, booleanValue(config, "keepEmpty", false));
    }

    @FunctionalInterface
    public interface ValidationErrorFactory {
        IllegalArgumentException apply(ValidationError error);
    }

    public record ValidationError(String messageKey, String defaultMessage, Object... args)
            implements ConfigValidationError {

        static ValidationError sourceFieldRequired() {
            return new ValidationError(
                    "pipeline.validation.explode.sourceFieldRequired",
                    "Explode config sourceField is required.");
        }

        static ValidationError targetFieldRequired() {
            return new ValidationError(
                    "pipeline.validation.explode.targetFieldRequired",
                    "Explode config targetField is required.");
        }
    }
}

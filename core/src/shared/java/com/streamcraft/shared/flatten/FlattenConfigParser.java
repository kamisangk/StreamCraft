package com.streamcraft.shared.flatten;

import static com.streamcraft.shared.transforms.TransformConfigValues.booleanValue;
import static com.streamcraft.shared.transforms.TransformConfigValues.text;

import com.fasterxml.jackson.databind.JsonNode;
import com.streamcraft.shared.validation.ConfigValidationError;
import java.util.function.Function;

public final class FlattenConfigParser {

    private FlattenConfigParser() {
    }

    public static FlattenConfig parse(JsonNode config, Function<String, IllegalArgumentException> error) {
        return parseValidated(config, validationError -> error.apply(validationError.defaultMessage()));
    }

    public static FlattenConfig parseValidated(JsonNode config, ValidationErrorFactory error) {
        String sourceField = text(config, "sourceField", "");
        if (sourceField.isBlank()) {
            throw error.apply(ValidationError.sourceFieldRequired());
        }

        JsonNode delimiterNode = config == null ? null : config.get("delimiter");
        String delimiter = text(config, "delimiter", "_");
        if (delimiterNode != null && !delimiterNode.isMissingNode() && !delimiterNode.isNull() && delimiter.isBlank()) {
            throw error.apply(ValidationError.delimiterRequired());
        }

        return new FlattenConfig(
                sourceField,
                text(config, "targetPrefix", ""),
                delimiter,
                booleanValue(config, "removeSourceField", false));
    }

    @FunctionalInterface
    public interface ValidationErrorFactory {
        IllegalArgumentException apply(ValidationError error);
    }

    public record ValidationError(String messageKey, String defaultMessage, Object... args)
            implements ConfigValidationError {

        static ValidationError sourceFieldRequired() {
            return new ValidationError(
                    "pipeline.validation.flatten.sourceFieldRequired",
                    "Flatten config sourceField is required.");
        }

        static ValidationError delimiterRequired() {
            return new ValidationError(
                    "pipeline.validation.flatten.delimiterRequired",
                    "Flatten config delimiter must not be blank.");
        }
    }
}

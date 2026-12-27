package com.streamcraft.shared.eval;

import static com.streamcraft.shared.transforms.TransformConfigValues.enumValue;
import static com.streamcraft.shared.transforms.TransformConfigValues.text;

import com.fasterxml.jackson.databind.JsonNode;
import com.streamcraft.shared.eval.EvalConfig.ErrorStrategy;
import com.streamcraft.shared.eval.EvalConfig.OutputMode;
import com.streamcraft.shared.expression.SafeExpressionSupport;
import com.streamcraft.shared.validation.ConfigValidationError;
import java.util.function.BiFunction;
import java.util.function.Function;

public final class EvalConfigParser {

    private EvalConfigParser() {
    }

    public static EvalConfig parse(JsonNode config, Function<String, IllegalArgumentException> error) {
        return parseValidated(config, validationError -> error.apply(validationError.defaultMessage()));
    }

    public static EvalConfig parseValidated(JsonNode config, ValidationErrorFactory error) {
        BiFunction<String, String, IllegalArgumentException> unsupported =
                (name, value) -> error.apply(ValidationError.unsupportedValue(name, value));
        String targetField = text(config, "targetField", "");
        String expression = text(config, "expression", "");

        if (targetField.isBlank()) {
            throw error.apply(ValidationError.targetFieldRequired());
        }
        if (expression.isBlank()) {
            throw error.apply(ValidationError.expressionRequired());
        }

        SafeExpressionSupport.validate(expression, "Eval expression");
        return new EvalConfig(
                targetField,
                expression,
                enumValue(config, "outputMode", OutputMode.OVERWRITE, unsupported),
                enumValue(config, "errorStrategy", ErrorStrategy.KEEP_ORIGINAL, unsupported));
    }

    @FunctionalInterface
    public interface ValidationErrorFactory {
        IllegalArgumentException apply(ValidationError error);
    }

    public record ValidationError(String messageKey, String defaultMessage, Object... args)
            implements ConfigValidationError {

        static ValidationError targetFieldRequired() {
            return new ValidationError(
                    "pipeline.validation.eval.targetFieldRequired",
                    "Eval config targetField is required.");
        }

        static ValidationError expressionRequired() {
            return new ValidationError(
                    "pipeline.validation.eval.expressionRequired",
                    "Eval config expression is required.");
        }

        static ValidationError unsupportedValue(String fieldName, String value) {
            return new ValidationError(
                    "pipeline.validation.eval.unsupportedValue",
                    "Eval config " + fieldName + " has unsupported value: " + value,
                    fieldName,
                    value);
        }
    }
}

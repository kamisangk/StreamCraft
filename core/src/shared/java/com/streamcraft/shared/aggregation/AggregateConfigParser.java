package com.streamcraft.shared.aggregation;

import static com.streamcraft.shared.transforms.TransformConfigValues.enumValue;
import static com.streamcraft.shared.transforms.TransformConfigValues.intValue;
import static com.streamcraft.shared.transforms.TransformConfigValues.longValue;
import static com.streamcraft.shared.transforms.TransformConfigValues.parseEnum;
import static com.streamcraft.shared.transforms.TransformConfigValues.text;
import static com.streamcraft.shared.transforms.TransformConfigValues.textArray;

import com.fasterxml.jackson.databind.JsonNode;
import com.streamcraft.shared.aggregation.AggregateConfig.AggregationFunction;
import com.streamcraft.shared.aggregation.AggregateConfig.AggregationSpec;
import com.streamcraft.shared.aggregation.AggregateConfig.EventTimeUnit;
import com.streamcraft.shared.aggregation.AggregateConfig.Mode;
import com.streamcraft.shared.aggregation.AggregateConfig.OutputMode;
import com.streamcraft.shared.aggregation.AggregateConfig.SortDirection;
import com.streamcraft.shared.aggregation.AggregateConfig.TimeMode;
import com.streamcraft.shared.aggregation.AggregateConfig.TimeUnit;
import com.streamcraft.shared.aggregation.AggregateConfig.WindowType;
import com.streamcraft.shared.validation.ConfigValidationError;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Function;

public final class AggregateConfigParser {

    private AggregateConfigParser() {
    }

    public static AggregateConfig parse(JsonNode config, Function<String, IllegalArgumentException> error) {
        return parseValidated(config, validationError -> error.apply(validationError.defaultMessage()));
    }

    public static AggregateConfig parseValidated(JsonNode config, ValidationErrorFactory error) {
        BiFunction<String, String, IllegalArgumentException> unsupported =
                (name, value) -> error.apply(ValidationError.unsupportedValue(name, value));
        Function<String, IllegalArgumentException> integerRequired =
                name -> error.apply(ValidationError.integerRequired(name));
        Mode mode = enumValue(config, "mode", Mode.GLOBAL, unsupported);
        WindowType windowType = enumValue(config, "windowType", WindowType.TUMBLING_TIME, unsupported);
        TimeMode timeMode = enumValue(config, "timeMode", TimeMode.PROCESSING_TIME, unsupported);
        TimeUnit timeUnit = enumValue(config, "timeUnit", TimeUnit.SECONDS, unsupported);
        List<String> groupBy = textArray(config, "groupBy");
        long windowSize = longValue(config, "windowSize", 60, integerRequired);
        long windowSlide = longValue(config, "windowSlide", 10, integerRequired);
        long watermarkDelay = longValue(config, "watermarkDelay", 30, integerRequired);
        long allowedLateness = longValue(config, "allowedLateness", 0, integerRequired);
        int maxCollectSize = intValue(config, "maxCollectSize", 0, integerRequired);
        String eventTimeField = text(config, "eventTimeField", "");
        EventTimeUnit eventTimeUnit = enumValue(config, "eventTimeUnit", EventTimeUnit.MILLISECONDS, unsupported);
        OutputMode outputMode = enumValue(config, "outputMode", OutputMode.NESTED, unsupported);
        String windowStartField = text(config, "windowStartField", "windowStart");
        String windowEndField = text(config, "windowEndField", "windowEnd");
        long countWindowSize = longValue(config, "countWindowSize", 100, integerRequired);
        List<AggregationSpec> aggregations = aggregations(config, unsupported, integerRequired);

        if (mode == Mode.GROUPED && groupBy.isEmpty()) {
            throw error.apply(ValidationError.groupByRequired());
        }
        if (timeMode == TimeMode.EVENT_TIME && watermarkDelay < 0) {
            throw error.apply(ValidationError.watermarkDelayNonNegative());
        }
        if (allowedLateness < 0 || allowedLateness > Long.MAX_VALUE / 1000) {
            throw error.apply(ValidationError.unsupportedValue("allowedLateness", Long.toString(allowedLateness)));
        }
        if (maxCollectSize < 0) {
            throw error.apply(ValidationError.unsupportedValue("maxCollectSize", Integer.toString(maxCollectSize)));
        }
        if (windowType == WindowType.COUNT) {
            if (countWindowSize <= 0) {
                throw error.apply(ValidationError.positive("countWindowSize"));
            }
        } else {
            if (windowSize <= 0) {
                throw error.apply(ValidationError.positive("windowSize"));
            }
            long maximum = Long.MAX_VALUE / timeUnit.millisPerUnit();
            if (windowSize > maximum) {
                throw error.apply(ValidationError.unsupportedValue("windowSize", Long.toString(windowSize)));
            }
            if (timeMode == TimeMode.EVENT_TIME && watermarkDelay > maximum) {
                throw error.apply(ValidationError.unsupportedValue("watermarkDelay", Long.toString(watermarkDelay)));
            }
            if (windowType == WindowType.SLIDING_TIME) {
                if (windowSlide <= 0) {
                    throw error.apply(ValidationError.positive("windowSlide"));
                }
                if (windowSlide > windowSize) {
                    throw error.apply(ValidationError.windowSlideMaxWindowSize());
                }
            }
        }
        if (aggregations.isEmpty()) {
            throw error.apply(ValidationError.aggregationsRequired());
        }

        Set<String> outputFields = new HashSet<>();
        for (AggregationSpec aggregation : aggregations) {
            if (aggregation.outputField() == null || aggregation.outputField().isBlank()) {
                throw error.apply(ValidationError.outputFieldRequired());
            }
            if (!outputFields.add(aggregation.outputField())) {
                throw error.apply(ValidationError.outputFieldUnique(aggregation.outputField()));
            }
            if (aggregation.function() != AggregationFunction.COUNT
                    && (aggregation.field() == null || aggregation.field().isBlank())) {
                throw error.apply(ValidationError.aggregationFieldRequired(aggregation.function().name()));
            }
            if (aggregation.function() == AggregationFunction.TOP_N && aggregation.limit() <= 0) {
                throw error.apply(ValidationError.positive("limit"));
            }
        }

        return new AggregateConfig(
                mode,
                groupBy,
                windowType,
                timeMode,
                timeUnit,
                windowSize,
                windowSlide,
                watermarkDelay,
                allowedLateness,
                maxCollectSize,
                eventTimeField,
                eventTimeUnit,
                outputMode,
                windowStartField,
                windowEndField,
                countWindowSize,
                aggregations);
    }

    private static List<AggregationSpec> aggregations(
            JsonNode config,
            BiFunction<String, String, IllegalArgumentException> unsupported,
            Function<String, IllegalArgumentException> integerRequired) {
        JsonNode aggregations = config == null ? null : config.path("aggregations");
        if (aggregations == null || !aggregations.isArray()) {
            return List.of();
        }

        List<AggregationSpec> result = new ArrayList<>();
        for (JsonNode item : aggregations) {
            AggregationFunction function = parseEnum(
                    text(item, "function", ""), AggregationFunction.class, "function", unsupported);
            result.add(new AggregationSpec(
                    function,
                    text(item, "field", ""),
                    text(item, "outputField", ""),
                    text(item, "sortField", ""),
                    enumValue(item, "sortDirection", SortDirection.DESC, unsupported),
                    intValue(item, "limit", intValue(item, "topNSize", 10, integerRequired), integerRequired)));
        }
        return result;
    }

    @FunctionalInterface
    public interface ValidationErrorFactory {
        IllegalArgumentException apply(ValidationError error);
    }

    public record ValidationError(String messageKey, String defaultMessage, Object... args)
            implements ConfigValidationError {

        static ValidationError unsupportedValue(String fieldName, String value) {
            return new ValidationError(
                    "pipeline.validation.aggregate.unsupportedValue",
                    "Aggregate config " + fieldName + " has unsupported value: " + value,
                    fieldName,
                    value);
        }

        static ValidationError groupByRequired() {
            return new ValidationError(
                    "pipeline.validation.aggregate.groupByRequired",
                    "Aggregate config groupBy is required when mode is GROUPED.");
        }

        static ValidationError watermarkDelayNonNegative() {
            return new ValidationError(
                    "pipeline.validation.aggregate.watermarkDelayNonNegative",
                    "Aggregate config watermarkDelay must be greater than or equal to 0.");
        }

        static ValidationError positive(String fieldName) {
            return new ValidationError(
                    "pipeline.validation.aggregate.positive",
                    "Aggregate config " + fieldName + " must be greater than 0.",
                    fieldName);
        }

        static ValidationError windowSlideMaxWindowSize() {
            return new ValidationError(
                    "pipeline.validation.aggregate.windowSlideMaxWindowSize",
                    "Aggregate config windowSlide must be less than or equal to windowSize.");
        }

        static ValidationError aggregationsRequired() {
            return new ValidationError(
                    "pipeline.validation.aggregate.aggregationsRequired",
                    "Aggregate config aggregations must contain at least one item.");
        }

        static ValidationError outputFieldRequired() {
            return new ValidationError(
                    "pipeline.validation.aggregate.outputFieldRequired",
                    "Aggregate config aggregation outputField is required.");
        }

        static ValidationError outputFieldUnique(String outputField) {
            return new ValidationError(
                    "pipeline.validation.aggregate.outputFieldUnique",
                    "Aggregate config aggregation outputField must be unique: " + outputField,
                    outputField);
        }

        static ValidationError aggregationFieldRequired(String function) {
            return new ValidationError(
                    "pipeline.validation.aggregate.aggregationFieldRequired",
                    "Aggregate config aggregation field is required for " + function + ".",
                    function);
        }

        static ValidationError integerRequired(String fieldName) {
            return new ValidationError(
                    "pipeline.validation.aggregate.integerRequired",
                    "Aggregate config " + fieldName + " must be a valid integer.",
                    fieldName);
        }
    }
}

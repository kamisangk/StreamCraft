package com.streamcraft.shared.route;

import static com.streamcraft.shared.transforms.TransformConfigValues.booleanValue;
import static com.streamcraft.shared.transforms.TransformConfigValues.enumValue;
import static com.streamcraft.shared.transforms.TransformConfigValues.text;

import com.fasterxml.jackson.databind.JsonNode;
import com.streamcraft.shared.expression.SafeExpressionSupport;
import com.streamcraft.shared.route.RouteConfig.MatchMode;
import com.streamcraft.shared.route.RouteConfig.RouteRule;
import com.streamcraft.shared.validation.ConfigValidationError;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Function;

public final class RouteConfigParser {

    private RouteConfigParser() {
    }

    public static RouteConfig parse(JsonNode config, Function<String, IllegalArgumentException> error) {
        return parseValidated(config, validationError -> error.apply(validationError.defaultMessage()));
    }

    public static RouteConfig parseValidated(JsonNode config, ValidationErrorFactory error) {
        BiFunction<String, String, IllegalArgumentException> unsupported =
                (name, value) -> error.apply(ValidationError.unsupportedValue(name, value));
        MatchMode matchMode = enumValue(config, "matchMode", MatchMode.FIRST_MATCH, unsupported);
        boolean includeUnmatched = booleanValue(config, "includeUnmatched", true);
        String unmatchedPort = text(config, "unmatchedPort", "unmatched");
        validatePortId(unmatchedPort, error);
        List<RouteRule> routes = routes(config, error);
        if (routes.isEmpty()) {
            throw error.apply(ValidationError.routesRequired());
        }
        return new RouteConfig(matchMode, routes, includeUnmatched, unmatchedPort);
    }

    public static Set<String> outputPorts(JsonNode config, Function<String, IllegalArgumentException> error) {
        RouteConfig routeConfig = parse(config, error);
        Set<String> ports = new HashSet<>();
        routeConfig.routes().forEach(route -> ports.add(route.portId()));
        if (routeConfig.includeUnmatched()) {
            ports.add(routeConfig.unmatchedPort());
        }
        return Set.copyOf(ports);
    }

    private static List<RouteRule> routes(JsonNode config, ValidationErrorFactory error) {
        JsonNode value = config == null ? null : config.path("routes");
        if (value == null || !value.isArray()) {
            return List.of();
        }
        List<RouteRule> result = new ArrayList<>();
        Set<String> portIds = new HashSet<>();
        for (JsonNode item : value) {
            String portId = text(item, "portId", "");
            String condition = text(item, "condition", "");
            validatePortId(portId, error);
            if (!portIds.add(portId)) {
                throw error.apply(ValidationError.portIdUnique(portId));
            }
            if (condition.isBlank()) {
                throw error.apply(ValidationError.conditionRequired());
            }
            SafeExpressionSupport.validate(condition, "Route condition");
            result.add(new RouteRule(portId, condition));
        }
        return result;
    }

    private static void validatePortId(String portId, ValidationErrorFactory error) {
        if (portId == null || !portId.matches("[A-Za-z0-9_-]+")) {
            throw error.apply(ValidationError.invalidPortId(portId));
        }
    }

    @FunctionalInterface
    public interface ValidationErrorFactory {
        IllegalArgumentException apply(ValidationError error);
    }

    public record ValidationError(String messageKey, String defaultMessage, Object... args)
            implements ConfigValidationError {

        static ValidationError routesRequired() {
            return new ValidationError(
                    "pipeline.validation.route.routesRequired",
                    "Route config routes must contain at least one item.");
        }

        static ValidationError conditionRequired() {
            return new ValidationError(
                    "pipeline.validation.route.conditionRequired",
                    "Route config condition is required.");
        }

        static ValidationError invalidPortId(String portId) {
            return new ValidationError(
                    "pipeline.validation.route.invalidPortId",
                    "Route config portId is invalid: " + portId,
                    portId);
        }

        static ValidationError portIdUnique(String portId) {
            return new ValidationError(
                    "pipeline.validation.route.portIdUnique",
                    "Route config portId must be unique: " + portId,
                    portId);
        }

        static ValidationError unsupportedValue(String fieldName, String value) {
            return new ValidationError(
                    "pipeline.validation.route.unsupportedValue",
                    "Route config " + fieldName + " has unsupported value: " + value,
                    fieldName,
                    value);
        }
    }
}

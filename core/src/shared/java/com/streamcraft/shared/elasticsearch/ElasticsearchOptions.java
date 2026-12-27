package com.streamcraft.shared.elasticsearch;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.function.Function;

record ElasticsearchOptions(int connectTimeoutMillis, int requestTimeoutMillis, int retryBackoffMillis) {
    static final int CONNECT_TIMEOUT_MILLIS = 10_000;
    static final int REQUEST_TIMEOUT_MILLIS = 30_000;
    static final int RETRY_BACKOFF_MILLIS = 1_000;

    static ElasticsearchOptions parse(JsonNode config, Function<String, IllegalArgumentException> positiveError,
            Function<String, IllegalArgumentException> nonNegativeError) {
        return new ElasticsearchOptions(
                number(config, "connectTimeoutMillis", CONNECT_TIMEOUT_MILLIS, 1, positiveError),
                number(config, "requestTimeoutMillis", REQUEST_TIMEOUT_MILLIS, 1, positiveError),
                number(config, "retryBackoffMillis", RETRY_BACKOFF_MILLIS, 0, nonNegativeError));
    }

    static int number(JsonNode config, String key, int fallback, int minimum,
            Function<String, IllegalArgumentException> error) {
        if (!config.hasNonNull(key)) {
            return fallback;
        }
        int value;
        try {
            value = Integer.parseInt(config.get(key).asText().trim());
        } catch (NumberFormatException invalid) {
            throw error.apply(key);
        }
        if (value < minimum) {
            throw error.apply(key);
        }
        return value;
    }
}

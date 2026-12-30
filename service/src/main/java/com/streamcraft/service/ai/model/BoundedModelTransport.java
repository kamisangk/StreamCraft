package com.streamcraft.service.ai.model;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.langchain4j.http.client.HttpClient;
import dev.langchain4j.http.client.HttpClientBuilder;
import dev.langchain4j.http.client.HttpRequest;
import dev.langchain4j.http.client.SuccessfulHttpResponse;
import dev.langchain4j.http.client.sse.ServerSentEventListener;
import dev.langchain4j.http.client.sse.ServerSentEventParser;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse.BodyHandlers;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.Map;

/** Bound response bytes before SDK deserialization, even for chunked replies. */
final class BoundedModelTransport implements HttpClient, HttpClientBuilder {
    private static final int MAX_BYTES = 16 * 1024;
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private final Duration timeout;
    private final java.net.http.HttpClient client;

    BoundedModelTransport(Duration timeout) {
        this.timeout = timeout;
        client = java.net.http.HttpClient.newBuilder().connectTimeout(timeout)
                .followRedirects(java.net.http.HttpClient.Redirect.NEVER).build();
    }

    @Override
    public SuccessfulHttpResponse execute(HttpRequest request) {
        var builder = java.net.http.HttpRequest.newBuilder(URI.create(request.url()))
                .timeout(timeout).POST(BodyPublishers.ofString(request.body()));
        request.headers().forEach((key, values) -> values.forEach(value -> builder.header(key, value)));
        try {
            var response = client.send(builder.build(), BodyHandlers.ofInputStream());
            try (var input = response.body()) {
                if (response.statusCode() != 200) {
                    throw new TransportFailure("UNAVAILABLE");
                }
                byte[] bytes = input.readNBytes(MAX_BYTES + 1);
                validate(bytes);
                return SuccessfulHttpResponse.builder().statusCode(200)
                        .headers(Map.of("Content-Type", java.util.List.of("application/json"))).body(bytes).build();
            }
        } catch (HttpTimeoutException ignored) {
            throw new TransportFailure("TIMEOUT");
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
            throw new TransportFailure("UNAVAILABLE");
        } catch (IOException ignored) {
            throw new TransportFailure("UNAVAILABLE");
        }
    }

    private static void validate(byte[] bytes) {
        if (bytes.length <= MAX_BYTES) {
            try {
                var reply = JSON.readTree(bytes);
                var choices = reply.path("choices");
                var choice = choices.path(0);
                var message = choice.path("message");
                if (!reply.has("error") && choices.isArray() && choices.size() == 1
                        && "stop".equals(choice.path("finish_reason").textValue())
                        && "assistant".equals(message.path("role").textValue())
                        && !message.hasNonNull("tool_calls") && !message.hasNonNull("function_call")
                        && !message.hasNonNull("refusal") && message.path("content").isTextual()) {
                    return;
                }
            } catch (IOException ignored) {
                // Parser diagnostics may include the response body.
            }
        }
        throw new TransportFailure("INVALID_RESPONSE");
    }

    static final class TransportFailure extends RuntimeException {
        final String code;
        TransportFailure(String code) {
            this.code = code;
        }
    }

    @Override public Duration connectTimeout() { return timeout; }
    @Override public Duration readTimeout() { return timeout; }
    @Override public HttpClientBuilder connectTimeout(Duration value) { return this; }
    @Override public HttpClientBuilder readTimeout(Duration value) { return this; }
    @Override public HttpClient build() { return this; }

    @Override
    public void execute(HttpRequest request, ServerSentEventParser parser, ServerSentEventListener listener) {
        throw new UnsupportedOperationException();
    }
}

package com.streamcraft.core.runtime;

import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

final class ElasticsearchHttpClient {
    private final HttpClient client;
    private final int requestTimeoutMillis;

    ElasticsearchHttpClient(int connectTimeoutMillis, int requestTimeoutMillis) {
        this.client = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(connectTimeoutMillis)).build();
        this.requestTimeoutMillis = requestTimeoutMillis;
    }

    HttpResponse<String> send(HttpRequest request) throws InterruptedException, IOException {
        // On JDK 17 HttpRequest.timeout alone does not bound reading the response body.
        var pending = client.sendAsync(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        try {
            return pending.get(requestTimeoutMillis, TimeUnit.MILLISECONDS);
        } catch (TimeoutException timeout) {
            throw new HttpTimeoutException("Elasticsearch request timed out after " + requestTimeoutMillis + " ms.");
        } catch (ExecutionException failure) {
            if (failure.getCause() instanceof IOException io) {
                throw io;
            }
            throw new IllegalStateException("Elasticsearch request failed.", failure.getCause());
        } finally {
            pending.cancel(true);
        }
    }

    static void backoff(int initialMillis, int attempt) throws InterruptedException {
        // Preserve the sink's linear delay capped at five times the initial backoff.
        if (initialMillis > 0) {
            Thread.sleep((long) initialMillis * Math.min(attempt, 5));
        }
    }

    static boolean retryableStatus(int status) {
        return status == 429 || (status >= 500 && status < 600);
    }
}

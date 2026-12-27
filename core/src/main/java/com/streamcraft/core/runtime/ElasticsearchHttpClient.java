package com.streamcraft.core.runtime;

import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

final class ElasticsearchHttpClient {
    private final HttpClient client;
    private final int requestTimeoutMillis;

    ElasticsearchHttpClient(int connectTimeoutMillis, int requestTimeoutMillis) {
        this.client = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(connectTimeoutMillis)).build();
        this.requestTimeoutMillis = requestTimeoutMillis;
    }

    HttpResponse<String> send(HttpRequest request) throws InterruptedException, IOException {
        return HttpRequestDeadline.send(client, request, requestTimeoutMillis);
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

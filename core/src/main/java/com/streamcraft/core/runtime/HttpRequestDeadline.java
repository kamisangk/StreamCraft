package com.streamcraft.core.runtime;

import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

final class HttpRequestDeadline {
    private HttpRequestDeadline() {}

    static HttpResponse<String> send(HttpClient client, HttpRequest request, int requestTimeoutMillis)
            throws InterruptedException, IOException {
        return send(client, request, requestTimeoutMillis, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    static HttpResponse<String> send(HttpClient client, HttpRequest request, int requestTimeoutMillis,
            HttpResponse.BodyHandler<String> handler) throws InterruptedException, IOException {
        // On JDK 17 HttpRequest.timeout alone does not bound reading the response body.
        var pending = client.sendAsync(request, handler);
        try {
            return pending.get(requestTimeoutMillis, TimeUnit.MILLISECONDS);
        } catch (TimeoutException timeout) {
            throw new HttpTimeoutException("HTTP request timed out after " + requestTimeoutMillis + " ms.");
        } catch (ExecutionException failure) {
            if (failure.getCause() instanceof IOException io) {
                throw io;
            }
            throw new IllegalStateException("HTTP request failed.", failure.getCause());
        } finally {
            pending.cancel(true);
        }
    }

}

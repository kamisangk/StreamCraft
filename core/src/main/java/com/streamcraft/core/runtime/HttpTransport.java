package com.streamcraft.core.runtime;

import com.streamcraft.shared.http.HttpRequestConfig;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.StringJoiner;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** One client per reader or writer. Rate limiting includes retries. */
final class HttpTransport {
    private final HttpRequestConfig config;
    private final HttpClient client;
    private long nextRequestNanos = System.nanoTime();

    HttpTransport(HttpRequestConfig config) {
        this.config = config;
        client = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(config.connectTimeoutMillis())).build();
    }

    String send(Map<String, String> params, String body, Map<String, String> headers, boolean readResponse)
            throws IOException, InterruptedException {
        HttpRequest request = build(params, body, headers);
        for (int attempt = 0; ; attempt++) {
            if (attempt > 0) {
                Thread.sleep(Math.min(30000L, (long) config.retryBackoffMillis() << (attempt - 1)));
            }
            TimeUnit.NANOSECONDS.sleep(nextRequestNanos - System.nanoTime());
            nextRequestNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.requestIntervalMillis());
            HttpResponse<String> response;
            try {
                response = execute(request, readResponse);
            } catch (IOException failure) {
                if (attempt >= config.maxRetries()) {
                    throw failure;
                }
                continue;
            }
            int status = response.statusCode();
            if (status >= 200 && status < 300) {
                return response.body();
            }
            if (attempt >= config.maxRetries() || (status != 429 && (status < 500 || status >= 600))) {
                throw new IOException("HTTP request failed with status " + status + ".");
            }
        }
    }

    private HttpResponse<String> execute(HttpRequest request, boolean readResponse)
            throws InterruptedException, IOException {
        // Include stalled response bodies in the deadline on JDK 17.
        var pending = client.<String>sendAsync(request, info -> readResponse && info.statusCode() / 100 == 2
                ? HttpResponse.BodySubscribers.ofString(StandardCharsets.UTF_8)
                : HttpResponse.BodySubscribers.replacing(""));
        try {
            return pending.get(config.requestTimeoutMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException | TimeoutException failure) {
            throw new IOException("HTTP request failed or timed out.");
        } finally {
            pending.cancel(true);
        }
    }

    private HttpRequest build(Map<String, String> params, String body, Map<String, String> headers) {
        try {
            Map<String, String> query = new LinkedHashMap<>(config.queryParams());
            query.putAll(params);
            StringJoiner encoded = new StringJoiner("&");
            query.forEach((key, value) -> encoded.add(encode(key) + "=" + encode(value)));
            String url = config.url();
            if (!query.isEmpty()) {
                url += (url.contains("?") ? "&" : "?") + encoded;
            }
            HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(url))
                    .timeout(Duration.ofMillis(config.requestTimeoutMillis()));
            if (body != null) {
                builder.header("Content-Type", "application/json");
            }
            config.headers().forEach(builder::setHeader);
            headers.forEach(builder::setHeader);
            return builder.method(config.method(), body == null ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofString(body)).build();
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("Invalid HTTP request URL or headers.");
        }
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }
}

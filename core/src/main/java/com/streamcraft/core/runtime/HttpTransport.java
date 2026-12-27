package com.streamcraft.core.runtime;

import com.streamcraft.shared.http.HttpRequestConfig;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.StringJoiner;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;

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
                if (failure instanceof ResponseTooLargeException || attempt >= config.maxRetries()) {
                    throw failure;
                }
                continue;
            }
            int status = response.statusCode();
            if (status >= 200 && status < 300) {
                return response.body();
            }
            if (attempt >= config.maxRetries() || !config.isRetryable(status)) {
                throw new IOException("HTTP request failed with status " + status + ".");
            }
        }
    }

    private HttpResponse<String> execute(HttpRequest request, boolean readResponse)
            throws InterruptedException, IOException {
        try {
            return HttpRequestDeadline.send(client, request, config.requestTimeoutMillis(), info -> responseBody(info, readResponse));
        } catch (ResponseTooLargeException tooLarge) {
            throw tooLarge;
        } catch (IOException | IllegalStateException failure) {
            throw new IOException("HTTP request failed or timed out.");
        }
    }

    private HttpResponse.BodySubscriber<String> responseBody(HttpResponse.ResponseInfo info, boolean readResponse) {
        var subscriber = readResponse && info.statusCode() / 100 == 2
                ? HttpResponse.BodySubscribers.ofString(StandardCharsets.UTF_8)
                : HttpResponse.BodySubscribers.replacing("");
        return config.maxResponseBytes() == 0 ? subscriber
                : new LimitedSubscriber(subscriber, config.maxResponseBytes());
    }

    private static final class ResponseTooLargeException extends IOException {
        ResponseTooLargeException() {
            super("HTTP response exceeds maxResponseBytes.");
        }
    }

    // Count bytes before decoding, including chunked responses without a Content-Length header.
    private static final class LimitedSubscriber implements HttpResponse.BodySubscriber<String> {
        private final HttpResponse.BodySubscriber<String> delegate;
        private Flow.Subscription subscription;
        private int remaining;

        LimitedSubscriber(HttpResponse.BodySubscriber<String> delegate, int limit) {
            this.delegate = delegate;
            remaining = limit;
        }

        @Override
        public CompletionStage<String> getBody() {
            return delegate.getBody();
        }

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            this.subscription = subscription;
            delegate.onSubscribe(subscription);
        }

        @Override
        public void onNext(List<ByteBuffer> buffers) {
            for (ByteBuffer buffer : buffers) {
                if (buffer.remaining() > remaining) {
                    delegate.onError(new ResponseTooLargeException());
                    subscription.cancel();
                    return;
                }
                remaining -= buffer.remaining();
            }
            delegate.onNext(buffers);
        }

        @Override
        public void onError(Throwable failure) {
            delegate.onError(failure);
        }

        @Override
        public void onComplete() {
            delegate.onComplete();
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

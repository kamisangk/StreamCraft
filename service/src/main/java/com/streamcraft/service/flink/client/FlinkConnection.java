package com.streamcraft.service.flink.client;

import com.streamcraft.shared.flink.FlinkTls;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import org.springframework.http.HttpHeaders;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestTemplate;

/** Request credentials and TLS client for a single, immutable target selection. */
public final class FlinkConnection {
    private final FlinkTls tls;
    private final RestTemplate tlsClient;
    private final Supplier<Map<String, String>> authorization;
    private final Consumer<String> invalidate;

    public static FlinkConnection plain(Map<String, String> headers) {
        return new FlinkConnection(FlinkTls.none(), null, () -> headers, null);
    }

    public FlinkConnection(FlinkTls tls, RestTemplate tlsClient, Supplier<Map<String, String>> authorization,
            Consumer<String> invalidate) {
        this.tls = tls;
        this.tlsClient = tlsClient;
        this.authorization = authorization;
        this.invalidate = invalidate;
    }

    public FlinkTls tls() {
        return tls;
    }

    public Map<String, String> headers() {
        return authorization.get();
    }

    public RestTemplate client(RestTemplate defaultClient) {
        if (tls.enabled() && tlsClient == null) throw new IllegalStateException("Missing Flink TLS client");
        return tls.enabled() ? tlsClient : defaultClient;
    }

    public <T> T execute(Function<Map<String, String>, T> request) {
        var headers = headers();
        try {
            return request.apply(headers);
        } catch (HttpClientErrorException ex) {
            if (invalidate == null || ex.getStatusCode().value() != 401) throw ex;
            invalidate.accept(headers.get(HttpHeaders.AUTHORIZATION));
            return request.apply(headers());
        }
    }

    public static HttpHeaders httpHeaders(Map<String, String> values) {
        HttpHeaders headers = new HttpHeaders();
        headers.setAll(values);
        return headers;
    }
}

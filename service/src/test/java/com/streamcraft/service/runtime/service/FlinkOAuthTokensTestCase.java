package com.streamcraft.service.runtime.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.streamcraft.service.config.UiMessageService;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.RestTemplate;

class FlinkOAuthTokensTestCase {
    private final UiMessageService messages = UiMessageService.englishFallback();
    private final Clock clock = mock(Clock.class);
    private final FlinkOAuthTokens tokens = new FlinkOAuthTokens(messages, clock);
    private final JdkClientHttpRequestFactory factory = new JdkClientHttpRequestFactory();
    private final RestTemplate rest = new RestTemplate(factory);
    private final AtomicInteger calls = new AtomicInteger();
    private HttpServer server;
    private String endpoint;
    private volatile String authorization;
    private volatile String body;
    private volatile String path;
    private volatile String contentType;
    private volatile int status = 200;
    private volatile String response;
    private volatile CountDownLatch gate = new CountDownLatch(0);

    @BeforeEach
    void setUp() throws Exception {
        when(clock.instant()).thenReturn(Instant.EPOCH);
        factory.setReadTimeout(Duration.ofSeconds(3));
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/token", exchange -> {
            try (exchange) {
                int n = calls.incrementAndGet();
                authorization = exchange.getRequestHeaders().getFirst("Authorization");
                contentType = exchange.getRequestHeaders().getFirst("Content-Type");
                body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                path = exchange.getRequestMethod() + " " + exchange.getRequestURI();
                if (!gate.await(5, TimeUnit.SECONDS)) return;
                String json = response == null ? "{\"access_token\":\"token-" + n
                        + "\",\"token_type\":\"bearer\",\"expires_in\":100}" : response;
                byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(status, bytes.length);
                exchange.getResponseBody().write(bytes);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        });
        server.start();
        endpoint = "http://127.0.0.1:" + server.getAddress().getPort() + "/token/";
    }

    @AfterEach
    void stop() {
        gate.countDown();
        server.stop(0);
    }

    @Test
    void usesFormEncodedClientSecretBasicAndPreservesEndpointPath() {
        assertThat(tokens.bearer(rest, "cluster", endpoint, "a:b +", "s&é%", "read write+", false))
                .isEqualTo("Bearer token-1");
        String encoded = Base64.getEncoder().encodeToString("a%3Ab+%2B:s%26%C3%A9%25".getBytes(StandardCharsets.UTF_8));
        assertThat(authorization).isEqualTo("Basic " + encoded);
        assertThat(path).isEqualTo("POST /token/");
        assertThat(contentType).isEqualTo("application/x-www-form-urlencoded");
        assertThat(body).isEqualTo("grant_type=client_credentials&scope=read+write%2B");
        bearer();
        assertThat(body).isEqualTo("grant_type=client_credentials");
    }

    @Test
    void refreshesEarlyAndOnlyInvalidatesTheMatchingAuthorization() {
        assertThat(bearer()).isEqualTo("Bearer token-1");
        when(clock.instant()).thenReturn(Instant.ofEpochSecond(89));
        assertThat(bearer()).isEqualTo("Bearer token-1");
        when(clock.instant()).thenReturn(Instant.ofEpochSecond(90));
        assertThat(bearer()).isEqualTo("Bearer token-2");
        tokens.invalidate("Bearer token-1");
        assertThat(bearer()).isEqualTo("Bearer token-2");
        tokens.invalidate("Bearer token-2");
        assertThat(bearer()).isEqualTo("Bearer token-3");
        assertThat(tokens.bearer(rest, "cluster", endpoint, "id", "secret", null, true)).isEqualTo("Bearer token-4");
        tokens.clear();
        response = "{\"access_token\":\"short-lived\",\"token_type\":\"Bearer\"}";
        assertThat(bearer()).isEqualTo("Bearer short-lived");
        response = null;
        assertThat(bearer()).isEqualTo("Bearer token-6");
    }

    @Test
    void cacheIsBoundToTransportTargetAndCredentials() {
        bearer();
        RestTemplate other = new RestTemplate(factory);
        tokens.bearer(other, "cluster", endpoint, "id", "secret", null, false);
        tokens.bearer(other, "other", endpoint, "id", "secret", null, false);
        tokens.bearer(other, "other", endpoint, "new", "secret", null, false);
        tokens.bearer(other, "other", endpoint, "new", "rotated", null, false);
        tokens.bearer(other, "other", endpoint, "new", "rotated", "scope", false);
        tokens.bearer(other, "other", endpoint + "new", "new", "rotated", "scope", false);
        assertThat(calls.get()).isEqualTo(7);
    }

    @Test
    void simultaneousCallersShareOneExchange() throws Exception {
        var executor = Executors.newFixedThreadPool(8);
        var ready = new CountDownLatch(8);
        gate = new CountDownLatch(1);
        try {
            List<Future<String>> results = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                results.add(executor.submit(() -> {
                    ready.countDown();
                    return bearer();
                }));
            }
            assertThat(ready.await(3, TimeUnit.SECONDS)).isTrue();
            gate.countDown();
            for (var result : results) assertThat(result.get(5, TimeUnit.SECONDS)).isEqualTo("Bearer token-1");
            assertThat(calls.get()).isOne();
        } finally {
            gate.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void rejectsUntrustedResponsesWithoutExposingTheirContentsAndAllowsRetry() {
        status = 401;
        response = "secret-echo";
        assertFailure();
        status = 302;
        response = "{\"access_token\":\"secret-echo\"}";
        assertFailure();
        status = 200;
        for (String json : List.of("secret-echo", "{}", "{\"access_token\":42}",
                "{\"access_token\":\"secret-echo\\r\\nX:1\"}", "{\"access_token\":\"secret-echo\",\"token_type\":\"Basic\"}",
                "{\"access_token\":\"secret-echo\",\"expires_in\":-1}", "{\"access_token\":\"secret-echo\"} {}",
                "{\"access_token\":\"a\",\"access_token\":\"secret-echo\"}", "{\"access_token\":\"" + "a".repeat(65536) + "\"}")) {
            response = json;
            assertFailure();
        }
        response = null;
        assertThat(bearer()).startsWith("Bearer token-");
    }

    @Test
    void readTimeoutIsRedacted() {
        gate = new CountDownLatch(1);
        factory.setReadTimeout(Duration.ofMillis(150));
        assertFailure();
    }

    @Test
    void endpointRequiresHttpsExceptForExplicitLoopbackHosts() {
        for (String url : List.of("https://issuer.example/token/", "http://localhost:8181/oauth", endpoint, "http://[::1]/")) {
            assertThat(FlinkOAuthTokens.validEndpoint(url)).as(url).isTrue();
        }
        for (String url : List.of("", "//issuer.example", "http://issuer.example", "http://127.0.0.2", "ftp://localhost",
                "https://user@issuer.example", "https://issuer.example?", "https://issuer.example#fragment",
                "https://issuer.example:0", "https://issuer.example:65536", "https://issuer.example:", "https://bad host")) {
            assertThat(FlinkOAuthTokens.validEndpoint(url)).as(url).isFalse();
        }
    }

    private String bearer() {
        return tokens.bearer(rest, "cluster", endpoint, "id", "secret", null, false);
    }

    private void assertFailure() {
        assertThatThrownBy(this::bearer).isInstanceOf(IllegalArgumentException.class)
                .hasMessage(messages.get("runtimeTarget.error.oauthToken")).hasNoCause();
    }
}

package com.streamcraft.service.flink.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.service.config.UiMessageService;
import com.streamcraft.service.flink.service.MergedRuntimeTargetValidationGateway;
import com.streamcraft.service.runtime.model.FlinkAuthType;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import com.streamcraft.service.runtime.persistence.FlinkRuntimeTargetRepository;
import com.streamcraft.service.runtime.service.FlinkCredentialStore;
import com.streamcraft.service.runtime.service.FlinkConnections;
import com.streamcraft.service.runtime.service.FlinkRuntimeTargetService;
import com.streamcraft.service.runtime.web.RuntimeTargetResponse;
import com.streamcraft.service.runtime.web.SaveStandaloneRuntimeTargetRequest;
import com.streamcraft.service.runtime.web.SaveStandaloneRuntimeTargetRequest.Header;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.web.client.RestTemplateBuilder;
import org.springframework.web.client.RestTemplate;

class FlinkAuthenticationTestCase {
    @TempDir Path temp;
    private final UiMessageService messages = UiMessageService.englishFallback();
    private final FlinkClientConfiguration config = new FlinkClientConfiguration();
    private final List<String> calls = new ArrayList<>();
    private final FlinkRuntimeTargetRepository repository = mock(FlinkRuntimeTargetRepository.class);
    private FlinkCredentialStore store;
    private FlinkConnections connections;
    private FlinkRuntimeTargetService targets;
    private RestTemplate rest;
    private HttpServer server;
    private String url;
    private FlinkRuntimeTarget saved;
    private volatile Map<String, String> expected = Map.of();

    @BeforeEach
    void setUp() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/proxy/", exchange -> {
            String path = exchange.getRequestURI().toString();
            calls.add(exchange.getRequestMethod() + " " + path);
            var headers = exchange.getRequestHeaders();
            boolean ok = expected.entrySet().stream().allMatch(e -> e.getValue().equals(headers.getFirst(e.getKey())));
            String body = switch (path) {
                case "/proxy/overview" -> "{\"flink-version\":\"2.2.0\"}";
                case "/proxy/jobs/abc" -> "{\"jid\":\"abc\",\"state\":\"RUNNING\",\"vertices\":[{\"id\":\"v\",\"name\":\"metrics-n\"}]}";
                case "/proxy/jobs/abc/vertices/v/metrics" -> "[{\"id\":\"streamcraft.node.n.input_records\"}]";
                default -> "[{\"id\":\"streamcraft.node.n.input_records\",\"value\":\"42\"}]";
            };
            if (!ok) body = "secret-echo";
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(ok ? 200 : 401, bytes.length);
            try (var output = exchange.getResponseBody()) {
                output.write(bytes);
            }
        });
        server.start();
        url = "http://127.0.0.1:" + server.getAddress().getPort() + "/proxy";
        store = new FlinkCredentialStore("", temp.resolve("key"), messages);
        rest = config.flinkRestTemplate(new RestTemplateBuilder(), new FlinkGatewayProperties());
        var gateway = new MergedRuntimeTargetValidationGateway(config.flinkOverviewClient(rest));
        connections = new FlinkConnections(store, messages, rest, new RestTemplateBuilder(), new FlinkGatewayProperties());
        targets = new FlinkRuntimeTargetService(repository, gateway, messages, store, connections);
        when(repository.findById(1L)).thenAnswer(call -> Optional.ofNullable(saved));
        when(repository.save(org.mockito.ArgumentMatchers.any())).thenAnswer(call -> saved = call.getArgument(0));
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    @Test
    void basicTestIsTransientAndSavedCredentialsAreBoundToTheirTarget() throws Exception {
        expected = Map.of("Authorization", "Basic dXNlcjpwYXNz");
        var request = new SaveStandaloneRuntimeTargetRequest(url + "/", FlinkAuthType.BASIC, "user", "pass", null, null);
        targets.testStandalone(request);
        assertThat(saved).isNull();
        assertThat(temp.resolve("key")).doesNotExist();
        targets.saveStandalone(request);
        assertThat(saved.getEncryptedHeaders()).doesNotContain("pass", "dXNlcjpwYXNz");
        assertThat(new FlinkCredentialStore("", temp.resolve("key"), messages).decrypt(saved)).isEqualTo(expected);
        assertThat(new ObjectMapper().findAndRegisterModules().writeValueAsString(RuntimeTargetResponse.from(saved)))
                .contains("\"credentialsConfigured\":true").doesNotContain("pass", "dXNlcjpwYXNz", "encryptedHeaders");
        targets.testStandalone(new SaveStandaloneRuntimeTargetRequest(url, FlinkAuthType.BASIC, "user", "", null, null));
        assertThatThrownBy(() -> targets.testStandalone(new SaveStandaloneRuntimeTargetRequest(
                url, FlinkAuthType.BASIC, "other", "", null, null))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> targets.testStandalone(new SaveStandaloneRuntimeTargetRequest(
                url + "/new", FlinkAuthType.BASIC, "user", "", null, null))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> config.flinkTargetConnections(targets, connections).connection(url + "/new"))
                .isInstanceOf(IllegalStateException.class);
        saved.setJobManagerUrl(url + "/new");
        assertThatThrownBy(() -> store.decrypt(saved)).isInstanceOf(IllegalArgumentException.class);
        assertThat(calls).hasSize(3);
    }

    @Test
    void bearerAndApiKeyCanBeRotatedAndRemoved() throws Exception {
        expected = Map.of("Authorization", "Bearer secret-token");
        var mapper = new ObjectMapper();
        var bearer = mapper.readValue("{\"jobManagerUrl\":\"" + url + "\",\"authType\":\"BEARER\",\"token\":\"secret-token\"}",
                SaveStandaloneRuntimeTargetRequest.class);
        targets.saveStandalone(bearer);
        assertThat(mapper.writeValueAsString(bearer)).doesNotContain("secret-token");
        expected = Map.of("X-API-Key", "test:key");
        assertThatThrownBy(() -> targets.saveStandalone(bearer)).hasMessageContaining("401").hasMessageNotContaining("secret-echo");
        assertThat(saved.getAuthType()).isEqualTo(FlinkAuthType.BEARER);
        targets.saveStandalone(new SaveStandaloneRuntimeTargetRequest(url, FlinkAuthType.API_KEY, null, null, null,
                List.of(new Header("X-API-Key", "test:key"))));
        assertThat(store.decrypt(saved)).isEqualTo(expected);
        expected = Map.of();
        targets.saveStandalone(new SaveStandaloneRuntimeTargetRequest(url));
        assertThat(saved.getEncryptedHeaders()).isNull();
        assertThat(saved.getHeaderNames()).isNull();
        assertThat(store.decrypt(saved)).isEmpty();
    }

    @Test
    void customHeadersReachHealthJobMetricsAndCancellationThroughTheProxy() {
        expected = Map.of("X-Tenant", "a", "X-Token", "test:key");
        targets.saveStandalone(custom(new Header("X-Tenant", "a"), new Header("X-Token", "test:key")));
        expected = Map.of("X-Tenant", "b", "X-Token", "test:key");
        targets.saveStandalone(custom(new Header("X-Tenant", "b"), new Header("X-Token", "")));
        targets.revalidate();
        var headers = config.flinkTargetConnections(targets, connections);
        var client = config.flinkMetricsClient(rest, connections);
        var metrics = client.getJobMetrics(client.getJobDetails(saved, "abc"), List.of("n"), Map.of());
        assertThat(metrics.getNodeMetrics().get(0).getInputRecords()).isEqualTo(42L);
        config.flinkJobControlClient(rest, headers).stopJob(url, "abc");
        assertThat(calls).containsExactly("GET /proxy/overview", "GET /proxy/overview", "GET /proxy/overview",
                "GET /proxy/jobs/abc", "GET /proxy/jobs/abc/vertices/v/metrics",
                "GET /proxy/jobs/abc/vertices/v/metrics?get=streamcraft.node.n.input_records",
                "PATCH /proxy/jobs/abc?mode=cancel");
        expected = Map.of("X-Token", "wrong");
        assertThatThrownBy(() -> config.flinkJobControlClient(rest, headers).stopJob(url, "abc"))
                .hasMessageContaining("401").hasMessageNotContaining("secret-echo");
    }

    @Test
    void revokedOAuthTokenIsRenewedOnceForMonitoringAndCancellation() throws Exception {
        AtomicInteger issued = new AtomicInteger();
        server.createContext("/token", exchange -> {
            try (exchange) {
                String json = "{\"access_token\":\"access-" + issued.incrementAndGet() + "\",\"expires_in\":120}";
                byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
            }
        });
        String endpoint = "http://127.0.0.1:" + server.getAddress().getPort() + "/token";
        var request = new SaveStandaloneRuntimeTargetRequest(url, FlinkAuthType.OAUTH2, null, null, null, null,
                endpoint, "client", "test-secret", "read", false, null, null, false, null, null);
        expected = Map.of("Authorization", "Bearer access-1");
        targets.saveStandalone(request);
        var client = config.flinkMetricsClient(rest, connections);
        var control = config.flinkJobControlClient(rest, config.flinkTargetConnections(targets, connections));
        expected = Map.of("Authorization", "Bearer access-2");
        client.getJobDetails(saved, "abc");
        assertThat(issued).hasValue(2);
        expected = Map.of("Authorization", "Bearer access-3");
        client.getJobDetails(saved, "abc");
        assertThat(issued).hasValue(3);
        expected = Map.of("Authorization", "Bearer access-4");
        control.stopJob(url, "abc");
        assertThat(issued).hasValue(4);
        expected = Map.of("Authorization", "Bearer rejected");
        assertThatThrownBy(() -> control.stopJob(url, "abc")).hasMessageContaining("401")
                .hasMessageNotContaining("secret-echo");
        assertThat(issued).hasValue(5);
        assertThat(calls).hasSize(8);

        for (String other : List.of(endpoint + "/other", "http://issuer.example/token")) {
            var changed = new SaveStandaloneRuntimeTargetRequest(url, FlinkAuthType.OAUTH2, null, null, null, null,
                    other, "client", "", "read", false, null, null, false, null, null);
            assertThatThrownBy(() -> targets.saveStandalone(changed)).isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(issued).hasValue(5);
        assertThat(saved.getTokenUrl()).isEqualTo(endpoint);
    }

    @Test
    void invalidHeadersAreRejectedBeforeConnecting() {
        for (var request : List.of(custom(new Header("X-A", "a"), new Header("x-a", "b")),
                custom(new Header("X-A", "a\r\nX-B:b")), custom(new Header("Host", "example.org")),
                custom(new Header("X-A", "")), custom(new Header("X:B", "key")))) {
            assertThatThrownBy(() -> targets.saveStandalone(request)).isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(calls).isEmpty();
    }

    private SaveStandaloneRuntimeTargetRequest custom(Header... headers) {
        return new SaveStandaloneRuntimeTargetRequest(url, FlinkAuthType.CUSTOM_HEADERS, null, null, null, List.of(headers));
    }
}

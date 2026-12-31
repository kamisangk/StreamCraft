package com.streamcraft.service.ai.model;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.streamcraft.service.ai.draft.DraftCompiler;
import com.streamcraft.service.ai.settings.AiSettings;
import com.streamcraft.service.ai.settings.AiSettingsService;
import com.streamcraft.service.pipeline.service.PipelineDefinitionNormalizer;
import com.streamcraft.service.pipeline.service.PipelineDefinitionService;
import com.streamcraft.service.pipeline.service.PipelineDefinitionValidator;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@ExtendWith(OutputCaptureExtension.class)
class LangChainModelGatewayTest {
    private static final ModelGateway.Facts FACTS = new ModelGateway.Facts("RUNNING", 1, 2);
    private final CopyOnWriteArrayList<String> requests = new CopyOnWriteArrayList<>();
    private final CountDownLatch release = new CountDownLatch(1);
    private final CountDownLatch blocked = new CountDownLatch(2);
    private final ExecutorService handlers = Executors.newFixedThreadPool(2);
    private HttpServer server;
    private final AiSettingsService settings = mock(AiSettingsService.class);
    private final CountDownLatch started = new CountDownLatch(1);
    private String url;
    private volatile String authorization;
    private LangChainModelGateway gateway;
    private volatile int status = 200;
    private volatile String body = reply("METRIC_GAP");

    @BeforeEach
    void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(handlers);
        server.createContext("/v1/chat/completions", exchange -> {
            try (exchange) {
                authorization = exchange.getRequestHeaders().getFirst("Authorization");
                requests.add(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
                exchange.sendResponseHeaders(status, 0);
                if (body == null) {
                    started.countDown();
                    blocked.countDown();
                    release.await(5, TimeUnit.SECONDS);
                } else {
                    exchange.getResponseBody().write(body.getBytes(StandardCharsets.UTF_8));
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        });
        server.start();
        url = "http://127.0.0.1:" + server.getAddress().getPort() + "/v1";
        when(settings.current()).thenReturn(configured(3000));
        gateway = new LangChainModelGateway(settings);
    }

    private AiSettings configured(int timeout) {
        return new AiSettings(1, true, true, true, true, true, url, "mock", "marker", timeout);
    }

    @AfterEach
    void stop() {
        release.countDown();
        if (gateway != null) {
            gateway.shutdown();
        }
        server.stop(0);
        handlers.shutdownNow();
    }

    @Test
    void requiresBothSwitchesAndSafeEndpoint() {
        when(settings.current()).thenReturn(
                new AiSettings(2, false, false, false, false, true, url, "mock", "marker", 3000),
                new AiSettings(3, true, false, false, false, false, url, "mock", "marker", 3000));
        assertThat(gateway.health()).isEqualTo("DISABLED");
        assertThat(gateway.explain(FACTS, Locale.ENGLISH)).isEqualTo(new ModelGateway.Result("DISABLED", null));
        url = "https://user:marker@example.org";
        when(settings.current()).thenReturn(configured(3000));
        assertThat(gateway.health()).isEqualTo("UNCONFIGURED");
        assertThat(requests).isEmpty();
    }

    @Test
    void testsUnsavedDisabledCandidateWithoutChangingLiveClient(CapturedOutput output) {
        assertThat(gateway.health()).isEqualTo("READY");
        var candidate = new AiSettings(1, false, false, false, false, false, url, "mock", "candidate-key", 3000);
        body = reply("SNAPSHOT");
        assertThat(gateway.test(candidate)).isTrue();
        assertThat(authorization).isEqualTo("Bearer candidate-key");
        assertThat(requests).singleElement().asString().contains("metrics available=0/0").doesNotContain("candidate-key");
        status = 401;
        assertThat(gateway.test(candidate)).isFalse();
        assertThat(gateway.health()).isEqualTo("READY");
        status = 200;
        assertThat(gateway.explain(FACTS, Locale.ENGLISH).code()).isEqualTo("OK");
        assertThat(authorization).isEqualTo("Bearer marker");
        assertThat(output.getAll()).doesNotContain("candidate-key");
    }

    @Test
    void rotatesKeyAndIgnoresLateFailureFromPreviousRevision() throws Exception {
        body = null;
        when(settings.current()).thenReturn(configured(10000));
        var old = CompletableFuture.supplyAsync(() -> gateway.explain(FACTS, Locale.ENGLISH));
        assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(authorization).isEqualTo("Bearer marker");
        when(settings.current()).thenReturn(new AiSettings(2, true, true, true, true, true,
                url, "mock", "rotated-key", 3000));
        body = reply("SNAPSHOT");
        assertThat(gateway.explain(FACTS, Locale.ENGLISH).code()).isEqualTo("OK");
        assertThat(authorization).isEqualTo("Bearer rotated-key");
        release.countDown();
        assertThat(old.get(5, TimeUnit.SECONDS).code()).isNotEqualTo("OK");
        assertThat(gateway.health()).isEqualTo("OK");
    }

    @Test
    void localizesOnlySupportedObservations(CapturedOutput output) {
        assertThat(gateway.health()).isEqualTo("READY");
        assertThat(gateway.explain(new ModelGateway.Facts("private-job token=marker", 1, 2), Locale.ENGLISH).code())
                .isEqualTo("INVALID_FACTS");
        assertThat(requests).isEmpty();
        var result = gateway.explain(FACTS, Locale.ENGLISH);
        assertThat(result.explanation()).contains("Missing values");
        assertThat(result.caveat()).isEqualTo("METRIC_GAP");
        assertThat(gateway.explain(FACTS, Locale.CHINESE).explanation()).contains("指标缺失");
        assertThat(requests).hasSize(2).allSatisfy(request -> assertThat(request)
                .contains("State=RUNNING, metrics available=1/2").doesNotContain("marker", "private-job", "tools"));
        assertThat(gateway.health()).isEqualTo("OK");
        assertThat(output.getAll()).doesNotContain("marker", "State=RUNNING", "METRIC_GAP");
    }

    @Test
    void rejectsMalformedUntrustedAndOversizedResponsesAndRecovers(CapturedOutput output) {
        for (String invalid : new String[]{"{marker", reply("UNVERIFIED marker"), reply("UNKNOWN_STATE"),
                reply("SNAPSHOT") + " ".repeat(16384), reply("SNAPSHOT") + "{}"}) {
            body = invalid;
            assertThat(gateway.explain(FACTS, Locale.ENGLISH)).isEqualTo(new ModelGateway.Result("INVALID_RESPONSE", null));
        }
        status = 503;
        body = "marker from provider";
        assertThat(gateway.explain(FACTS, Locale.ENGLISH)).isEqualTo(new ModelGateway.Result("UNAVAILABLE", null));
        assertThat(requests).hasSize(6);
        status = 200;
        body = reply("SNAPSHOT");
        assertThat(gateway.explain(FACTS, Locale.ENGLISH).code()).isEqualTo("OK");
        assertThat(output.getAll()).doesNotContain("marker", "State=RUNNING", "UNVERIFIED");
    }

    @Test
    void rejectsExcessCallsWithoutQueueing() throws Exception {
        body = null;
        when(settings.current()).thenReturn(configured(10000));
        var first = CompletableFuture.supplyAsync(() -> gateway.explain(FACTS, Locale.ENGLISH));
        var second = CompletableFuture.supplyAsync(() -> gateway.explain(FACTS, Locale.ENGLISH));
        assertThat(blocked.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(gateway.explain(FACTS, Locale.ENGLISH)).isEqualTo(new ModelGateway.Result("BUSY", null));
        release.countDown();
        CompletableFuture.allOf(first, second).get(5, TimeUnit.SECONDS);
        assertThat(requests).hasSize(2);
    }

    @Test
    void timesOutEvenAfterReceivingHeaders() {
        body = null;
        when(settings.current()).thenReturn(configured(750));
        assertThat(gateway.explain(FACTS, Locale.ENGLISH)).isEqualTo(new ModelGateway.Result("TIMEOUT", null));
        assertThat(requests).hasSize(1);
    }

    @Test
    void draftsUseOnlyProjectedTermsAndRequireAnExactTypedResponse(CapturedOutput output) throws Exception {
        var json = new ObjectMapper();
        var compiler = new DraftCompiler(new PipelineDefinitionService(null, json,
                new PipelineDefinitionValidator(json), new PipelineDefinitionNormalizer(json)), gateway);
        String create = "订单流来自 Kafka JSON，金额至少 100 的进 MySQL，剩下的发回 Kafka";
        String edit = "把这个过滤器的金额门槛调到 200";
        body = planReply(json, "{ 'action':'CREATE', 'threshold':'100' }");
        var graph = compiler.compile(create, null, null, Locale.CHINESE).definition();
        assertThat(compiler.compile("Read orders from Kafka JSON and send records with amount at least 100 "
                + "to MySQL and the rest back to Kafka", null, null, Locale.US).definition()).isEqualTo(graph);
        ((ObjectNode) graph.at("/nodes/2/config")).put("password", "private-marker");
        body = planReply(json, "{ 'action':'THRESHOLD', 'threshold':'200' }");
        assertThat(compiler.compile(edit, "filter-1", graph, Locale.CHINESE).expression()).isEqualTo("amount >= 200");
        assertThat(compiler.compile("Adjust this filter threshold to 200", null, graph, Locale.US).expression())
                .isEqualTo("amount >= 200");
        assertThatIllegalArgumentException().isThrownBy(() -> compiler.compile(edit + " password=marker", null, graph, Locale.US));
        assertThat(requests).hasSize(4).allSatisfy(request -> assertThat(request)
                .doesNotContain("private-marker", "filter-1", "source-1", "tools", "condition", "password"));
        for (String unsafe : new String[]{"{}", "{'action':'CREATE','threshold':'200'}",
                "{'action':'THRESHOLD','threshold':'201'}", "{'action':'THRESHOLD','threshold':200}",
                "{'action':'THRESHOLD','threshold':'200','config':'marker'}",
                "{'action':'THRESHOLD','threshold':'200','threshold':'200'}",
                "{'action':'THRESHOLD','threshold':'200'}{}"}) {
            body = planReply(json, unsafe);
            assertThatIllegalArgumentException().isThrownBy(() -> compiler.compile(edit, null, graph, Locale.US));
            assertThat(gateway.health()).isEqualTo("INVALID_RESPONSE");
        }
        assertThat(output.getAll()).doesNotContain("private-marker", "订单流来自", "THRESHOLD");
    }

    private static String planReply(ObjectMapper json, String text) throws Exception {
        var envelope = json.readTree(reply(""));
        ((ObjectNode) envelope.at("/choices/0/message")).put("content", text.replace((char) 39, (char) 34));
        return envelope.toString();
    }

    private static String reply(String text) {
        return """
                {"id":"demo","object":"chat.completion","created":12345,"model":"mock",
                 "choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"%s"}}]}
                """.formatted(text);
    }
}

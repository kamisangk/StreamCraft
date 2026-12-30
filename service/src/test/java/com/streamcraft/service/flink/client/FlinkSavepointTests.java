package com.streamcraft.service.flink.client;

import com.streamcraft.service.flink.config.FlinkGatewayProperties;
import com.streamcraft.service.flink.service.CompositeFlinkJobGateway;
import com.streamcraft.service.pipeline.client.SubmitFlinkJobRequest;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import com.streamcraft.service.runtime.service.FlinkConnections;
import com.streamcraft.service.security.InternalAccessProperties;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Map;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestTemplate;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.*;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withStatus;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;

class FlinkSavepointTests {
    private static final String JOB = "a".repeat(32);
    private static final String TRIGGER = "b".repeat(32);
    private static final String URL = "https://cluster/flink/jobs/" + JOB;
    private static final String POINT = "file:///store/sp";
    private final FlinkRuntimeTarget target = new FlinkRuntimeTarget();
    private final RestTemplate http = new RestTemplate();
    private final MockRestServiceServer server = MockRestServiceServer.createServer(http);
    private final FlinkConnections connections = mock(FlinkConnections.class);
    private final FlinkSavepointClient client = new FlinkSavepointClient(http, connections);

    FlinkSavepointTests() {
        target.setJobManagerUrl("https://cluster/flink/");
        when(connections.resolve(target)).thenReturn(FlinkConnection.plain(Map.of("X-Token", "test")));
    }

    private void get(String path, String response) {
        server.expect(requestTo(URL + path)).andExpect(method(HttpMethod.GET)).andExpect(header("X-Token", "test"))
                .andRespond(withSuccess(response, MediaType.APPLICATION_JSON));
    }

    @Test
    void stopWithReservedTriggerAndPollUntilCompleted() throws Exception {
        server.expect(requestTo(URL + "/stop")).andExpect(method(HttpMethod.POST)).andExpect(header("X-Token", "test"))
                .andExpect(content().json("""
                    {"targetDirectory":"file:///store","drain":false,"triggerId":"%s"}
                    """.formatted(TRIGGER), true))
                .andRespond(withSuccess("""
                    {"request-id":"%s"}
                    """.formatted(TRIGGER), MediaType.APPLICATION_JSON));
        get("/savepoints/" + TRIGGER, """
                {"status":{"id":"IN_PROGRESS"}}
                """);
        get("/savepoints/" + TRIGGER, """
                {"status":{"id":"COMPLETED"},"operation":{"location":"file:///store/sp"}}
                """);
        assertThat(client.stop(target, JOB, "file:///store", TRIGGER)).isEqualTo(TRIGGER);
        assertThat(client.poll(target, JOB, TRIGGER).status()).isEqualTo("PENDING");
        assertThat(client.poll(target, JOB, TRIGGER)).isEqualTo(new FlinkSavepointClient.Result("COMPLETED", POINT));
        server.verify();
    }

    @Test
    void onlyExplicitStopRejectionsAreRefusals() {
        for (var status : new HttpStatus[]{HttpStatus.BAD_REQUEST, HttpStatus.UNAUTHORIZED, HttpStatus.FORBIDDEN,
                HttpStatus.NOT_FOUND, HttpStatus.CONFLICT}) {
            server.expect(requestTo(URL + "/stop")).andRespond(withStatus(status));
        }
        server.expect(requestTo(URL + "/savepoints/" + TRIGGER)).andRespond(withStatus(HttpStatus.FORBIDDEN));
        for (int i = 0; i < 3; i++) {
            assertThatThrownBy(() -> client.stop(target, JOB, "file:///store", TRIGGER))
                    .isInstanceOf(FlinkSavepointClient.Refused.class);
        }
        for (int i = 0; i < 2; i++) {
            assertThatThrownBy(() -> client.stop(target, JOB, "file:///store", TRIGGER))
                    .isInstanceOf(HttpClientErrorException.class);
        }
        assertThatThrownBy(() -> client.poll(target, JOB, TRIGGER)).isInstanceOf(HttpClientErrorException.class);
        server.verify();
    }

    @Test
    void failureOrAmbiguousReplyCannotSupplyRestorePath() {
        server.expect(requestTo(URL + "/stop")).andRespond(withSuccess("{}", MediaType.APPLICATION_JSON));
        get("/savepoints/" + TRIGGER, """
                {"status":{"id":"COMPLETED"},"operation":{"location":"file:///store/sp","failure-cause":{}}}
                """);
        get("/savepoints/" + TRIGGER, """
                {"status":{"id":"COMPLETED"},"operation":{}}
                """);
        assertThatThrownBy(() -> client.stop(target, JOB, "file:///store", TRIGGER)).isInstanceOf(IllegalStateException.class);
        assertThat(client.poll(target, JOB, TRIGGER)).isEqualTo(new FlinkSavepointClient.Result("FAILED", null));
        assertThatThrownBy(() -> client.poll(target, JOB, TRIGGER)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> client.poll(target, JOB, "../")).isInstanceOf(IllegalArgumentException.class);
        server.verify();
    }

    @Test
    void requireExactSavepointAndBooleanFlag() {
        for (String flag : new String[]{"false", "\"true\"", "true", "true"}) {
            get("/checkpoints", """
                    {"latest":{"restored":{"is_savepoint":%s,"external_path":"file:/store/sp/"}}}
                    """.formatted(flag));
        }
        assertThat(client.restored(target, JOB, POINT)).isFalse();
        assertThat(client.restored(target, JOB, POINT)).isFalse();
        assertThat(client.restored(target, JOB, POINT + "2")).isFalse();
        assertThat(client.restored(target, JOB, POINT)).isTrue();
        server.verify();
    }

    @Test
    void oldCoreCannotSilentlyStartFresh(@TempDir Path temp) throws Exception {
        var command = new ArrayList<String>();
        var local = new LocalCoreProcessClient("java", args -> {
            command.addAll(args);
            return new LocalCoreProcessClient.ProcessExecutionResult(0, "STREAMCRAFT_JOB_ID=" + JOB);
        });
        var properties = new FlinkGatewayProperties();
        Path path = temp.resolve("core.jar");
        properties.setCoreJarPath(path.toString());
        var gateway = new CompositeFlinkJobGateway(local, null, null, properties, new InternalAccessProperties(null, null));
        var restore = new SubmitFlinkJobRequest("https://cluster", "https://service", false, 1, JOB, null, "filter-v1", POINT);
        try (var jar = new JarOutputStream(Files.newOutputStream(path))) {
            jar.putNextEntry(new JarEntry("Legacy.class"));
        }
        assertThat(gateway.supportsRestore()).isFalse();
        assertThatThrownBy(() -> gateway.submit(restore)).isInstanceOf(IllegalStateException.class);
        assertThat(command).isEmpty();
        gateway.submit(new SubmitFlinkJobRequest("https://cluster", "https://service", false, 1));
        assertThat(command).doesNotContain("--operator-identity", "--restore-savepoint");
        command.clear();
        try (var jar = new JarOutputStream(Files.newOutputStream(path))) {
            jar.putNextEntry(new JarEntry("com/streamcraft/core/submission/FilterV1Submission.class"));
        }
        assertThat(gateway.supportsRestore()).isTrue();
        gateway.submit(restore);
        assertThat(command).containsSequence("--operator-identity", "filter-v1", "--restore-savepoint", POINT);
    }
}

package com.streamcraft.service.flink.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class FlinkSubmissionHeadersTestCase {
    @Test
    void onlyTheSubmissionChildReceivesTheHeaders() throws Exception {
        var runner = new LocalCoreProcessClient.DefaultProcessRunner();
        var command = List.of(LocalCoreProcessClient.resolveJavaCommand(), "-cp", System.getProperty("java.class.path"),
                FlinkSubmissionHeadersTestCase.class.getName());
        var headers = new LinkedHashMap<String, String>();
        headers.put("Authorization", "Bearer test-token");
        headers.put("X-Tenant", "test:account");
        var submission = runner.execute(command, headers);
        assertThat(submission.exitCode()).isZero();
        assertThat(submission.output()).contains("submission-ok");
        var preview = runner.execute(command, 10L);
        assertThat(preview.exitCode()).isZero();
        assertThat(preview.output()).contains("preview-ok");
    }

    public static void main(String[] args) {
        if (System.getenv("STREAMCRAFT_FLINK_CREDENTIAL_KEY") != null) throw new AssertionError();
        String headers = System.getenv("FLINK_REST_CLIENT_HEADERS");
        if (headers == null) {
            System.out.println("preview-ok");
        } else if (headers.equals("Authorization:Bearer test-token\nX-Tenant:test:account")) {
            System.out.println("submission-ok");
        } else {
            throw new AssertionError();
        }
    }

    @Test
    void authenticatedFailureHidesChildOutputAndKeepsSecretsOutOfArguments() {
        var runner = new LocalCoreProcessClient.ProcessRunner() {
            @Override
            public LocalCoreProcessClient.ProcessExecutionResult execute(List<String> command) {
                throw new AssertionError();
            }

            @Override
            public LocalCoreProcessClient.ProcessExecutionResult execute(List<String> command, Map<String, String> headers) {
                assertThat(headers).containsEntry("X-Key", "test-token");
                assertThat(command.toString()).doesNotContain("test-token");
                return new LocalCoreProcessClient.ProcessExecutionResult(1, "test-token");
            }
        };
        var client = new LocalCoreProcessClient("java", runner, url -> FlinkConnection.plain(Map.of("X-Key", "test-token")));
        var request = new CoreSubmitRequest("http://flink", "core.jar", "http://service/definition", false, 1, null);
        assertThatThrownBy(() -> client.submit(request)).hasMessageContaining("code 1").hasMessageNotContaining("test-token");
    }
}

package com.streamcraft.service.pipeline.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withServerError;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;

import com.streamcraft.service.pipeline.model.NodeMetrics;
import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import com.streamcraft.service.pipeline.model.RuntimeDataAvailability;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.http.MediaType;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestTemplate;

class FlinkVertexMetricsTest {
    private static final String BASE = "http://flink:8081";
    private static final String JOB = BASE + "/jobs/job";
    private final RestTemplate rest = new RestTemplate();
    private final MockRestServiceServer server = MockRestServiceServer.createServer(rest);
    private final FlinkMetricsClient client = new FlinkMetricsClient(rest);

    @Test
    void mismatchedFlinkIdentityCannotSupplyVertexMetrics() {
        expect(JOB, """
                {"jid":"foreign", "state":"RUNNING", "vertices":[]}
                """);
        assertThatThrownBy(() -> client.getJobMetrics(BASE, "job", List.of("node"), Map.of()))
                .isInstanceOf(RuntimeException.class);
        server.verify();
    }

    @ParameterizedTest
    @ValueSource(strings = {"FINISHED", "CANCELED"})
    void mapsSuccessfulTerminalStatesToStopped(String state) {
        expect(JOB, "{\"state\":\"" + state + "\"}");
        assertThat(client.getJobStatus(BASE, "job")).isEqualTo(PipelineRunStatus.STOPPED);
        server.verify();
    }

    @Test
    void combinesPortsAndSubtasksOncePerVertexWithoutMatchingSimilarIds() {
        expect(JOB, """
                {"vertices":[
                  {"id":"a","name":"input-metrics-node-1-records -> output-metrics-node-1-matched"},
                  {"id":"b","name":"output-metrics-node-1-rejected -> input-metrics-node-10-records"}]}
                """);
        String a = JOB + "/vertices/a/metrics";
        String b = JOB + "/vertices/b/metrics";
        String in = "0.filter.streamcraft.node.node-1.input_records";
        String out = "0.filter.streamcraft.node.node-1.output_records";
        String other = "1.filter.streamcraft.node.node-1.output_records";
        String sink = "0.sink.streamcraft.node.node-10.input_records";
        expect(a, """
                [{"id":"%s"},{"id":"%s"},{"id":"%s"},{"id":"%s_rate"}]
                """.formatted(in, out, other, out));
        expect(a + "?get=" + String.join(",", in, out, other), """
                [{"id":"%s","value":"9"},{"id":"%s","value":"2"},{"id":"%s","value":"4"}]
                """.formatted(in, out, other));
        expect(b, """
                [{"id":"%s"},{"id":"%s"}]
                """.formatted(out, sink));
        expect(b + "?get=" + out + "," + sink, """
                [{"id":"%s","value":"3"},{"id":"%s","value":"3"}]
                """.formatted(out, sink));

        var nodes = client.getJobMetrics(BASE, "job", List.of("node-1", "node-10", "node"), Map.of()).getNodeMetrics();
        assertThat(nodes.get(0).getInputRecords()).isEqualTo(9L);
        assertThat(nodes.get(0).getOutputRecords()).isEqualTo(9L);
        assertThat(nodes.get(0).getCollectionStatus()).isEqualTo(RuntimeDataAvailability.AVAILABLE);
        assertThat(nodes.get(1).getInputRecords()).isEqualTo(3L);
        assertThat(nodes.get(1).getOutputRecords()).isNull();
        assertThat(nodes.get(2).getCollectionStatus()).isEqualTo(RuntimeDataAvailability.NO_DATA);
        server.verify();
    }

    @Test
    void keepsSuccessfulCountersWhenAnotherVertexFails() {
        expect(JOB, """
                {"vertices":[{"id":"a","name":"input-metrics-f-records"},
                             {"id":"b","name":"output-metrics-f-matched"}]}
                """);
        String a = JOB + "/vertices/a/metrics";
        expect(a, "[{\"id\":\"streamcraft.node.f.input_records\"}]");
        expect(a + "?get=streamcraft.node.f.input_records", "[{\"id\":\"streamcraft.node.f.input_records\",\"value\":\"0\"}]");
        server.expect(requestTo(JOB + "/vertices/b/metrics")).andRespond(withServerError());
        NodeMetrics node = client.getJobMetrics(BASE, "job", List.of("f"), Map.of()).getNodeMetrics().get(0);
        assertThat(node.getCollectionStatus()).isEqualTo(RuntimeDataAvailability.PARTIAL);
        assertThat(node.getInputRecords()).isZero();
        assertThat(node.getOutputRecords()).isNull();
        server.verify();
    }

    private void expect(String url, String body) {
        server.expect(requestTo(url)).andRespond(withSuccess(body, MediaType.APPLICATION_JSON));
    }
}

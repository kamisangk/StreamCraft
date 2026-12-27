package com.streamcraft.core.runtime;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.shared.doris.DorisSinkConfig;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.UUID;
import org.apache.flink.streaming.api.datastream.DataStream;

public class DorisSinkFactory {
    public void attach(DataStream<DataEntity> stream, PipelineNode sinkNode) {
        DorisSinkConfig config = DorisSinkConfig.parse(sinkNode.config());
        stream.addSink(new DorisSinkFunction(config)).name(sinkNode.name());
    }

    static final class DorisSinkFunction extends WarehouseJsonSink {
        private static final long serialVersionUID = 1L;
        private static final ObjectMapper JSON = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
        private final DorisSinkConfig config;
        private final String path;
        private transient String label;

        DorisSinkFunction(DorisSinkConfig config) {
            super(config.write(), config.batchSize());
            this.config = config;
            path = "/api/" + config.database() + "/" + config.table() + "/_stream_load";
        }

        @Override
        void sendBatch(byte[] body, int rows, int attempt) throws IOException, InterruptedException {
            if (label == null) {
                label = config.labelPrefix() + "_" + UUID.randomUUID();
            }
            String frontend = config.fenodes().get(attempt % config.fenodes().size());
            URI uri = URI.create(frontend + path);
            HttpResponse<String> response = load(uri, body);
            if (response.statusCode() == 307 || response.statusCode() == 308) {
                response = load(backend(uri, response), body);
            }
            if (response.statusCode() / 100 != 2) {
                throw new IllegalStateException("Doris Stream Load failed with HTTP status " + response.statusCode() + ".");
            }
            verifyLoad(response.body(), rows);
            label = null;
        }

        private HttpResponse<String> load(URI uri, byte[] body) throws IOException, InterruptedException {
            HttpRequest.Builder builder = request(uri)
                    .expectContinue(true)
                    .header("Content-Type", "application/json")
                    .header("format", "json")
                    .header("read_json_by_line", "true")
                    .header("max_filter_ratio", "0")
                    .header("label", label);
            if (config.strictMode()) builder.header("strict_mode", "true");
            if (config.loadTimeoutSeconds() > 0) builder.header("timeout", Integer.toString(config.loadTimeoutSeconds()));
            return send(builder.PUT(HttpRequest.BodyPublishers.ofByteArray(body)).build());
        }

        private URI backend(URI frontend, HttpResponse<String> response) {
            String location = response.headers().firstValue("Location")
                    .orElseThrow(() -> new IllegalStateException("Doris redirect is missing Location."));
            URI target;
            try {
                target = frontend.resolve(location);
            } catch (IllegalArgumentException invalid) {
                throw new IllegalStateException("Invalid Doris Stream Load redirect.");
            }
            if (target.getHost() == null || target.getPort() == 0 || target.getPort() > 65535
                    || target.getUserInfo() != null || target.getFragment() != null || !path.equals(target.getRawPath())
                    || !("https".equalsIgnoreCase(target.getScheme())
                    || ("http".equalsIgnoreCase(target.getScheme()) && "http".equalsIgnoreCase(frontend.getScheme())))) {
                throw new IllegalStateException("Invalid Doris Stream Load redirect.");
            }
            return target;
        }

        private void verifyLoad(String body, int rows) throws IOException {
            JsonNode result;
            try {
                result = JSON.readTree(body);
            } catch (JsonProcessingException invalid) {
                throw new IllegalStateException("Invalid Doris Stream Load response.");
            }
            if (result.has("Label") && !label.equals(result.path("Label").textValue())) {
                throw new IllegalStateException("Doris Stream Load returned a different label.");
            }
            String status = result.path("Status").asText();
            if ("Label Already Exists".equals(status)) {
                String existing = result.path("ExistingJobStatus").asText();
                if ("FINISHED".equals(existing)) {
                    return;
                }
                if ("RUNNING".equals(existing)) {
                    throw new IOException("Doris Stream Load is still running for this label.");
                }
            }
            // Publish Timeout means committed but not yet visible. Re-inserting may duplicate the batch.
            if (!"Success".equals(status) && !"Publish Timeout".equals(status)) {
                throw new IllegalStateException("Doris Stream Load did not confirm the batch for label " + label + ".");
            }
            checkCount(result, "NumberFilteredRows", 0);
            checkCount(result, "NumberUnselectedRows", 0);
            checkCount(result, "NumberTotalRows", rows);
            checkCount(result, "NumberLoadedRows", rows);
        }

        private static void checkCount(JsonNode result, String field, int expected) {
            JsonNode count = result.get(field);
            if (count != null && (!count.isIntegralNumber() || !count.canConvertToInt() || count.intValue() != expected)) {
                throw new IllegalStateException("Doris Stream Load returned unexpected " + field + ".");
            }
        }
    }
}

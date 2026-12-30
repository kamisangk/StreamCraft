package com.streamcraft.service.flink.client;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import com.streamcraft.service.runtime.service.FlinkConnections;
import java.net.URI;
import java.nio.file.Path;
import java.util.Map;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestTemplate;

/** A single request per operation. The deployment worker owns the durable trigger and poll schedule. */
@Component
public class FlinkSavepointClient {
    private static final int MAX_BYTES = 1024 * 1024;
    private final ObjectMapper mapper = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS, DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY);
    private final RestTemplate client;
    private final FlinkConnections connections;

    public FlinkSavepointClient(RestTemplate flinkRestTemplate, FlinkConnections connections) {
        this.client = flinkRestTemplate;
        this.connections = connections;
    }

    public record Result(String status, String location) {}

    /** The stop request was rejected. The worker still has to verify the previous job is running. */
    public static final class Refused extends RuntimeException {}

    public String stop(FlinkRuntimeTarget target, String jobId, String directory, String triggerId) {
        filePath(directory);
        var body = Map.of("targetDirectory", directory, "drain", false, "triggerId", id(triggerId));
        JsonNode response;
        try {
            response = request(target, jobId, "/stop", body);
        } catch (HttpClientErrorException error) {
            switch (error.getStatusCode().value()) {
                case 400, 401, 403 -> throw new Refused();
                default -> throw error;
            }
        }
        if (!triggerId.equals(response.path("request-id").textValue())) {
            throw new IllegalStateException("Unexpected Flink savepoint trigger.");
        }
        return triggerId;
    }

    public Result poll(FlinkRuntimeTarget target, String jobId, String requestId) {
        JsonNode response = request(target, jobId, "/savepoints/" + id(requestId), null);
        String status = response.at("/status/id").textValue();
        if ("IN_PROGRESS".equals(status)) return new Result("PENDING", null);
        if (!"COMPLETED".equals(status)) throw new IllegalStateException("Unknown savepoint status.");
        JsonNode operation = response.path("operation");
        if (operation.hasNonNull("failure-cause")) return new Result("FAILED", null);
        String location = operation.path("location").textValue();
        filePath(location);
        return new Result("COMPLETED", location);
    }

    public boolean restored(FlinkRuntimeTarget target, String jobId, String location) {
        JsonNode restored = request(target, jobId, "/checkpoints", null).at("/latest/restored");
        String path = restored.path("external_path").textValue();
        return restored.path("is_savepoint").booleanValue() && path != null
                && filePath(location).equals(filePath(path));
    }

    static Path filePath(String value) {
        if (value == null || !value.startsWith("file:/")) throw new IllegalArgumentException("Expected a file URI.");
        Path path = Path.of(URI.create(value));
        if (!path.isAbsolute() || !path.equals(path.normalize())) throw new IllegalArgumentException("Invalid savepoint path.");
        return path;
    }

    private static String id(String value) {
        if (value == null || !value.matches("[a-f0-9]{32}")) throw new IllegalArgumentException("Invalid Flink ID.");
        return value;
    }

    private JsonNode request(FlinkRuntimeTarget target, String jobId, String suffix, Map<String, ?> body) {
        String base = target.getJobManagerUrl();
        URI uri = URI.create(base + (base.endsWith("/") ? "" : "/") + "jobs/" + id(jobId) + suffix);
        FlinkConnection connection = connections.resolve(target);
        return connection.execute(headers -> connection.client(client).execute(uri,
                body == null ? HttpMethod.GET : HttpMethod.POST, request -> {
                    request.getHeaders().setAll(headers);
                    if (body != null) {
                        request.getHeaders().setContentType(MediaType.APPLICATION_JSON);
                        request.getBody().write(mapper.writeValueAsBytes(body));
                    }
                }, response -> {
                    byte[] bytes = response.getBody().readNBytes(MAX_BYTES + 1);
                    if (!response.getStatusCode().is2xxSuccessful() || bytes.length > MAX_BYTES) {
                        throw new IllegalStateException("Invalid Flink savepoint response.");
                    }
                    return mapper.readTree(bytes);
                }));
    }
}

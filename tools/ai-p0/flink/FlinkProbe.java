import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.core.StreamCraftCoreApplication;
import com.streamcraft.core.submission.FlinkSubmissionClient;
import com.streamcraft.core.submission.PackagedProgramJobGraphFactory;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.jobgraph.SavepointRestoreSettings;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;

/** Loopback only. Runtime and compile classpaths both use the shaded Core artifact. */
public class FlinkProbe {
    private static final String JOB = "123456789abcdef0123456789abcdef0";
    private static final String REFERENCE = "/api/pipelines/42/definition?deploymentId=probe-1";
    private static final String TOKEN = "synthetic-probe";
    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final ObjectMapper JSON = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        HttpServer fixture = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        String base = "http://127.0.0.1:" + fixture.getAddress().getPort();
        byte[] definition = """
                {"pipelineId":"42","nodes":[
                  {"id":"a","type":"SOURCE","name":"input","operator":"HTTP_SOURCE",
                   "config":{"url":"%s/input","maxPolls":0}},
                  {"id":"b","type":"SINK","name":"output","operator":"HTTP_SINK",
                   "config":{"url":"%s/output"}}],
                 "edges":[{"id":"ab","sourceNodeId":"a","sourcePortId":"records",
                           "targetNodeId":"b","targetPortId":"records"}]}
                """.formatted(base, base).getBytes(java.nio.charset.StandardCharsets.UTF_8);
        fixture.createContext("/", exchange -> {
            try (exchange) {
                String path = exchange.getRequestURI().toString();
                byte[] body;
                if (REFERENCE.equals(path) && exchange.getRequestMethod().equals("GET") &&
                        TOKEN.equals(exchange.getRequestHeaders().getFirst("X-StreamCraft-Internal-Token"))) {
                    System.out.println("Matched authenticated GET " + path);
                    body = definition;
                } else if (path.equals("/input") || path.equals("/output")) {
                    body = new byte[] {'[', ']'};
                } else {
                    exchange.sendResponseHeaders(403, -1);
                    return;
                }
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            }
        });
        fixture.start();
        try (MiniCluster cluster = new MiniCluster(new MiniClusterConfiguration.Builder()
                .setCommonBindAddress("127.0.0.1").withRandomPorts().build())) {
            cluster.start();
            String target = "http://127.0.0.1:" + cluster.getRestAddress().get().getPort();
            submit(args[0], base, target);
            String job = target + "/jobs/" + JOB;
            awaitState(job, "RUNNING");
            Path savepoint = stopWithSavepoint(job);
            awaitState(job, "FINISHED");
            restore(args[0], base, target, savepoint);
        } finally {
            fixture.stop(0);
        }
    }

    private static void submit(String jar, String base, String target) throws Exception {
        Path output = Path.of("submission.log");
        Process process = new ProcessBuilder("java", "-Xmx512m", "-XX:ActiveProcessorCount=2", "-jar", jar,
                "--url", base + REFERENCE, "--test-mode", "false", "--definition-auth-token", TOKEN,
                "--cluster-base-url", target, "--parallelism", "1", "--submit-only", "true", "--ship-jar", jar,
                "--job-id", JOB, "--checkpoint-storage", Path.of("checkpoints").toUri().toString())
                .redirectErrorStream(true).redirectOutput(output.toFile()).start();
        if (!process.waitFor(60, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            throw new AssertionError("Submission timed out");
        }
        var lines = Files.readAllLines(output);
        if (process.exitValue() != 0 || !lines.contains("STREAMCRAFT_JOB_ID=" + JOB)) {
            lines.forEach(System.err::println);
            throw new AssertionError("Missing submission acknowledgement");
        }
        System.out.println("Acknowledged JobID " + JOB);
    }

    private static JsonNode request(String url, String body) throws Exception {
        var builder = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(10));
        if (body != null) {
            builder.header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(body));
        }
        var response = HTTP.send(builder.build(), HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() / 100 != 2) throw new AssertionError(response.body());
        return JSON.readTree(response.body());
    }

    private static void awaitState(String job, String expected) throws Exception {
        String previous = "";
        for (int i = 0; i < 60; i++) {
            JsonNode details = request(job, null);
            if (!job.endsWith("/" + details.required("jid").asText())) throw new AssertionError("JobID mismatch");
            String state = details.required("state").asText();
            if (!previous.equals(state)) System.out.println("Raw state " + state);
            previous = state;
            if (state.equals(expected)) return;
            if (state.equals("FAILED") || state.equals("RESTARTING")) {
                throw new AssertionError(request(job + "/exceptions", null));
            }
            Thread.sleep(500);
        }
        throw new AssertionError("Did not observe " + expected);
    }

    private static Path stopWithSavepoint(String job) throws Exception {
        Path root = Files.createDirectory(Path.of("savepoints")).toRealPath();
        String body = JSON.writeValueAsString(Map.of("targetDirectory", root.toUri(), "drain", false));
        String id = request(job + "/stop", body).required("request-id").asText();
        for (int i = 0; i < 60; i++) {
            var result = request(job + "/savepoints/" + id, null);
            if (result.at("/status/id").asText().equals("COMPLETED")) {
                if (!result.at("/operation/location").isTextual()) throw new AssertionError(result);
                Path location = Path.of(URI.create(result.at("/operation/location").asText())).toRealPath();
                if (!location.startsWith(root) || Files.size(location.resolve("_metadata")) == 0) {
                    throw new AssertionError("Missing savepoint metadata");
                }
                System.out.println("Local stop-with-savepoint completed with metadata");
                return location;
            }
            Thread.sleep(500);
        }
        throw new AssertionError("Savepoint timed out");
    }

    // The packaged CLI has no restore option. Only this test supplies Flink restore settings.
    private static void restore(String jar, String base, String target, Path savepoint) throws Exception {
        String nextId = "223456789abcdef0123456789abcdef0";
        var args = List.of("--url", base + REFERENCE, "--definition-auth-token", TOKEN,
                "--test-mode", "false", "--parallelism", "1", "--job-id", nextId,
                "--checkpoint-storage", Path.of("checkpoints").toUri().toString());
        var graph = new PackagedProgramJobGraphFactory().create(jar, StreamCraftCoreApplication.class.getName(),
                args, new Configuration(), 1, nextId);
        graph.setSavepointRestoreSettings(SavepointRestoreSettings.forPath(savepoint.toUri().toString(), false));
        var submitted = new FlinkSubmissionClient(target).submit(graph);
        if (!submitted.toString().equals(nextId)) throw new AssertionError("Restore JobID mismatch");
        String job = target + "/jobs/" + nextId;
        awaitState(job, "RUNNING");
        var restored = request(job + "/checkpoints", null).at("/latest/restored");
        if (!restored.path("is_savepoint").asBoolean() ||
                !Path.of(URI.create(restored.required("external_path").asText())).toRealPath().equals(savepoint)) {
            throw new AssertionError("Missing or wrong restore evidence: " + restored);
        }
        System.out.println("Verified savepoint restore path for JobID " + nextId);
    }
}

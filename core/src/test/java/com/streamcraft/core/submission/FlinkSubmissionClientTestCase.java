package com.streamcraft.core.submission;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.streamcraft.shared.flink.FlinkEndpoint;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.configuration.SecurityOptions;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FlinkSubmissionClientTestCase {
    private static final String SECRET = "private:submission:token";
    private static final String HEADERS = "Authorization:Bearer " + SECRET + "\nX-Workspace:alpha:beta";
    private static final String PASSWORD = "test-only";
    private final AtomicReference<Request> received = new AtomicReference<>();

    @TempDir
    Path temp;

    @Test
    void usesStandardPortsAndExplicitOverrides() {
        assertEndpoint("http://flink", 80, false);
        assertEndpoint("https://flink/", 443, true);
        assertEndpoint("http://flink:8081/", 8081, false);
        assertEndpoint("https://flink:8443/", 8443, true);
    }

    private static void assertEndpoint(String url, int port, boolean https) {
        Configuration configuration = FlinkSubmissionClient.configurationFor(FlinkEndpoint.parse(url));
        assertEquals(port, configuration.get(RestOptions.PORT));
        assertEquals(https, SecurityOptions.isRestSSLEnabled(configuration));
    }

    @Test
    void submitsOverHttpWithProxyPathAndMultipleHeaders() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> respond(exchange, 202));
        server.start();
        try {
            String url = "http://127.0.0.1:" + server.getAddress().getPort() + "/edge/flink/";
            submit(url, HEADERS, null, true);
            assertRequest("/edge/flink/v1/jobs");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void rejectsMalformedHeadersAndSuppressesEchoedCredentials() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> respond(exchange, 401));
        server.createContext("/gateway/", exchange -> respond(exchange, 200));
        server.start();
        try {
            String url = "http://127.0.0.1:" + server.getAddress().getPort();
            String malformed = submit(url, HEADERS + "\nmalformed-credential", null, false);
            assertFalse(malformed.contains("malformed-credential"));
            assertTrue(malformed.contains("Invalid Flink REST client header"), malformed);
            assertNull(received.get());
            String denied = submit(url, HEADERS, null, false);
            assertTrue(denied.contains("HTTP 401"), denied);
            assertRequest("/v1/jobs");
            String gatewayError = submit(url + "/gateway", HEADERS, null, false);
            assertTrue(gatewayError.contains("HTTP 200"), gatewayError);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void requiresBothJvmTrustAndMatchingHostname() throws Exception {
        Path store = temp.resolve("localhost.p12");
        HttpsServer server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setHttpsConfigurator(new HttpsConfigurator(serverContext(store)));
        server.createContext("/", exchange -> respond(exchange, 202));
        server.start();
        try {
            int port = server.getAddress().getPort();
            String url = "https://localhost:" + port + "/proxy";
            String untrusted = submit(url, HEADERS, null, false);
            assertTrue(untrusted.contains("Flink TLS handshake failed"), untrusted);
            assertNull(received.get());
            String mismatch = submit("https://127.0.0.1:" + port, HEADERS, store, false);
            assertTrue(mismatch.contains("Flink TLS handshake failed"), mismatch);
            assertNull(received.get());
            submit(url, HEADERS, store, true);
            assertRequest("/proxy/v1/jobs");
        } finally {
            server.stop(0);
        }
    }

    private SSLContext serverContext(Path store) throws Exception {
        Process keytool = new ProcessBuilder(jdkTool("keytool"), "-genkeypair", "-alias", "server",
                "-keyalg", "RSA", "-storetype", "PKCS12", "-keystore", store.toString(),
                "-storepass", PASSWORD, "-dname", "CN=localhost", "-ext", "SAN=dns:localhost")
                .redirectErrorStream(true).start();
        assertTrue(keytool.waitFor(15, TimeUnit.SECONDS));
        assertEquals(0, keytool.exitValue(), new String(keytool.getInputStream().readAllBytes()));
        KeyStore keys = KeyStore.getInstance(store.toFile(), PASSWORD.toCharArray());
        KeyManagerFactory factory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        factory.init(keys, PASSWORD.toCharArray());
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(factory.getKeyManagers(), null, null);
        return context;
    }

    private void respond(HttpExchange exchange, int status) throws IOException {
        try (exchange) {
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.ISO_8859_1);
            received.set(new Request(exchange.getRequestMethod(), exchange.getRequestURI().getRawPath(),
                    exchange.getRequestHeaders().getFirst("Authorization"),
                    exchange.getRequestHeaders().getFirst("X-Workspace"), body));
            String json = status == 202 ? "{\"jobUrl\":\"/jobs/id\"}" : "{\"errors\":[\"" + SECRET + "\"]}";
            byte[] response = json.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, response.length);
            exchange.getResponseBody().write(response);
        }
    }

    private void assertRequest(String path) {
        Request request = received.get();
        assertEquals("POST", request.method());
        assertEquals(path, request.path());
        assertEquals("Bearer " + SECRET, request.authorization());
        assertEquals("alpha:beta", request.workspace());
        assertTrue(request.body().contains("submission-test"));
        assertFalse(request.body().contains(SECRET));
    }

    // The real RestClusterClient reads the process environment and JVM trust store.
    private String submit(String url, String headers, Path trustStore, boolean success) throws Exception {
        Path output = Files.createTempFile(temp, "submit", ".log");
        ProcessBuilder builder = new ProcessBuilder(jdkTool("java"), "-cp", System.getProperty("java.class.path"),
                FlinkSubmissionClientTestCase.class.getName(), url);
        if (trustStore != null) {
            builder.command().add(1, "-Djavax.net.ssl.trustStore=" + trustStore);
            builder.command().add(1, "-Djavax.net.ssl.trustStorePassword=" + PASSWORD);
        }
        builder.environment().put("FLINK_REST_CLIENT_HEADERS", headers);
        Process child = builder.redirectErrorStream(true).redirectOutput(output.toFile()).start();
        try {
            assertTrue(child.waitFor(20, TimeUnit.SECONDS), "Flink submission timed out");
            String log = Files.readString(output, StandardCharsets.ISO_8859_1);
            assertFalse(log.contains(SECRET));
            if (success) {
                assertEquals(0, child.exitValue(), log);
            } else {
                assertNotEquals(0, child.exitValue(), log);
            }
            return log;
        } finally {
            child.destroyForcibly();
        }
    }

    private static String jdkTool(String tool) {
        return Path.of(System.getProperty("java.home"), "bin", tool).toString();
    }

    public static void main(String[] args) throws Exception {
        JobGraph job = new JobGraph("submission-test");
        assertEquals(job.getJobID(), new FlinkSubmissionClient(args[0]).submit(job));
    }

    private record Request(String method, String path, String authorization, String workspace, String body) {
    }
}

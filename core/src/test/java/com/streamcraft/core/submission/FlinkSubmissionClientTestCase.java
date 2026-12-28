package com.streamcraft.core.submission;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.shared.flink.FlinkEndpoint;
import com.streamcraft.shared.flink.FlinkTls;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsParameters;
import com.sun.net.httpserver.HttpsServer;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManagerFactory;
import org.apache.flink.client.deployment.StandaloneClusterId;
import org.apache.flink.client.program.rest.RestClusterClient;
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
        Configuration configuration = FlinkSubmissionClient.configurationFor(FlinkEndpoint.parse(url), FlinkTls.none());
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
        Path store = temp.resolve("localhost.jks");
        HttpsServer server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        KeyStore keys = generateKeys(store, "localhost", "JKS");
        server.setHttpsConfigurator(new HttpsConfigurator(serverContext(keys, null)));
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

    @Test
    void submitsWithCustomCaAndRequiresMatchingHostname() throws Exception {
        Path caStore = temp.resolve("root.p12");
        Path serverStore = temp.resolve("server.p12");
        Path csr = temp.resolve("localhost.csr");
        Path signed = temp.resolve("localhost.der");
        keytool(caStore, "root", "-genkeypair", "-keyalg", "RSA", "-dname", "CN=Root", "-ext", "bc=ca:true");
        Certificate ca = KeyStore.getInstance(caStore.toFile(), PASSWORD.toCharArray()).getCertificate("root");
        KeyStore serverKeys = generateKeys(serverStore, "localhost", "PKCS12");
        keytool(serverStore, "localhost", "-certreq", "-file", csr.toString());
        keytool(caStore, "root", "-gencert", "-infile", csr.toString(), "-outfile", signed.toString(),
                "-ext", "SAN=dns:localhost", "-ext", "EKU=serverAuth");
        try (var input = Files.newInputStream(signed)) {
            Certificate leaf = CertificateFactory.getInstance("X.509").generateCertificate(input);
            char[] password = PASSWORD.toCharArray();
            serverKeys.setKeyEntry("localhost", serverKeys.getKey("localhost", password), password,
                    new Certificate[]{leaf, ca});
        }
        FlinkTls tls = new FlinkTls(encode(ca.getEncoded()), null, null, null);
        HttpsServer server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setHttpsConfigurator(new HttpsConfigurator(serverContext(serverKeys, null)));
        server.createContext("/", exchange -> respond(exchange, 202));
        server.start();
        try {
            int port = server.getAddress().getPort();
            String mismatch = submitWithTls("https://127.0.0.1:" + port, tls, false);
            assertTrue(mismatch.contains("Flink TLS handshake failed"), mismatch);
            assertNull(received.get());
            submitWithTls("https://localhost:" + port, tls, true);
            assertRequest("/v1/jobs");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void submitsOnlyWithATrustedClientCertificate() throws Exception {
        KeyStore serverKeys = generateKeys(temp.resolve("server.p12"), "localhost", "PKCS12");
        KeyStore clientKeys = generateKeys(temp.resolve("client.jks"), "client", "JKS");
        KeyStore clientTrust = trustStore("PKCS12", clientKeys.getCertificate("client"));
        HttpsServer server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setHttpsConfigurator(new HttpsConfigurator(serverContext(serverKeys, clientTrust)) {
            @Override
            public void configure(HttpsParameters params) {
                SSLParameters ssl = getSSLContext().getDefaultSSLParameters();
                ssl.setNeedClientAuth(true);
                params.setSSLParameters(ssl);
            }
        });
        server.createContext("/", exchange -> respond(exchange, 202));
        server.start();
        try {
            String url = "https://localhost:" + server.getAddress().getPort() + "/mtls";
            String ca = encode((pem(clientKeys.getCertificate("client")) + pem(serverKeys.getCertificate("localhost")))
                    .getBytes(StandardCharsets.US_ASCII));
            assertClientRejected(url, new FlinkTls(ca, null, null, null));
            assertClientRejected(url, new FlinkTls(ca, null, encode(serverKeys), PASSWORD));
            submitWithTls(url, new FlinkTls(ca, null, encode(clientKeys), PASSWORD), true);
            assertRequest("/mtls/v1/jobs");
        } finally {
            server.stop(0);
        }
    }

    private void assertClientRejected(String url, FlinkTls tls) throws Exception {
        Configuration config = FlinkSubmissionClient.configurationFor(FlinkEndpoint.parse(url), tls);
        // HttpsServer can close the connection without sending a TLS alert.
        // Skip Flink's minute of retries for that EOF in these rejection cases.
        config.set(RestOptions.RETRY_MAX_ATTEMPTS, 0);
        try (var client = new RestClusterClient<>(config, StandaloneClusterId.getInstance())) {
            var submission = client.submitJob(new JobGraph("submission-test"));
            assertThrows(ExecutionException.class, () -> submission.get(15, TimeUnit.SECONDS));
        }
        assertNull(received.get());
    }

    @Test
    void loadsBothStoreTypesAndRejectsInvalidCredentialsWithoutLeaks() throws Exception {
        SSLContext original = SSLContext.getDefault();
        assertFalse(FlinkTls.none().enabled());
        assertFalse(new FlinkTls("", null, "", null).enabled());
        KeyStore keys = generateKeys(temp.resolve("client.p12"), "client", "PKCS12");
        for (String type : new String[]{"JKS", "PKCS12"}) {
            String trust = encode(trustStore(type, keys.getCertificate("client")));
            String client = encode(keys);
            FlinkTls tls = new FlinkTls(trust, PASSWORD, client, PASSWORD);
            tls.sslContext();
            assertFalse(tls.toString().contains(PASSWORD));
            assertFalse(tls.toString().contains(trust));
            assertFalse(tls.toString().contains(client));
            assertThrows(IllegalArgumentException.class, () -> new FlinkTls(trust, "wrong", null, null).sslContext());
            assertThrows(IllegalArgumentException.class, () -> new FlinkTls(null, null, trust, PASSWORD).sslContext());
            assertThrows(IllegalArgumentException.class, () -> new FlinkTls(null, null, client, "wrong").sslContext());
            assertThrows(IllegalArgumentException.class,
                    () -> FlinkSubmissionClient.configurationFor(FlinkEndpoint.parse("http://localhost"), tls));
        }
        assertSame(original, SSLContext.getDefault());
        String invalid = submitWithTls("https://localhost", new FlinkTls(null, null, encode(keys), "wrong"), false);
        assertTrue(invalid.contains("Invalid Flink TLS"), invalid);
    }

    @Test
    void rejectsMalformedTlsFileWithoutEchoingInput() throws Exception {
        Path json = temp.resolve("malformed.json");
        Files.writeString(json, "{\"keyStorePassword\":" + PASSWORD + "}");
        String log = submit("https://localhost", HEADERS, null, json, false);
        assertTrue(log.contains("Cannot read Flink TLS configuration"), log);
    }

    private static String pem(Certificate certificate) throws Exception {
        return "-----BEGIN CERTIFICATE-----\n" + encode(certificate.getEncoded()) + "\n-----END CERTIFICATE-----\n";
    }

    private static String encode(KeyStore store) throws Exception {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        store.store(output, PASSWORD.toCharArray());
        return encode(output.toByteArray());
    }

    private static String encode(byte[] bytes) {
        return Base64.getEncoder().encodeToString(bytes);
    }

    private static KeyStore trustStore(String type, Certificate cert) throws Exception {
        KeyStore trusted = KeyStore.getInstance(type);
        trusted.load(null, null);
        trusted.setCertificateEntry("trusted", cert);
        return trusted;
    }

    private KeyStore generateKeys(Path store, String host, String type) throws Exception {
        keytool(store, host, "-genkeypair", "-keyalg", "RSA", "-storetype", type,
                "-dname", "CN=" + host, "-ext", "SAN=dns:" + host);
        return KeyStore.getInstance(store.toFile(), PASSWORD.toCharArray());
    }

    private static void keytool(Path store, String alias, String... arguments) throws Exception {
        List<String> command = new ArrayList<>(List.of(jdkTool("keytool"), "-alias", alias,
                "-keystore", store.toString(), "-storepass:env", "TEST_PASSWORD", "-keypass:env", "TEST_PASSWORD"));
        command.addAll(List.of(arguments));
        ProcessBuilder builder = new ProcessBuilder(command).redirectErrorStream(true);
        builder.environment().put("TEST_PASSWORD", PASSWORD);
        Process keytool = builder.start();
        assertTrue(keytool.waitFor(15, TimeUnit.SECONDS));
        assertEquals(0, keytool.exitValue(), new String(keytool.getInputStream().readAllBytes()));
    }

    private SSLContext serverContext(KeyStore keys, KeyStore trustStore) throws Exception {
        KeyManagerFactory factory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        factory.init(keys, PASSWORD.toCharArray());
        SSLContext context = SSLContext.getInstance("TLS");
        TrustManagerFactory trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trust.init(trustStore);
        context.init(factory.getKeyManagers(), trust.getTrustManagers(), null);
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
        assertFalse(request.body().contains(PASSWORD));
    }

    // The real RestClusterClient reads the process environment and JVM trust store.
    private String submit(String url, String headers, Path trustStore, boolean success) throws Exception {
        return submit(url, headers, trustStore, null, success);
    }

    private String submitWithTls(String url, FlinkTls tls, boolean success) throws Exception {
        Path json = temp.resolve("tls.json");
        new ObjectMapper().writeValue(json.toFile(), tls);
        String log = submit(url, HEADERS, null, json, success);
        if (tls.keyStore() != null) {
            assertFalse(log.contains(tls.keyStore()));
            if (received.get() != null) assertFalse(received.get().body().contains(tls.keyStore()));
        }
        return log;
    }

    private String submit(String url, String headers, Path trustStore, Path tlsFile, boolean success) throws Exception {
        Path output = Files.createTempFile(temp, "submit", ".log");
        ProcessBuilder builder = new ProcessBuilder(jdkTool("java"), "-cp", System.getProperty("java.class.path"),
                FlinkSubmissionClientTestCase.class.getName(), url);
        if (trustStore != null) {
            builder.command().add(1, "-Djavax.net.ssl.trustStore=" + trustStore);
            builder.command().add(1, "-Djavax.net.ssl.trustStoreType=JKS");
        }
        builder.environment().put("FLINK_REST_CLIENT_HEADERS", headers);
        builder.environment().remove("STREAMCRAFT_FLINK_TLS_FILE");
        if (tlsFile != null) builder.environment().put("STREAMCRAFT_FLINK_TLS_FILE", tlsFile.toString());
        Process child = builder.redirectErrorStream(true).redirectOutput(output.toFile()).start();
        try {
            assertTrue(child.waitFor(20, TimeUnit.SECONDS), "Flink submission timed out");
            String log = Files.readString(output, StandardCharsets.ISO_8859_1);
            assertFalse(log.contains(SECRET));
            assertFalse(log.contains(PASSWORD));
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

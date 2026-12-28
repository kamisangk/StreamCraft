package com.streamcraft.service.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.user;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.streamcraft.service.runtime.model.RuntimeTargetStatus;
import com.streamcraft.service.runtime.service.FlinkRuntimeTargetService;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsParameters;
import com.sun.net.httpserver.HttpsServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcPrint;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;

@SpringBootTest(properties = {
        "streamcraft.auth.remember-me-key=test-remember-me-key",
        "streamcraft.internal.token=test-internal-token",
        "streamcraft.runtime-target.validation-interval=3600000",
        "spring.datasource.url=jdbc:h2:mem:flink-mtls-${random.uuid};DB_CLOSE_DELAY=-1;MODE=PostgreSQL",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.hikari.maximum-pool-size=2",
        "spring.datasource.username=sa",
        "spring.datasource.password="
})
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
class FlinkTlsIntegrationTestCase {
    private static final String PASSWORD = UUID.randomUUID().toString();
    private static final String SECRET = "test-client-secret";
    private static final String TOKEN = "test-access-token";
    private final AtomicInteger tokenCalls = new AtomicInteger();
    private final AtomicInteger overviewCalls = new AtomicInteger();
    @TempDir Path temp;
    @Autowired MockMvc mvc;
    @Autowired ObjectMapper mapper;
    @Autowired FlinkRuntimeTargetService targets;

    @DynamicPropertySource
    static void encryptionKey(DynamicPropertyRegistry registry) {
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        registry.add("STREAMCRAFT_FLINK_CREDENTIAL_KEY", () -> Base64.getEncoder().encodeToString(key));
    }

    @Test
    void savesAndReusesOAuthCredentialsAndClientCertificateForMutualTls() throws Exception {
        KeyStore serverKeys = generateKeys("localhost");
        KeyStore clientKeys = generateKeys("client");
        String ca = Base64.getEncoder().encodeToString(serverKeys.getCertificate("localhost").getEncoded());
        String client = Base64.getEncoder().encodeToString(Files.readAllBytes(temp.resolve("client.p12")));
        HttpsServer server = startGateway(serverKeys, clientKeys);
        try {
            String url = "https://127.0.0.1:" + server.getAddress().getPort();
            ObjectNode config = mapper.createObjectNode().put("jobManagerUrl", url + "/proxy/")
                    .put("authType", "OAUTH2").put("tokenUrl", url + "/token/").put("clientId", "flink")
                    .put("scope", "read").put("customCa", true).put("mtls", true);
            ObjectNode full = config.deepCopy().put("clientSecret", SECRET).put("trustStore", ca)
                    .put("keyStore", client).put("keyStorePassword", PASSWORD);

            ObjectNode untrusted = full.deepCopy().put("customCa", false);
            untrusted.remove("trustStore");
            save(untrusted).andExpect(status().isBadRequest());
            assertThat(targets.findTarget()).isEmpty();
            assertThat(tokenCalls.get()).isZero();
            String saved = save(full).andExpect(status().isOk()).andExpect(jsonPath("$.status").value("CONNECTED"))
                    .andExpect(jsonPath("$.flinkVersion").value("2.2.0")).andReturn().getResponse().getContentAsString();
            var first = targets.requireTarget();
            assertThat(first.getEncryptedTls()).startsWith("v1:").doesNotContain(ca, client, PASSWORD);
            assertThat(first.getEncryptedHeaders()).startsWith("v1:").doesNotContain(SECRET, TOKEN);
            assertThat(saved).doesNotContain(SECRET, TOKEN, PASSWORD, ca, client, first.getEncryptedTls(), first.getEncryptedHeaders());
            assertThat(tokenCalls.get()).isPositive();
            assertThat(overviewCalls.get()).isOne();

            // Keep the custom CA but withdraw the client identity. A failed handshake must not replace the saved target.
            save(config.deepCopy().put("mtls", false)).andExpect(status().isBadRequest());
            assertThat(targets.requireTarget().getEncryptedTls()).isEqualTo(first.getEncryptedTls());
            assertThat(overviewCalls.get()).isOne();

            save(config).andExpect(status().isOk()).andExpect(jsonPath("$.status").value("CONNECTED"));
            assertThat(targets.revalidate().getStatus()).isEqualTo(RuntimeTargetStatus.CONNECTED);
            assertThat(overviewCalls.get()).isEqualTo(3);
            var stored = targets.requireTarget();
            String read = mvc.perform(get("/api/runtime-target").with(user("admin")))
                    .andExpect(status().isOk()).andExpect(jsonPath("$.customCa").value(true))
                    .andExpect(jsonPath("$.mtls").value(true)).andExpect(jsonPath("$.authType").value("OAUTH2"))
                    .andReturn().getResponse().getContentAsString();
            assertThat(read).doesNotContain(SECRET, TOKEN, PASSWORD, ca, client, stored.getEncryptedTls(), stored.getEncryptedHeaders());
        } finally {
            server.stop(0);
        }
    }

    private ResultActions save(ObjectNode payload) throws Exception {
        return mvc.perform(put("/api/runtime-target/standalone").with(user("admin")).with(csrf())
                .contentType(MediaType.APPLICATION_JSON).content(mapper.writeValueAsBytes(payload)));
    }

    private HttpsServer startGateway(KeyStore serverKeys, KeyStore clientKeys) throws Exception {
        KeyStore trust = KeyStore.getInstance("PKCS12");
        trust.load(null, null);
        trust.setCertificateEntry("client", clientKeys.getCertificate("client"));
        var trustManagers = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trustManagers.init(trust);
        var keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        keys.init(serverKeys, PASSWORD.toCharArray());
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(keys.getKeyManagers(), trustManagers.getTrustManagers(), null);
        HttpsServer server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setHttpsConfigurator(new HttpsConfigurator(context) {
            @Override
            public void configure(HttpsParameters parameters) {
                var ssl = getSSLContext().getDefaultSSLParameters();
                ssl.setNeedClientAuth(true);
                parameters.setSSLParameters(ssl);
            }
        });
        String basic = "Basic " + Base64.getEncoder().encodeToString(("flink:" + SECRET).getBytes(StandardCharsets.UTF_8));
        server.createContext("/token/", exchange -> {
            tokenCalls.incrementAndGet();
            String form = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            boolean valid = "POST".equals(exchange.getRequestMethod()) && form.equals("grant_type=client_credentials&scope=read")
                    && basic.equals(exchange.getRequestHeaders().getFirst("Authorization"));
            respond(exchange, valid, "{\"access_token\":\"" + TOKEN + "\",\"token_type\":\"Bearer\",\"expires_in\":300}");
        });
        server.createContext("/proxy/overview", exchange -> {
            overviewCalls.incrementAndGet();
            boolean valid = "GET".equals(exchange.getRequestMethod())
                    && ("Bearer " + TOKEN).equals(exchange.getRequestHeaders().getFirst("Authorization"));
            respond(exchange, valid, "{\"flink-version\":\"2.2.0\",\"taskmanagers\":1,\"slots-total\":4,\"slots-available\":3}");
        });
        server.start();
        return server;
    }

    private void respond(HttpExchange exchange, boolean valid, String json) throws IOException {
        try (exchange) {
            byte[] bytes = (valid ? json : "{}").getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(valid ? 200 : 401, bytes.length);
            exchange.getResponseBody().write(bytes);
        }
    }

    private KeyStore generateKeys(String name) throws Exception {
        Path store = temp.resolve(name + ".p12");
        String tool = System.getProperty("os.name").startsWith("Windows") ? "keytool.exe" : "keytool";
        String san = name.equals("localhost") ? "dns:localhost,ip:127.0.0.1" : "dns:client";
        ProcessBuilder builder = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", tool).toString(),
                "-genkeypair", "-keyalg", "RSA", "-alias", name, "-dname", "CN=" + name, "-ext", "SAN=" + san,
                "-keystore", store.toString(), "-storetype", "PKCS12", "-storepass:env", "TEST_STORE_PASSWORD",
                "-keypass:env", "TEST_STORE_PASSWORD").redirectErrorStream(true);
        builder.environment().put("TEST_STORE_PASSWORD", PASSWORD);
        Process process = builder.start();
        if (!process.waitFor(20, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            throw new AssertionError("keytool timed out");
        }
        assertThat(process.exitValue()).as("keytool: %s", new String(process.getInputStream().readAllBytes())).isZero();
        return KeyStore.getInstance(store.toFile(), PASSWORD.toCharArray());
    }
}

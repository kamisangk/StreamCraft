package com.streamcraft.service.flink.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.shared.flink.FlinkTls;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.AclFileAttributeView;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FlinkSubmissionTlsTestCase {
    private static final FlinkTls TLS = new FlinkTls("Y2E=", "密码", "a2V5", "passphrase");
    private static final String TLS_FILE = "STREAMCRAFT_FLINK_TLS_FILE";
    private final LocalCoreProcessClient.DefaultProcessRunner runner = new LocalCoreProcessClient.DefaultProcessRunner();

    @Test
    void readsOneConnectionAndHidesTlsOnlyFailureOutput() {
        AtomicInteger lookups = new AtomicInteger();
        AtomicInteger headerRequests = new AtomicInteger();
        FlinkTargetConnections targets = url -> {
            assertThat(url).isEqualTo("https://flink");
            lookups.incrementAndGet();
            return new FlinkConnection(TLS, null, () -> {
                headerRequests.incrementAndGet();
                return Map.of();
            }, null);
        };
        var process = new LocalCoreProcessClient.ProcessRunner() {
            @Override
            public LocalCoreProcessClient.ProcessExecutionResult execute(List<String> command) {
                throw new AssertionError("Missing TLS");
            }

            @Override
            public LocalCoreProcessClient.ProcessExecutionResult execute(List<String> command,
                    Map<String, String> headers, FlinkTls tls) {
                assertThat(headers).isEmpty();
                assertThat(tls).isEqualTo(TLS);
                assertThat(command.toString()).doesNotContain(TLS.keyStorePassword(), TLS.keyStore(), TLS.trustStore());
                return new LocalCoreProcessClient.ProcessExecutionResult(9, TLS.keyStorePassword());
            }
        };
        var client = new LocalCoreProcessClient("java", process, targets);
        var request = new CoreSubmitRequest("https://flink", "core.jar", "http://service/definition", false, 1, null);
        assertThatThrownBy(() -> client.submit(request)).hasMessage("Core submission process exited with code 9.");
        assertThat(lookups).hasValue(1);
        assertThat(headerRequests).hasValue(1);
    }

    @Test
    void onlySubmissionReceivesPrivateTlsFileAndCleansUpAfterExit(@TempDir Path directory) throws Exception {
        Path receipt = directory.resolve("receipt");
        var result = runner.execute(command("submit", receipt), Map.of("X-Tenant", "tenant"), TLS);
        assertThat(result.exitCode()).as(result.output()).isZero();
        assertRemoved(receipt);
        var failed = runner.execute(command("fail", receipt), Map.of(), TLS);
        assertThat(failed.exitCode()).isEqualTo(7);
        assertRemoved(receipt);
    }

    @Test
    void cleanupRunsAfterTimeout(@TempDir Path directory) throws Exception {
        Path receipt = directory.resolve("receipt");
        assertThatThrownBy(() -> runner.execute(command("wait", receipt), 3L, Map.of(), TLS))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("Timed out");
        assertRemoved(receipt);
    }

    @Test
    void removesInheritedTlsFileForPlainSubmissionAndPreview(@TempDir Path directory) throws Exception {
        var builder = new ProcessBuilder(command("parent", directory)).redirectErrorStream(true);
        builder.environment().put(TLS_FILE, directory.resolve("inherited.json").toString());
        Process parent = builder.start();
        try {
            assertThat(parent.waitFor(20, TimeUnit.SECONDS)).isTrue();
            assertThat(parent.exitValue()).as(new String(parent.getInputStream().readAllBytes(), StandardCharsets.UTF_8)).isZero();
        } finally {
            parent.destroyForcibly();
        }
    }

    private static void assertRemoved(Path receipt) throws IOException {
        Path file = Path.of(Files.readString(receipt));
        assertThat(file).doesNotExist();
        assertThat(file.getParent()).doesNotExist();
        Files.delete(receipt);
    }

    private static List<String> command(String mode, Path receipt) {
        return List.of(LocalCoreProcessClient.resolveJavaCommand(), "-cp", System.getProperty("java.class.path"),
                FlinkSubmissionTlsTestCase.class.getName(), mode, receipt.toString());
    }

    public static void main(String[] args) throws Exception {
        String mode = args[0];
        Path receipt = Path.of(args[1]);
        String tlsPath = System.getenv(TLS_FILE);
        if (mode.equals("parent")) {
            assertThat(tlsPath).isNotNull();
            var runner = new LocalCoreProcessClient.DefaultProcessRunner();
            var command = command("plain", receipt);
            assertThat(runner.execute(command, Map.of()).exitCode()).isZero();
            assertThat(runner.execute(command, 10L).exitCode()).isZero();
            return;
        }
        if (mode.equals("plain")) {
            assertThat(tlsPath).isNull();
            return;
        }
        Path file = Path.of(tlsPath);
        Files.writeString(receipt, tlsPath);
        if (mode.equals("wait")) {
            Thread.sleep(30_000);
            return;
        }
        if (mode.equals("fail")) {
            System.exit(7);
        }
        assertThat(System.getenv("FLINK_REST_CLIENT_HEADERS")).isEqualTo("X-Tenant:tenant");
        assertThat(new ObjectMapper().readValue(Files.readString(file), FlinkTls.class)).isEqualTo(TLS);
        Path directory = file.getParent();
        if (directory.getFileSystem().supportedFileAttributeViews().contains("posix")) {
            assertThat(Files.getPosixFilePermissions(directory)).isEqualTo(PosixFilePermissions.fromString("rwx------"));
            assertThat(Files.getPosixFilePermissions(file)).isEqualTo(PosixFilePermissions.fromString("rw-------"));
        } else {
            AclFileAttributeView view = Files.getFileAttributeView(file, AclFileAttributeView.class);
            assertThat(view.getAcl()).extracting(entry -> entry.principal()).containsOnly(view.getOwner());
        }
    }
}

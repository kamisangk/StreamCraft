package com.streamcraft.service.flink.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class LocalCoreProcessLifecycleTest {
    private static final String MARKER = "STREAMCRAFT_JOB_ID=0123456789abcdef0123456789abcdef";
    private final LocalCoreProcessClient.DefaultProcessRunner runner = new LocalCoreProcessClient.DefaultProcessRunner();

    @Test
    void submissionFailuresNeverEchoCoreOutputEvenWithoutFlinkAuthentication() {
        var request = new CoreSubmitRequest("http://flink:8081", "core.jar",
                "http://service/pipelines/1/definition?deploymentId=reference", false, 1, "test-token");
        var client = new LocalCoreProcessClient("java", command ->
                new LocalCoreProcessClient.ProcessExecutionResult(9, String.join(" ", command)));
        assertThatThrownBy(() -> client.submit(request)).hasMessage("Core submission process exited with code 9.");
        var timedOut = new LocalCoreProcessClient("java", command ->
                new LocalCoreProcessClient.ProcessExecutionResult(9, "Timed out " + String.join(" ", command)));
        assertThatThrownBy(() -> timedOut.submit(request))
                .hasMessage("Core submission process exited with code 9 after a timeout.");
    }

    @Test
    void drainsLongLinesAndKeepsJobIdAndRecentDiagnostics() throws Exception {
        var result = runner.execute(command("verbose"), 15);
        assertThat(result.exitCode()).isZero();
        assertThat(result.output().length()).isLessThanOrEqualTo(65536);
        assertThat(result.output()).contains(MARKER).contains("last diagnostic");
    }

    @Test
    void interruptionReapsCoreBeforeReturning(@TempDir Path directory) throws Exception {
        Path ready = directory.resolve("pid");
        List<String> command = command(ready.toString());
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread worker = new Thread(() -> {
            try {
                runner.execute(command, 20);
            } catch (Exception exception) {
                failure.set(exception);
            }
        });
        worker.start();
        try {
            await().atMost(Duration.ofSeconds(10)).until(() -> Files.exists(ready) && Files.size(ready) > 0);
            ProcessHandle child = ProcessHandle.of(Long.parseLong(Files.readString(ready))).orElseThrow();
            try {
                worker.interrupt();
                worker.join(7000);
                assertThat(failure.get()).isInstanceOf(InterruptedException.class);
                assertThat(child.isAlive()).isFalse();
            } finally {
                if (child.isAlive()) {
                    child.destroyForcibly();
                }
            }
        } finally {
            worker.interrupt();
        }
    }

    @Test
    void timeoutReapsCore(@TempDir Path directory) throws Exception {
        Path ready = directory.resolve("pid");
        assertThatThrownBy(() -> runner.execute(command(ready.toString()), 3))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("Timed out");
        assertThat(ProcessHandle.of(Long.parseLong(Files.readString(ready))).filter(ProcessHandle::isAlive)).isEmpty();
    }

    private List<String> command(String mode) throws Exception {
        var classes = Path.of(Child.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        return List.of(LocalCoreProcessClient.resolveJavaCommand(), "-cp", classes.toString(), Child.class.getName(), mode);
    }

    public static class Child {
        public static void main(String[] args) throws Exception {
            if (args[0].equals("verbose")) {
                System.out.println("x".repeat(1024 * 1024));
                System.out.println(MARKER);
                System.out.println("y".repeat(1024 * 1024));
                System.err.println("last diagnostic");
                return;
            }
            Files.writeString(Path.of(args[0]), Long.toString(ProcessHandle.current().pid()));
            Thread.sleep(30000);
        }
    }
}

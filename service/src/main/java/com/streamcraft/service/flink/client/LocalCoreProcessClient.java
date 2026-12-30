package com.streamcraft.service.flink.client;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.service.flink.FlinkParallelismResolver;
import com.streamcraft.service.pipeline.client.SubmitFlinkJobResponse;
import com.streamcraft.service.runtime.service.FlinkCredentialStore;
import com.streamcraft.shared.UpgradeCompatibility;
import com.streamcraft.shared.flink.FlinkTls;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.AclEntry;
import java.nio.file.attribute.AclEntryFlag;
import java.nio.file.attribute.AclEntryPermission;
import java.nio.file.attribute.AclEntryType;
import java.nio.file.attribute.AclFileAttributeView;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarFile;

public class LocalCoreProcessClient implements CoreSubmissionClient {

    static final long PROCESS_TIMEOUT_SECONDS = 60L;
    private static final String JOB_ID_MARKER = "STREAMCRAFT_JOB_ID=";

    private final String javaCommand;
    private final ProcessRunner processRunner;
    private final FlinkTargetConnections connections;

    public LocalCoreProcessClient() {
        this(url -> FlinkConnection.plain(Map.of()));
    }

    public LocalCoreProcessClient(FlinkTargetConnections connections) {
        this(resolveJavaCommand(), new DefaultProcessRunner(), connections);
    }

    LocalCoreProcessClient(String javaCommand, ProcessRunner processRunner) {
        this(javaCommand, processRunner, url -> FlinkConnection.plain(Map.of()));
    }

    LocalCoreProcessClient(String javaCommand, ProcessRunner processRunner, FlinkTargetConnections connections) {
        this.connections = connections;
        this.javaCommand = javaCommand;
        this.processRunner = processRunner;
    }

    @Override
    public boolean supportsRestore(String coreJarPath) {
        if (coreJarPath == null || coreJarPath.isBlank()) return false;
        try (JarFile jar = new JarFile(coreJarPath)) {
            return jar.getJarEntry("com/streamcraft/core/submission/FilterV1Submission.class") != null;
        } catch (IOException e) {
            return false;
        }
    }

    @Override
    public SubmitFlinkJobResponse submit(CoreSubmitRequest request) {
        if (request == null) {
            throw new IllegalArgumentException("Submit request is required.");
        }
        if (request.coreJarPath() == null || request.coreJarPath().isBlank()) {
            throw new IllegalArgumentException("Core jar path is required.");
        }
        if (request.clusterBaseUrl() == null || request.clusterBaseUrl().isBlank()) {
            throw new IllegalArgumentException("Cluster base URL is required.");
        }
        if (request.pipelineDefinitionUrl() == null || request.pipelineDefinitionUrl().isBlank()) {
            throw new IllegalArgumentException("Pipeline definition URL is required.");
        }

        List<String> command = new ArrayList<>();
        command.add(javaCommand);
        command.add("-jar");
        command.add(request.coreJarPath());
        command.add("--url");
        command.add(request.pipelineDefinitionUrl());
        command.add("--test-mode");
        command.add(String.valueOf(request.testMode()));
        if (request.definitionAuthToken() != null && !request.definitionAuthToken().isBlank()) {
            command.add("--definition-auth-token");
            command.add(request.definitionAuthToken());
        }
        command.add("--cluster-base-url");
        command.add(request.clusterBaseUrl());
        command.add("--parallelism");
        command.add(String.valueOf(FlinkParallelismResolver.resolve(request.parallelism())));
        command.add("--submit-only");
        command.add("true");
        command.add("--ship-jar");
        command.add(request.coreJarPath());
        if (request.jobId() != null && !request.jobId().isBlank()) {
            command.add("--job-id");
            command.add(request.jobId());
        }
        if (request.deploymentNamespace() != null && !request.deploymentNamespace().isBlank()) {
            command.add("--deployment-namespace");
            command.add(request.deploymentNamespace());
        }
        if (request.operatorIdentity() != null || request.restoreSavepoint() != null) {
            // Older Core packages may silently ignore unfamiliar options and start fresh.
            if (!UpgradeCompatibility.IDENTITY.equals(request.operatorIdentity()) || !supportsRestore(request.coreJarPath())) {
                throw new IllegalStateException("Core does not support the required operator identity.");
            }
            command.add("--operator-identity");
            command.add(request.operatorIdentity());
            if (request.restoreSavepoint() != null) {
                FlinkSavepointClient.filePath(request.restoreSavepoint());
                command.add("--restore-savepoint");
                command.add(request.restoreSavepoint());
            }
        }
        addCheckpointOption(command, "--checkpoint-storage", request.checkpointStorage());
        addCheckpointOption(command, "--checkpoint-interval-ms", request.checkpointIntervalMs());
        addCheckpointOption(command, "--checkpoint-timeout-ms", request.checkpointTimeoutMs());
        addCheckpointOption(command, "--restart-attempts", request.restartAttempts());
        addCheckpointOption(command, "--restart-delay-ms", request.restartDelayMs());

        try {
            FlinkConnection connection = connections.connection(request.clusterBaseUrl());
            Map<String, String> credentials = connection.headers();
            FlinkTls tls = connection.tls();
            ProcessExecutionResult result = processRunner.execute(command, credentials, tls);
            if (result.exitCode() != 0) {
                // Even without Flink authentication the process can print the protected definition URL and token.
                String diagnostic = result.output() == null ? "" : result.output().toLowerCase(java.util.Locale.ROOT);
                boolean uncertain = diagnostic.contains("timeout") || diagnostic.contains("timed out");
                throw new IllegalStateException("Core submission process exited with code "
                        + result.exitCode() + (uncertain ? " after a timeout." : "."));
            }

            String jobId = extractJobId(result.output());
            if (jobId == null || jobId.isBlank()) {
                throw new IllegalStateException("Core submission process did not return " + JOB_ID_MARKER + " in output.");
            }
            return new SubmitFlinkJobResponse(jobId, "Flink job submitted via local core client.");
        } catch (IOException exception) {
            throw new IllegalStateException("Unable to start local core submission process.", exception);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for local core submission process.", exception);
        }
    }

    private void addCheckpointOption(List<String> command, String option, Object value) {
        if (value != null && (!(value instanceof String string) || !string.isBlank())) {
            command.add(option);
            command.add(String.valueOf(value));
        }
    }

    private String extractJobId(String output) {
        for (String line : output.split("\\R")) {
            if (line.startsWith(JOB_ID_MARKER)) {
                return line.substring(JOB_ID_MARKER.length()).trim();
            }
        }
        return null;
    }

    static String resolveJavaCommand() {
        Path javaHome = Path.of(System.getProperty("java.home"), "bin", isWindows() ? "java.exe" : "java");
        return javaHome.toString();
    }

    private static boolean isWindows() {
        return System.getProperty("os.name", "").toLowerCase().contains("win");
    }

    interface ProcessRunner {
        ProcessExecutionResult execute(List<String> command) throws IOException, InterruptedException;

        default ProcessExecutionResult execute(List<String> command, Map<String, String> headers)
                throws IOException, InterruptedException {
            if (!headers.isEmpty()) throw new IllegalStateException("Process runner cannot pass Flink headers.");
            return execute(command);
        }

        default ProcessExecutionResult execute(List<String> command, Map<String, String> headers, FlinkTls tls)
                throws IOException, InterruptedException {
            if (tls.enabled()) throw new IllegalStateException("Process runner cannot pass Flink TLS settings.");
            return execute(command, headers);
        }

        default ProcessExecutionResult execute(List<String> command, long timeoutSeconds)
                throws IOException, InterruptedException {
            return execute(command);
        }
    }

    record ProcessExecutionResult(int exitCode, String output) {
    }

    static final class DefaultProcessRunner implements ProcessRunner {
        private static final ObjectMapper TLS_MAPPER = new ObjectMapper();

        @Override
        public ProcessExecutionResult execute(List<String> command) throws IOException, InterruptedException {
            return execute(command, PROCESS_TIMEOUT_SECONDS);
        }

        @Override
        public ProcessExecutionResult execute(List<String> command, long timeoutSeconds) throws IOException, InterruptedException {
            return execute(command, timeoutSeconds, Map.of(), FlinkTls.none());
        }

        @Override
        public ProcessExecutionResult execute(List<String> command, Map<String, String> headers)
                throws IOException, InterruptedException {
            return execute(command, headers, FlinkTls.none());
        }

        @Override
        public ProcessExecutionResult execute(List<String> command, Map<String, String> headers, FlinkTls tls)
                throws IOException, InterruptedException {
            return execute(command, PROCESS_TIMEOUT_SECONDS, headers, tls);
        }

        ProcessExecutionResult execute(List<String> command, long timeoutSeconds, Map<String, String> headers, FlinkTls tls)
                throws IOException, InterruptedException {
            ProcessBuilder builder = new ProcessBuilder(command).redirectErrorStream(true);
            Map<String, String> environment = builder.environment();
            environment.remove("STREAMCRAFT_FLINK_CREDENTIAL_KEY");
            environment.remove("FLINK_REST_CLIENT_HEADERS");
            environment.remove("STREAMCRAFT_FLINK_TLS_FILE");
            if (!headers.isEmpty()) environment.put("FLINK_REST_CLIENT_HEADERS", FlinkCredentialStore.encode(headers));
            if (!tls.enabled()) return run(builder, timeoutSeconds);

            Path directory = Files.createTempDirectory("streamcraft-flink-tls-");
            try {
                restrictDirectory(directory);
                Path file = Files.createTempFile(directory, "connection-", ".json");
                try {
                    Files.write(file, TLS_MAPPER.writeValueAsBytes(tls));
                    environment.put("STREAMCRAFT_FLINK_TLS_FILE", file.toAbsolutePath().toString());
                    return run(builder, timeoutSeconds);
                } finally {
                    Files.deleteIfExists(file);
                }
            } finally {
                Files.deleteIfExists(directory);
            }
        }

        private static void restrictDirectory(Path directory) throws IOException {
            if (directory.getFileSystem().supportedFileAttributeViews().contains("posix")) {
                Files.setPosixFilePermissions(directory, PosixFilePermissions.fromString("rwx------"));
                return;
            }
            AclFileAttributeView acl = Files.getFileAttributeView(directory, AclFileAttributeView.class);
            if (acl == null) throw new IOException("Cannot restrict access to the Flink TLS directory.");
            AclEntry owner = AclEntry.newBuilder().setType(AclEntryType.ALLOW)
                    .setPrincipal(acl.getOwner())
                    .setFlags(AclEntryFlag.DIRECTORY_INHERIT, AclEntryFlag.FILE_INHERIT)
                    .setPermissions(EnumSet.allOf(AclEntryPermission.class))
                    .build();
            acl.setAcl(List.of(owner));
        }

        private ProcessExecutionResult run(ProcessBuilder builder, long timeoutSeconds) throws IOException, InterruptedException {
            Process process = builder.start();
            FutureTask<String> output = new FutureTask<>(() -> drainProcessOutput(process.getInputStream()));
            Thread reader = new Thread(output, "streamcraft-core-output-reader");
            reader.setDaemon(true);
            try {
                reader.start();
                if (!process.waitFor(timeoutSeconds, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Timed out waiting for local core process.");
                }
                reader.join(TimeUnit.SECONDS.toMillis(5));
                if (!output.isDone()) {
                    throw new IllegalStateException("Timed out reading local core process output.");
                }
                return new ProcessExecutionResult(process.exitValue(), output.get());
            } catch (ExecutionException exception) {
                throw new IOException("Failed to read local core process output.", exception.getCause());
            } finally {
                if (process.isAlive()) {
                    process.destroyForcibly().waitFor(5, TimeUnit.SECONDS);
                }
                if (reader.isAlive()) {
                    process.getInputStream().close();
                    reader.join(TimeUnit.SECONDS.toMillis(5));
                }
            }
        }

        private static final int OUTPUT_LIMIT = 64 * 1024;

        private String drainProcessOutput(InputStream stream) throws IOException {
            // Keep the tail bounded even for a single long line. The JobID may precede shutdown logs.
            byte[] tail = new byte[OUTPUT_LIMIT];
            int offset = 0;
            boolean wrapped = false;
            String marker = null;
            StringBuilder line = new StringBuilder();
            try (stream) {
                int count;
                while ((count = stream.read(tail, offset, tail.length - offset)) != -1) {
                    for (int i = offset; marker == null && i < offset + count; i++) {
                        if (tail[i] == '\n' || tail[i] == '\r') {
                            if (line.indexOf(JOB_ID_MARKER) == 0 && line.length() < 128) {
                                marker = line + "\n";
                            }
                            line.setLength(0);
                        } else if (line.length() < 128) {
                            line.append((char) tail[i]);
                        }
                    }
                    offset += count;
                    if (offset == tail.length) {
                        offset = 0;
                        wrapped = true;
                    }
                }
            }
            if (!wrapped) {
                return new String(tail, 0, offset, StandardCharsets.UTF_8);
            }
            String prefix = marker == null ? "" : marker;
            byte[] ordered = new byte[tail.length];
            System.arraycopy(tail, offset, ordered, 0, tail.length - offset);
            System.arraycopy(tail, 0, ordered, tail.length - offset, offset);
            return prefix + new String(ordered, prefix.length(), ordered.length - prefix.length(), StandardCharsets.UTF_8);
        }
    }
}

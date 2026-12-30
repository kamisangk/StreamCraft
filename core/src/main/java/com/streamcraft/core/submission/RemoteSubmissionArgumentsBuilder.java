package com.streamcraft.core.submission;

import com.streamcraft.core.cli.CoreCommandLineOptions;
import java.util.ArrayList;
import java.util.List;

public class RemoteSubmissionArgumentsBuilder {

    public List<String> build(CoreCommandLineOptions options) {
        if (options == null) {
            throw new IllegalArgumentException("Core command line options are required.");
        }

        List<String> args = new ArrayList<>();
        if (hasText(options.url())) {
            args.add("--url");
            args.add(options.url());
        } else if (hasText(options.file())) {
            args.add("--file");
            args.add(options.file());
        } else {
            throw new IllegalArgumentException("Either --url or --file must be provided for remote submission.");
        }

        args.add("--test-mode");
        args.add(String.valueOf(options.testMode()));

        if (hasText(options.definitionAuthToken())) {
            args.add("--definition-auth-token");
            args.add(options.definitionAuthToken());
        }

        if (options.parallelism() != null) {
            args.add("--parallelism");
            args.add(String.valueOf(options.parallelism()));
        }
        if (hasText(options.deploymentNamespace())) {
            args.add("--deployment-namespace");
            args.add(options.deploymentNamespace());
        }
        if (hasText(options.jobId())) {
            args.add("--job-id");
            args.add(options.jobId());
        }
        // Restore is applied to the outer JobGraph. Only the identity belongs to graph construction.
        if (options.operatorIdentity() != null) {
            args.add("--operator-identity");
            args.add(options.operatorIdentity());
        }
        addCheckpointOptions(args, options);
        return args;
    }

    private void addCheckpointOptions(List<String> args, CoreCommandLineOptions options) {
        if (hasText(options.checkpointOptions().storage())) {
            args.add("--checkpoint-storage");
            args.add(options.checkpointOptions().storage());
        }
        args.add("--checkpoint-interval-ms");
        args.add(String.valueOf(options.checkpointOptions().intervalMs()));
        args.add("--checkpoint-timeout-ms");
        args.add(String.valueOf(options.checkpointOptions().timeoutMs()));
        args.add("--restart-attempts");
        args.add(String.valueOf(options.checkpointOptions().restartAttempts()));
        args.add("--restart-delay-ms");
        args.add(String.valueOf(options.checkpointOptions().restartDelayMs()));
    }

    private boolean hasText(String value) {
        return value != null && !value.isBlank();
    }
}

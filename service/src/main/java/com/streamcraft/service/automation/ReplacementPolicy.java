package com.streamcraft.service.automation;

import com.fasterxml.jackson.databind.JsonNode;
import com.streamcraft.service.automation.DeploymentLedger.Attempt;
import com.streamcraft.service.automation.DeploymentLedger.Phase;
import com.streamcraft.service.automation.ReleasePlan.Mode;
import com.streamcraft.service.automation.ReleasePlan.Transition;
import com.streamcraft.service.pipeline.client.FlinkJobGateway;
import com.streamcraft.service.pipeline.service.PipelineDefinitionNormalizer;
import com.streamcraft.service.pipeline.service.PipelineRevisionService;
import com.streamcraft.shared.UpgradeCompatibility;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
class ReplacementPolicy {
    private final DeploymentLedger ledger;
    private final PipelineRevisionService revisions;
    private final PipelineDefinitionNormalizer normalizer;
    private final FlinkJobGateway gateway;
    private final boolean enabled;
    private final String directory;

    ReplacementPolicy(DeploymentLedger ledger, PipelineRevisionService revisions, PipelineDefinitionNormalizer normalizer,
                      FlinkJobGateway gateway, @Value("${streamcraft.replacement.enabled:false}") boolean enabled,
                      @Value("${streamcraft.replacement.directory:}") String directory) {
        this.ledger = ledger;
        this.revisions = revisions;
        this.normalizer = normalizer;
        this.gateway = gateway;
        this.enabled = enabled;
        this.directory = directory;
    }

    Transition start(JsonNode graph) {
        String threshold = UpgradeCompatibility.threshold(graph);
        if (!enabled || threshold == null || !gateway.supportsRestore()) return null;
        return new Transition(Mode.START, UpgradeCompatibility.IDENTITY, null, null, null, null, threshold, null);
    }

    Attempt recovery(String owner, String last) {
        return last == null ? null : ledger.find(owner, last).filter(row -> row.phase() == Phase.RECOVERY_REQUIRED)
                .orElse(null);
    }

    Transition select(String owner, Long id, String job, String fingerprint, int parallelism, Long previous,
                      JsonNode current, boolean rollback, Attempt failed) {
        Attempt prior = failed == null ? ledger.verified(owner, id, job).orElseThrow(this::incompatible) : failed;
        ReleasePlan plan = prior.plan();
        if (previous == null || !UpgradeCompatibility.IDENTITY.equals(plan.transition().identity())
                || !fingerprint.equals(plan.targetFingerprint()) || parallelism != plan.parallelism()
                || !id.equals(plan.pipelineId()) || plan.namespace() != null) throw incompatible();
        Mode mode = failed != null ? Mode.RECOVER : rollback ? Mode.ROLLBACK : Mode.REPLACE;
        Long recover = rollback ? plan.transition().previousRevision() : previous;
        if (recover == null || (failed == null && previous != plan.revision())) throw incompatible();
        JsonNode before = graph(id, plan.revision());
        JsonNode after = rollback ? graph(id, recover) : current;
        if (!UpgradeCompatibility.compatible(before, after) && !(failed != null && before.equals(after))) throw incompatible();
        // A rollback must not silently replace unrelated draft edits.
        if (rollback && !before.equals(current)) throw incompatible();
        Transition transition = new Transition(mode, UpgradeCompatibility.IDENTITY, directory,
                failed == null ? previous : recover, recover, UpgradeCompatibility.threshold(before),
                UpgradeCompatibility.threshold(after), failed == null ? null : failed.savepoint());
        requireAvailable(transition);
        if (failed != null) requireReadable(transition, transition.position());
        return transition;
    }

    private JsonNode graph(Long id, long revision) {
        return normalizer.normalizeTree(revisions.read(id, revision));
    }

    void requireAvailable(Transition transition) {
        if (transition.identity() == null) return;
        if (!enabled || !UpgradeCompatibility.IDENTITY.equals(transition.identity()) || !gateway.supportsRestore()) {
            throw incompatible();
        }
        if (transition.mode() != Mode.START) {
            Path root = root(transition);
            if (!Files.isDirectory(root) || !Files.isWritable(root) || !Files.isReadable(root)
                    || !Files.isExecutable(root)) throw incompatible();
        }
    }

    private Path root(Transition transition) {
        if (!directory.equals(transition.directory()) || !directory.startsWith("file:/")) throw incompatible();
        try {
            Path root = Path.of(URI.create(directory));
            if (root.getParent() == null || !root.equals(root.normalize())) throw incompatible();
            return root;
        } catch (IllegalArgumentException invalid) {
            throw incompatible();
        }
    }

    boolean validLocation(Transition transition, String location) {
        if (location == null || !location.startsWith("file:/") || location.length() > 4096) return false;
        try {
            Path root = Path.of(URI.create(transition.directory()));
            Path candidate = Path.of(URI.create(location));
            return candidate.equals(candidate.normalize()) && !candidate.equals(root) && candidate.startsWith(root);
        } catch (IllegalArgumentException invalid) {
            return false;
        }
    }

    void requireReadable(Transition transition, String location) {
        if (!validLocation(transition, location)) throw incompatible();
        try {
            Path root = root(transition).toRealPath();
            Path path = Path.of(URI.create(location)).toRealPath();
            Path metadata = path.resolve("_metadata");
            if (path.equals(root) || !path.startsWith(root) || Files.isSymbolicLink(metadata)
                    || !Files.isRegularFile(metadata) || !Files.isReadable(metadata) || Files.size(metadata) == 0) {
                throw incompatible();
            }
        } catch (IOException | IllegalArgumentException invalid) {
            throw incompatible();
        }
    }

    private ReleasePlans.Rejected incompatible() {
        return new ReleasePlans.Rejected(409, "INCOMPATIBLE");
    }
}

package com.streamcraft.service.pipeline.service;

import com.streamcraft.service.config.UiMessageService;
import com.streamcraft.service.pipeline.client.FlinkMetricsClient;
import com.streamcraft.service.pipeline.client.FlinkMetricsClient.JobDetails;
import com.streamcraft.service.pipeline.model.Pipeline;
import com.streamcraft.service.pipeline.model.PipelineMetrics;
import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import com.streamcraft.service.pipeline.model.RuntimeDataAvailability;
import com.streamcraft.service.pipeline.web.PipelineMonitorGraphResponse;
import com.streamcraft.service.pipeline.web.PipelineVersionsResponse;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import com.streamcraft.service.runtime.service.FlinkRuntimeTargetService;
import com.streamcraft.service.pipeline.web.PipelineRuntimeEvidence;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.client.HttpClientErrorException;

@Service
public class PipelineRuntimeStateSupport {

    private final PipelineDefinitionService definitionService;
    private final FlinkRuntimeTargetService runtimeTargetService;
    private final FlinkMetricsClient flinkMetricsClient;
    private final UiMessageService messages;
    private final PipelineExecutionSnapshots snapshots;

    public PipelineRuntimeStateSupport(
            PipelineDefinitionService definitionService,
            FlinkRuntimeTargetService runtimeTargetService,
            FlinkMetricsClient flinkMetricsClient,
            UiMessageService messages,
            PipelineExecutionSnapshots snapshots) {
        this.snapshots = Objects.requireNonNull(snapshots);
        this.definitionService = definitionService;
        this.runtimeTargetService = runtimeTargetService;
        this.flinkMetricsClient = flinkMetricsClient;
        this.messages = messages == null ? UiMessageService.englishFallback() : messages;
    }

    FlinkRuntimeTarget findRuntimeTarget() {
        return runtimeTargetService.findTarget().orElse(null);
    }

    FlinkMetricsClient.JobObservation observeStoredJob(Long pipelineId, String jobId) {
        FlinkRuntimeTarget target = findRuntimeTarget();
        if (hasText(jobId) && target != null && !snapshots.targetMatches(pipelineId, jobId, target)) {
            return new FlinkMetricsClient.JobObservation("TARGET_CHANGED", "UNKNOWN", null, null, null, null);
        }
        return observeJob(target, jobId);
    }

    FlinkMetricsClient.JobObservation observeJob(FlinkRuntimeTarget target, String jobId) {
        return flinkMetricsClient.observeJob(target, jobId);
    }

    PipelineVersionsResponse versions(Pipeline pipeline) {
        Long accepted = snapshots.acceptedRevisionFor(pipeline);
        FlinkRuntimeTarget target = findRuntimeTarget();
        PipelineRuntimeStatusResolution result = localState(pipeline, target);
        if (result == null) {
            var observation = observeJob(target, pipeline.getLastJobId());
            var stored = pipeline.getLastRunStatus();
            if (observation != null && "OK".equals(observation.reason())) {
                result = PipelineRuntimeStatusResolution.live(stored, observation.status(), observation.rawState(), Instant.now());
            } else if (observation != null && "JOB_NOT_FOUND".equals(observation.reason())) {
                result = PipelineRuntimeStatusResolution.missingJob(stored);
            } else {
                result = PipelineRuntimeStatusResolution.storedFallback(stored,
                        observation == null ? "JOB_STATUS_QUERY_FAILED" : observation.reason());
            }
        }
        Long running = "RUNNING".equals(result.runtimeState()) && accepted != null
                && accepted.equals(snapshots.revisionFor(pipeline, target)) ? accepted : null;
        return new PipelineVersionsResponse(pipeline.getEditRevision(), accepted, running,
                pipeline.getLastJobId(), PipelineRuntimeEvidence.of(result));
    }

    PipelineMonitorGraphResponse acceptedGraph(Pipeline pipeline) {
        Long revision = snapshots.acceptedRevisionFor(pipeline);
        if (revision == null) return PipelineMonitorGraphResponse.unavailable(pipeline.getLastJobId());
        try {
            String definition = snapshots.acceptedDefinition(pipeline);
            if (definition != null) return definitionService.monitorGraph(pipeline.getLastJobId(), revision, definition);
        } catch (IllegalStateException unavailable) {
            // No fallback to the editable document or the Core reader.
        }
        return PipelineMonitorGraphResponse.unavailable(pipeline.getLastJobId(), "SNAPSHOT_UNREADABLE");
    }

    PipelineMonitorGraphResponse monitorGraph(Pipeline pipeline) {
        FlinkRuntimeTarget target = findRuntimeTarget();
        Long revision = target == null ? null : snapshots.revisionFor(pipeline, target);
        if (revision != null) {
            String definition = runtimeDefinition(pipeline, target);
            if (definition != null) {
                return definitionService.monitorGraph(pipeline.getLastJobId(), revision, definition);
            }
        }
        return PipelineMonitorGraphResponse.unavailable(pipeline.getLastJobId());
    }

    FlinkRuntimeTarget requireRuntimeTarget() {
        return runtimeTargetService.requireTarget();
    }

    List<Pipeline> resolveRuntimeStatuses(
            List<Pipeline> storedPipelines,
            FlinkRuntimeTarget runtimeTarget) {
        List<Pipeline> resolvedPipelines = new ArrayList<>();
        for (Pipeline pipeline : storedPipelines) {
            resolvedPipelines.add(withResolvedRuntimeStatus(pipeline, runtimeTarget));
        }
        return resolvedPipelines;
    }

    Pipeline withResolvedRuntimeStatus(Pipeline pipeline) {
        return withResolvedRuntimeStatus(pipeline, findRuntimeTarget());
    }

    Pipeline withResolvedRuntimeStatus(Pipeline pipeline, FlinkRuntimeTarget runtimeTarget) {
        return buildRuntimeStatusSnapshot(pipeline, runtimeTarget).pipeline();
    }

    PipelineRuntimeSnapshot buildRuntimeSnapshot(Pipeline pipeline, FlinkRuntimeTarget runtimeTarget) {
        Pipeline snapshot = copyPipeline(pipeline);
        JobLookup lookup = lookupJob(pipeline, runtimeTarget);
        snapshot.setLastRunStatus(lookup.resolution().status());
        PipelineMetrics metrics = null;
        // Never let a later edit change the labels or node count of a past execution.
        snapshot.setDefinitionJson(runtimeDefinition(pipeline, runtimeTarget));
        if ("RUNNING".equals(lookup.resolution().runtimeState())) {
            metrics = snapshotMetrics(snapshot, lookup.job());
        } else if (isRunning(snapshot) && lookup.resolution().availability() == RuntimeDataAvailability.UNAVAILABLE) {
            metrics = PipelineMetrics.unavailable(pipeline.getLastJobId(), lookup.resolution().unavailableReason());
        }
        Long duration = metrics == null ? null : metrics.getDuration();
        if (duration == null && lookup.job() != null) duration = lookup.job().durationMs();
        if (lookup.job() == null && snapshot.getDefinitionJson() != null
                && (snapshot.getLastRunStatus() == PipelineRunStatus.STOPPED
                    || snapshot.getLastRunStatus() == PipelineRunStatus.FAILED)
                && lookup.resolution().availability() == RuntimeDataAvailability.NOT_REQUESTED) {
            // Terminal counters need no live poll. Only use a matching, retained Flink job's final duration.
            var observation = observeJob(runtimeTarget, pipeline.getLastJobId());
            if (PipelineExecutionSnapshots.terminal(observation) && observation.status() == snapshot.getLastRunStatus()) {
                duration = observation.durationMs();
            }
        }
        return new PipelineRuntimeSnapshot(snapshot, metrics, lookup.resolution(), duration);
    }

    PipelineRuntimeStatusSnapshot buildRuntimeStatusSnapshot(
            Pipeline pipeline,
            FlinkRuntimeTarget runtimeTarget) {
        Pipeline pipelineSnapshot = copyPipeline(pipeline);
        PipelineRuntimeStatusResolution statusResolution = resolveRuntimeStatusResolution(pipeline, runtimeTarget);
        pipelineSnapshot.setLastRunStatus(statusResolution.status());
        return new PipelineRuntimeStatusSnapshot(pipelineSnapshot, statusResolution);
    }

    PipelineRunStatus resolveRuntimeStatus(Pipeline pipeline) {
        return resolveRuntimeStatus(pipeline, findRuntimeTarget());
    }

    PipelineRunStatus resolveRuntimeStatus(
            Pipeline pipeline,
            FlinkRuntimeTarget runtimeTarget) {
        return resolveRuntimeStatusResolution(pipeline, runtimeTarget).status();
    }

    PipelineRuntimeStatusResolution resolveRuntimeStatusResolution(
            Pipeline pipeline,
            FlinkRuntimeTarget runtimeTarget) {
        return lookupJob(pipeline, runtimeTarget).resolution();
    }

    private record JobLookup(PipelineRuntimeStatusResolution resolution, JobDetails job) {
    }

    private PipelineRuntimeStatusResolution localState(Pipeline pipeline, FlinkRuntimeTarget target) {
        var stored = pipeline.getLastRunStatus();
        String job = pipeline.getLastJobId();
        if (snapshots.pending(pipeline.getId())) {
            return PipelineRuntimeStatusResolution.stored(stored, "VERIFYING", null);
        }
        if (!hasText(job)) {
            if (stored == null && pipeline.getLastSubmittedAt() == null) {
                return PipelineRuntimeStatusResolution.stored(null, "NOT_RUN", null);
            }
            return PipelineRuntimeStatusResolution.stored(stored, "UNKNOWN", "MISSING_JOB_ID");
        }
        if (stored == PipelineRunStatus.STOPPED || stored == PipelineRunStatus.FAILED) {
            return PipelineRuntimeStatusResolution.stored(stored, stored.name(), null);
        }
        if (target == null || !hasText(target.getJobManagerUrl())) {
            return PipelineRuntimeStatusResolution.stored(stored, "UNKNOWN", "NO_TARGET");
        }
        if (!snapshots.targetMatches(pipeline, target)) {
            return PipelineRuntimeStatusResolution.storedFallback(stored, "TARGET_CHANGED");
        }
        if (stored == null) return PipelineRuntimeStatusResolution.stored(null, "VERIFYING", null);
        return null;
    }

    private JobLookup lookupJob(Pipeline pipeline, FlinkRuntimeTarget runtimeTarget) {
        PipelineRunStatus stored = pipeline.getLastRunStatus();
        var local = localState(pipeline, runtimeTarget);
        if (local != null) return new JobLookup(local, null);
        try {
            JobDetails job = flinkMetricsClient.getJobDetails(runtimeTarget, pipeline.getLastJobId());
            if (job == null || job.status() == null) {
                return new JobLookup(PipelineRuntimeStatusResolution.storedFallback(
                        stored, RuntimeDataAvailability.NO_DATA, "JOB_STATUS_EMPTY"), null);
            }
            return new JobLookup(PipelineRuntimeStatusResolution.live(stored, job.status(), job.rawState(), job.sampledAt()), job);
        } catch (FlinkMetricsClient.InvalidJobResponseException invalid) {
            return new JobLookup(PipelineRuntimeStatusResolution.storedFallback(stored, "INVALID_RESPONSE"), null);
        } catch (RuntimeException exception) {
            if (exception instanceof HttpClientErrorException http && http.getStatusCode() == HttpStatus.NOT_FOUND) {
                return new JobLookup(PipelineRuntimeStatusResolution.missingJob(stored), null);
            }
            return new JobLookup(PipelineRuntimeStatusResolution.storedFallback(stored, "JOB_STATUS_QUERY_FAILED"), null);
        }
    }

    private PipelineMetrics snapshotMetrics(Pipeline pipeline, JobDetails job) {
        if (job != null) {
            try {
                return resolveMetrics(pipeline.getLastJobId(), pipeline.getDefinitionJson(), job);
            } catch (RuntimeException exception) {
                // A metrics failure must not discard the live job status.
            }
        }
        return PipelineMetrics.unavailable(pipeline.getLastJobId(), "JOB_METRICS_QUERY_FAILED");
    }

    private String runtimeDefinition(Pipeline pipeline, FlinkRuntimeTarget target) {
        if (target == null || !hasText(pipeline.getLastJobId())) {
            return null;
        }
        try {
            return snapshots.definitionFor(pipeline, target);
        } catch (IllegalStateException unavailable) {
            return null;
        }
    }

    PipelineMetrics resolveMetrics(Pipeline pipeline, FlinkRuntimeTarget runtimeTarget) {
        String definition = runtimeDefinition(pipeline, runtimeTarget);
        if (definition == null) {
            return PipelineMetrics.unavailable(pipeline.getLastJobId(), "UNVERIFIED_REVISION");
        }
        try {
            var metrics = resolveMetrics(pipeline.getLastJobId(), definition,
                    flinkMetricsClient.getJobDetails(runtimeTarget, pipeline.getLastJobId()));
            metrics.setRevision(snapshots.revisionFor(pipeline, runtimeTarget));
            return metrics;
        } catch (RuntimeException unavailable) {
            return PipelineMetrics.unavailable(pipeline.getLastJobId(), "JOB_METRICS_QUERY_FAILED");
        }
    }

    private PipelineMetrics resolveMetrics(String jobId, String definition, JobDetails job) {
        if (definition == null || job == null || !jobId.equals(job.jobId())) {
            return PipelineMetrics.unavailable(jobId, "UNVERIFIED_REVISION");
        }
        try {
            var nodes = definitionService.parseDefinitionNodes(definition);
            return flinkMetricsClient.getJobMetrics(job, nodes.nodeIds(), nodes.nodeNames());
        } catch (IOException ex) {
            throw new IllegalStateException(messages.get("pipeline.error.parseDefinitionFailed"), ex);
        }
    }

    boolean hasResolvableRunningJob(Pipeline pipeline) {
        return pipeline.getLastRunStatus() == PipelineRunStatus.RUNNING
                && hasText(pipeline.getLastJobId());
    }

    boolean isRunning(Pipeline pipeline) {
        return pipeline.getLastRunStatus() == PipelineRunStatus.RUNNING;
    }

    Pipeline copyPipeline(Pipeline source) {
        Pipeline copy = new Pipeline();
        copy.setId(source.getId());
        copy.setEditRevision(source.getEditRevision());
        copy.setName(source.getName());
        copy.setDescription(source.getDescription());
        copy.setDefinitionJson(source.getDefinitionJson());
        copy.setLastJobId(source.getLastJobId());
        copy.setLastRunStatus(source.getLastRunStatus());
        copy.setLastRunMessage(source.getLastRunMessage());
        copy.setLastSubmittedAt(source.getLastSubmittedAt());
        copy.setCreatedAt(source.getCreatedAt());
        copy.setUpdatedAt(source.getUpdatedAt());
        return copy;
    }

    Pipeline copyWithRunStatus(
            Pipeline source,
            PipelineRunStatus runStatus,
            String runMessage) {
        Pipeline copy = copyPipeline(source);
        copy.setLastRunStatus(runStatus);
        copy.setLastRunMessage(runMessage);
        return copy;
    }

    private boolean hasText(String value) {
        return value != null && !value.isBlank();
    }
}

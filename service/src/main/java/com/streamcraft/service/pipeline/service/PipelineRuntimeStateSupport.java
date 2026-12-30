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
import java.io.IOException;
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
        Long running = null;
        if (accepted != null && hasResolvableRunningJob(pipeline)) {
            FlinkRuntimeTarget target = findRuntimeTarget();
            if (target != null && accepted.equals(snapshots.revisionFor(pipeline, target))) {
                var observation = observeJob(target, pipeline.getLastJobId());
                // observeJob validates Flink's jid. Mapped RUNNING also covers states such as RESTARTING.
                if (observation != null && "OK".equals(observation.reason()) && "RUNNING".equals(observation.rawState())) {
                    running = accepted;
                }
            }
        }
        return new PipelineVersionsResponse(pipeline.getEditRevision(), accepted, running);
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
        if (isRunning(snapshot)) {
            // Overview labels and node counters must refer to the same immutable graph.
            snapshot.setDefinitionJson(runtimeDefinition(pipeline, runtimeTarget));
            if (lookup.resolution().availability() != RuntimeDataAvailability.NOT_REQUESTED) {
                metrics = snapshotMetrics(snapshot, lookup.job());
            }
        }
        return new PipelineRuntimeSnapshot(snapshot, metrics, lookup.resolution());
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

    private JobLookup lookupJob(Pipeline pipeline, FlinkRuntimeTarget runtimeTarget) {
        PipelineRunStatus stored = pipeline.getLastRunStatus();
        if (!hasResolvableRunningJob(pipeline) || runtimeTarget == null || !hasText(runtimeTarget.getJobManagerUrl())) {
            return new JobLookup(PipelineRuntimeStatusResolution.notRequested(stored), null);
        }
        if (!snapshots.targetMatches(pipeline, runtimeTarget)) {
            return new JobLookup(PipelineRuntimeStatusResolution.storedFallback(stored, "TARGET_CHANGED"), null);
        }
        try {
            JobDetails job = flinkMetricsClient.getJobDetails(runtimeTarget, pipeline.getLastJobId());
            if (job == null || job.status() == null) {
                return new JobLookup(PipelineRuntimeStatusResolution.storedFallback(
                        stored, RuntimeDataAvailability.NO_DATA, "JOB_STATUS_EMPTY"), null);
            }
            return new JobLookup(PipelineRuntimeStatusResolution.fromFlink(job.status()), job);
        } catch (RuntimeException exception) {
            if (exception instanceof HttpClientErrorException http && http.getStatusCode() == HttpStatus.NOT_FOUND) {
                return new JobLookup(PipelineRuntimeStatusResolution.missingJob(), null);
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
        return resolveMetrics(pipeline.getLastJobId(), definition,
                flinkMetricsClient.getJobDetails(runtimeTarget, pipeline.getLastJobId()));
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

package com.streamcraft.service.pipeline.service;

import com.streamcraft.service.config.UiMessageService;
import com.streamcraft.service.pipeline.client.RuntimeBatch;
import com.streamcraft.service.pipeline.client.FlinkMetricsClient.JobObservation;
import com.streamcraft.service.pipeline.model.Pipeline;
import com.streamcraft.service.pipeline.model.PipelineMetrics;
import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import com.streamcraft.service.pipeline.persistence.PipelineRepository;
import com.streamcraft.service.pipeline.web.PipelineMonitorGraphResponse;
import com.streamcraft.service.pipeline.web.PipelineVersionsResponse;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import java.util.List;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

@Service
public class PipelineRuntimeQueryService {

    private final PipelineRepository repository;
    private final PipelineRuntimeStateSupport runtimeStateSupport;
    private final UiMessageService messages;

    @Autowired
    public PipelineRuntimeQueryService(
            PipelineRepository repository,
            PipelineRuntimeStateSupport runtimeStateSupport,
            UiMessageService messages) {
        this.repository = repository;
        this.runtimeStateSupport = runtimeStateSupport;
        this.messages = messages == null ? UiMessageService.englishFallback() : messages;
    }

    public PipelineRuntimeQueryService(
            PipelineRepository repository,
            PipelineRuntimeStateSupport runtimeStateSupport) {
        this(repository, runtimeStateSupport, UiMessageService.englishFallback());
    }

    public List<PipelineRepository.StoredCount> countStoredStatuses() {
        return repository.countStoredStatuses();
    }

    public List<PipelineRepository.StoredJob> findStoredJobs(Long id, String name) {
        return id != null ? repository.findStoredJobById(id).stream().toList()
                : repository.findTop2ByNameIgnoreCase(name);
    }

    public JobObservation observeJob(PipelineRepository.StoredJob job) {
        return runtimeStateSupport.observeStoredJob(job.getId(), job.getLastJobId());
    }

    public PipelineVersionsResponse getVersions(Long id) {
        return runtimeStateSupport.versions(getStored(id));
    }

    public PipelineMonitorGraphResponse getAcceptedGraph(Long id) {
        return runtimeStateSupport.acceptedGraph(getStored(id));
    }

    public PipelineMonitorGraphResponse getMonitorGraph(Long id) {
        return runtimeStateSupport.monitorGraph(getStored(id));
    }

    public List<Pipeline> list() {
        FlinkRuntimeTarget runtimeTarget = runtimeStateSupport.findRuntimeTarget();
        return runtimeStateSupport.resolveRuntimeStatuses(
                repository.findAllByOrderByUpdatedAtDesc(), runtimeTarget);
    }

    public List<Pipeline> listRunningPipelines() {
        FlinkRuntimeTarget runtimeTarget = runtimeStateSupport.findRuntimeTarget();
        return repository.findByLastRunStatus(PipelineRunStatus.RUNNING).stream()
                .map(pipeline -> runtimeStateSupport.buildRuntimeStatusSnapshot(pipeline, runtimeTarget))
                .filter(snapshot -> "RUNNING".equals(snapshot.statusResolution().runtimeState()))
                .map(PipelineRuntimeStatusSnapshot::pipeline)
                .toList();
    }

    private static final RuntimeBatch JOBS = new RuntimeBatch("monitor-job", 12, 6, 3500);
    private static final RuntimeBatch STATUSES = new RuntimeBatch("monitor-status", 8, 4, 3200);

    public List<PipelineRuntimeSnapshot> listRuntimeSnapshots(FlinkRuntimeTarget runtimeTarget) {
        return JOBS.collect(repository.findAllByOrderByUpdatedAtDesc(),
                pipeline -> runtimeStateSupport.buildRuntimeSnapshot(pipeline, runtimeTarget),
                pipeline -> new PipelineRuntimeSnapshot(withoutDefinition(pipeline), null, timeout(pipeline)));
    }

    public List<PipelineRuntimeStatusSnapshot> listRuntimeStatusSnapshots() {
        FlinkRuntimeTarget runtimeTarget = runtimeStateSupport.findRuntimeTarget();
        return STATUSES.collect(repository.findAllByOrderByUpdatedAtDesc(),
                pipeline -> runtimeStateSupport.buildRuntimeStatusSnapshot(pipeline, runtimeTarget),
                pipeline -> new PipelineRuntimeStatusSnapshot(pipeline, timeout(pipeline)));
    }

    private Pipeline withoutDefinition(Pipeline pipeline) {
        Pipeline copy = runtimeStateSupport.copyPipeline(pipeline);
        copy.setDefinitionJson(null);
        return copy;
    }

    private PipelineRuntimeStatusResolution timeout(Pipeline pipeline) {
        return PipelineRuntimeStatusResolution.storedFallback(pipeline.getLastRunStatus(), "TIMEOUT");
    }

    public Pipeline get(Long id) {
        return runtimeStateSupport.withResolvedRuntimeStatus(getStored(id));
    }

    public PipelineRuntimeStatusSnapshot getRuntimeStatusSnapshot(Long id) {
        Pipeline pipeline = getStored(id);
        return runtimeStateSupport.buildRuntimeStatusSnapshot(
                pipeline,
                runtimeStateSupport.findRuntimeTarget());
    }

    public PipelineMetrics getMetrics(Long id) {
        Pipeline pipeline = getStored(id);
        if (!hasText(pipeline.getLastJobId())) {
            throw new IllegalArgumentException(messages.get("pipeline.error.runningJobMissing"));
        }
        return runtimeStateSupport.resolveMetrics(pipeline, runtimeStateSupport.requireRuntimeTarget());
    }

    private Pipeline getStored(Long id) {
        return repository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException(messages.get("pipeline.error.notFound")));
    }

    private boolean hasText(String value) {
        return value != null && !value.isBlank();
    }
}

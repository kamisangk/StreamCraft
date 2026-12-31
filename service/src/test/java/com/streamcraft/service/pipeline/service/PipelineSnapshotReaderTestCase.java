package com.streamcraft.service.pipeline.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.user;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.service.ai.service.StatusEvidenceService;
import com.streamcraft.service.auth.service.AdminAccountBootstrapRunner;
import com.streamcraft.service.overview.service.OverviewService;
import com.streamcraft.service.pipeline.client.FlinkMetricsClient;
import com.streamcraft.service.pipeline.model.NodeMetrics;
import com.streamcraft.service.pipeline.model.Pipeline;
import com.streamcraft.service.pipeline.model.PipelineMetrics;
import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import com.streamcraft.service.pipeline.monitor.service.GlobalTaskMonitorService;
import com.streamcraft.service.pipeline.persistence.PipelineRepository;
import com.streamcraft.service.pipeline.web.SavePipelineRequest;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import com.streamcraft.service.runtime.model.RuntimeTargetStatus;
import com.streamcraft.service.runtime.service.FlinkRuntimeTargetService;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;

@SpringBootTest(properties = {
        "streamcraft.auth.remember-me-key=test-remember-me-key", "streamcraft.internal.token=test-core",
        "spring.datasource.url=jdbc:h2:mem:readers-${random.uuid};DB_CLOSE_DELAY=-1;MODE=PostgreSQL",
        "spring.datasource.driver-class-name=org.h2.Driver", "spring.datasource.username=sa", "spring.datasource.password=",
        "spring.jpa.database-platform=org.hibernate.dialect.H2Dialect", "spring.datasource.hikari.maximum-pool-size=2"
})
@AutoConfigureMockMvc
class PipelineSnapshotReaderTestCase {
    private static final String TOKEN = "X-StreamCraft-Internal-Token";
    private static final String GRAPH = """
            {"nodes":[{"id":"v3","type":"SOURCE","operator":"HTTP_SOURCE","name":"Orders",
              "ui":{"x":40,"y":50,"hidden":"private"},"config":{"password":"private"}}],"edges":[]}
            """;
    @MockBean AdminAccountBootstrapRunner bootstrap;
    @MockBean FlinkRuntimeTargetService targets;
    @MockBean FlinkMetricsClient flink;
    @Autowired MockMvc mvc;
    @Autowired ObjectMapper json;
    @Autowired PipelineCrudService crud;
    @Autowired PipelineRepository repository;
    @Autowired PipelineExecutionSnapshots snapshots;
    @Autowired PipelineRuntimeQueryService runtime;
    @Autowired GlobalTaskMonitorService monitor;
    @Autowired OverviewService overview;
    @Autowired StatusEvidenceService evidence;
    @Autowired JdbcTemplate jdbc;

    private final FlinkRuntimeTarget target = new FlinkRuntimeTarget();
    private final String jobId = UUID.randomUUID().toString().replace("-", "");
    private Pipeline pipeline;
    private String path;

    @DynamicPropertySource
    static void credentialKey(DynamicPropertyRegistry properties) {
        String key = Base64.getEncoder().encodeToString(new SecureRandom().generateSeed(32));
        properties.add("STREAMCRAFT_FLINK_CREDENTIAL_KEY", () -> key);
    }

    @BeforeEach
    void saveThreeRevisions() {
        target.setJobManagerUrl("http://flink");
        target.setStatus(RuntimeTargetStatus.CONNECTED);
        when(targets.findTarget()).thenReturn(Optional.of(target));
        when(targets.requireTarget()).thenReturn(target);
        String name = "orders-" + jobId;
        var first = crud.save(new SavePipelineRequest(null, name, null, GRAPH.replace("v3", "v1")));
        crud.save(new SavePipelineRequest(first.getId(), name, null, GRAPH.replace("v3", "v2"), 1L));
        pipeline = crud.save(new SavePipelineRequest(first.getId(), name, null, GRAPH, 2L));
        path = "/api/pipelines/" + pipeline.getId();
    }

    @Test
    void managedCoreReadsRequireOneAuthorizedActiveReferenceAndNeverReturnEditedHead() throws Exception {
        String url = path + "/definition";
        mvc.perform(get(url).header(TOKEN, "test-core")).andExpect(status().isOk());
        String ref = snapshots.prepare(pipeline, jobId, target);
        var edit = new SavePipelineRequest(pipeline.getId(), pipeline.getName(), null, GRAPH.replace("v3", "v4"), 3L);
        mvc.perform(post("/api/pipelines").with(user("operator")).with(csrf())
                        .contentType(MediaType.APPLICATION_JSON).content(json.writeValueAsBytes(edit)))
                .andExpect(status().isCreated()).andExpect(header().string("X-Pipeline-Revision", "4"))
                .andExpect(jsonPath("$.editRevision").doesNotExist());
        mvc.perform(get(path).with(user("operator"))).andExpect(header().string("X-Pipeline-Revision", "4"))
                .andExpect(jsonPath("$.editRevision").doesNotExist());
        mvc.perform(get(url).with(user("operator"))).andExpect(jsonPath("$.nodes[0].id").value("v4"));
        String deploymentUrl = url + "?deploymentId=" + ref;
        mvc.perform(get(deploymentUrl).header(TOKEN, "test-core")).andExpect(status().isOk())
                .andExpect(jsonPath("$.nodes[0].id").value("v3")).andExpect(jsonPath("$.edges").isArray())
                .andExpect(jsonPath("$.definition").doesNotExist());
        mvc.perform(get(deploymentUrl)).andExpect(status().is3xxRedirection());
        mvc.perform(get(deploymentUrl).header(TOKEN, "invalid")).andExpect(status().isUnauthorized());
        mvc.perform(get(url).with(user("operator")).header(TOKEN, "test-core")).andExpect(status().isForbidden());
        mvc.perform(post(path + "/run").with(user("operator")).with(csrf()).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"baseRevision\":3}"))
                .andExpect(status().isConflict());
        mvc.perform(get(deploymentUrl).with(user("admin").roles("ADMIN"))).andExpect(status().isForbidden());
        mvc.perform(get(deploymentUrl).with(user("streamcraft-internal").roles("INTERNAL")))
                .andExpect(status().isForbidden());
        for (String suffix : List.of("", "?deploymentId=", "?deploymentId=invalid", "?other=" + ref,
                "?deploymentId=" + UUID.randomUUID(), "?deploymentId=" + ref + "&deploymentId=" + ref)) {
            mvc.perform(get(url + suffix).header(TOKEN, "test-core")).andExpect(status().isBadRequest());
        }
        var foreign = crud.save(new SavePipelineRequest(null, "other-" + jobId, null, GRAPH));
        mvc.perform(get("/api/pipelines/" + foreign.getId() + "/definition?deploymentId=" + ref).header(TOKEN, "test-core"))
                .andExpect(status().isBadRequest());
        jdbc.update("update pipeline_executions set expires_at_ms = 0 where deployment_id = ?", ref);
        mvc.perform(get(deploymentUrl).header(TOKEN, "test-core")).andExpect(status().isBadRequest());
        mvc.perform(get(url).header(TOKEN, "test-core")).andExpect(status().isBadRequest());
    }

    @Test
    void allMonitorPathsUseSubmittedNodesAfterHeadEditAndCoreReadExpiry() throws Exception {
        var ref = snapshots.prepare(pipeline, jobId, target);
        snapshots.submitted(pipeline, jobId, "submitted");
        crud.save(new SavePipelineRequest(pipeline.getId(), pipeline.getName(), null, GRAPH.replace("v3", "v4"), 3L));
        jdbc.update("update pipeline_executions set expires_at_ms = 0 where deployment_id = ?", ref);
        var job = new FlinkMetricsClient.JobDetails("http://flink/jobs/" + jobId, jobId, PipelineRunStatus.RUNNING, 0, null);
        when(flink.getJobDetails(target, jobId)).thenReturn(job);
        var metrics = new PipelineMetrics();
        metrics.setJobId(jobId);
        metrics.setNodeMetrics(List.of(new NodeMetrics("v3", "Orders", 7L, 6L)));
        when(flink.getJobMetrics(job, List.of("v3"), Map.of("v3", "Orders"))).thenReturn(metrics);
        when(flink.observeJob(target, jobId)).thenReturn(
                new FlinkMetricsClient.JobObservation("OK", "RESTARTING", PipelineRunStatus.RUNNING, null, null, null),
                new FlinkMetricsClient.JobObservation("OK", "RUNNING", PipelineRunStatus.RUNNING, null, null, null));
        assertThat(runtime.getVersions(pipeline.getId()).runningVerified()).isFalse();
        mvc.perform(get(path + "/versions").with(user("operator"))).andExpect(status().isOk())
                .andExpect(jsonPath("$.editableRevision").value(4)).andExpect(jsonPath("$.acceptedRevision").value(3))
                .andExpect(jsonPath("$.runningRevision").value(3)).andExpect(jsonPath("$.runningVerified").value(true))
                .andExpect(jsonPath("$.definitionJson").doesNotExist());
        String graph = mvc.perform(get(path + "/monitor-graph").with(user("operator")))
                .andExpect(jsonPath("$.nodes[0].id").value("v3")).andExpect(jsonPath("$.revision").value(3))
                .andExpect(jsonPath("$.nodes[0].ui.x").value(40)).andReturn().getResponse().getContentAsString();
        assertThat(graph).doesNotContain("private", "config", "v4");
        assertThat(runtime.getMetrics(pipeline.getId())).isSameAs(metrics);
        assertThat(monitor.getMonitor().cards()).filteredOn(card -> jobId.equals(card.jobId())).singleElement()
                .satisfies(card -> assertThat(card.totalInputRecords()).isEqualTo(7L));
        assertThat(overview.getOverview().runtimeSnapshot().totalOutputRecords()).isEqualTo(6L);
    }

    @Test
    void switchedTargetCannotResolveCoreStatusOrMetricsFromAnotherCluster() throws Exception {
        String ref = snapshots.prepare(pipeline, jobId, target);
        snapshots.submitted(pipeline, jobId, "submitted");
        target.setConnectionRevision(UUID.randomUUID().toString());
        mvc.perform(get(path + "/definition?deploymentId=" + ref).header(TOKEN, "test-core"))
                .andExpect(status().isBadRequest());
        Long id = pipeline.getId();
        assertThat(runtime.getVersions(id).acceptedRevision()).isEqualTo(3L);
        mvc.perform(get(path + "/versions").with(user("operator")))
                .andExpect(jsonPath("$.runtimeState").value("UNKNOWN"))
                .andExpect(jsonPath("$.runtimeReason").value("TARGET_CHANGED"))
                .andExpect(jsonPath("$.jobId").value(jobId))
                .andExpect(jsonPath("$.storedStatus").value("RUNNING"))
                .andExpect(jsonPath("$.canStop").value(false)).andExpect(jsonPath("$.canRun").value(false))
                .andExpect(jsonPath("$.canDelete").value(false));
        var archived = mvc.perform(get(path + "/accepted-graph").with(user("operator")))
                .andExpect(jsonPath("$.jobId").value(jobId)).andExpect(jsonPath("$.revision").value(3))
                .andExpect(jsonPath("$.nodes[0].id").value("v3")).andReturn().getResponse().getContentAsString();
        assertThat(archived).doesNotContain("private", "config", "definitionJson");
        assertThat(runtime.getVersions(id).runningVerified()).isFalse();
        assertThat(runtime.getMonitorGraph(id).nodes()).isEmpty();
        assertThat(runtime.getMetrics(id).getUnavailableReason()).isEqualTo("UNVERIFIED_REVISION");
        assertThat(runtime.getRuntimeStatusSnapshot(id).runtimeStatusUnavailableReason()).isEqualTo("TARGET_CHANGED");
        assertThat(evidence.query(id, null).reason()).isEqualTo("TARGET_CHANGED");
        verifyNoInteractions(flink);
    }

    @Test
    void legacyRunningJobDoesNotAcquireEditableRevisionByInference() {
        pipeline.setLastJobId(jobId);
        pipeline.setLastRunStatus(PipelineRunStatus.RUNNING);
        Long id = repository.saveAndFlush(pipeline).getId();
        when(flink.observeJob(target, jobId)).thenReturn(new FlinkMetricsClient.JobObservation(
                "OK", "RUNNING", PipelineRunStatus.RUNNING, null, null, null));
        var versions = runtime.getVersions(id);
        assertThat(versions.evidence().runtimeState()).isEqualTo("RUNNING");
        assertThat(versions.acceptedRevision()).isNull();
        assertThat(runtime.getAcceptedGraph(id).nodes()).isEmpty();
        assertThat(versions.runningVerified()).isFalse();
        assertThat(runtime.getMonitorGraph(id).nodes()).isEmpty();
        assertThat(runtime.getMetrics(id).getUnavailableReason()).isEqualTo("UNVERIFIED_REVISION");
        org.mockito.Mockito.verify(flink).observeJob(target, jobId);
        org.mockito.Mockito.verifyNoMoreInteractions(flink);
    }
}

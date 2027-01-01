package com.streamcraft.service.automation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.user;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.service.ai.service.AssistantAccess;
import com.streamcraft.service.ai.settings.AiSettings;
import com.streamcraft.service.ai.settings.AiSettingsService;
import com.streamcraft.service.config.PipelineDeploymentProperties;
import com.streamcraft.service.config.SecurityConfig;
import com.streamcraft.service.config.StreamCraftAuthProperties;
import com.streamcraft.service.config.UiMessageService;
import com.streamcraft.service.pipeline.client.FlinkMetricsClient;
import com.streamcraft.service.pipeline.model.Pipeline;
import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import com.streamcraft.service.pipeline.persistence.PipelineRepository;
import com.streamcraft.service.pipeline.service.PipelineDefinitionNormalizer;
import com.streamcraft.service.pipeline.service.PipelineDefinitionService;
import com.streamcraft.service.pipeline.service.PipelineDefinitionValidator;
import com.streamcraft.service.pipeline.service.PipelineExecutionSnapshots;
import com.streamcraft.service.pipeline.service.PipelineRevisionService;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import com.streamcraft.service.runtime.service.FlinkRuntimeTargetService;
import com.streamcraft.service.security.InternalAccessProperties;
import com.streamcraft.service.security.InternalTokenFilter;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.mock.web.MockHttpSession;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

@WebMvcTest(value = ReleaseApiController.class, properties = {
        "streamcraft.auth.remember-me-key=test-key", "streamcraft.internal.token=test-internal-token"})
@EnableConfigurationProperties({StreamCraftAuthProperties.class, InternalAccessProperties.class, PipelineDeploymentProperties.class})
@Import({SecurityConfig.class, InternalTokenFilter.class, AssistantAccess.class, ReleaseAccess.class, ReleasePlans.class,
        ReleaseReviews.class, ReleaseSession.class, PipelineDefinitionNormalizer.class, PipelineDefinitionService.class,
        PipelineDefinitionValidator.class, UiMessageService.class})
class ReleaseApiTests {
    @MockBean private AiSettingsService settings;

    @org.junit.jupiter.api.BeforeEach
    void enableAssistant() {
        when(settings.current()).thenReturn(new AiSettings(1, true, true, true, true, false, "", "", "", 3000));
    }

    private static final String URL = "/api/deployment-plans";
    private static final String PREPARE = """
            {"pipelineId":7,"baseRevision":2,"parallelism":1}
            """;
    private static final String JOB = "a".repeat(32);
    private static final String HTTP = """
            {"nodes":[{"id":"a","type":"SOURCE","operator":"HTTP_SOURCE","config":{
            "url":"http://localhost/in?secret=hidden","maxPolls":0,"sampleData":["hidden"]}},
            {"id":"b","type":"SINK","operator":"HTTP_SINK","config":{"url":"http://localhost/out","method":"POST"}}],
            "edges":[{"id":"ab","sourceNodeId":"a","sourcePortId":"records","targetNodeId":"b","targetPortId":"records"}]}
            """;
    static final String KAFKA = """
            {"nodes":[{"id":"s","type":"SOURCE","operator":"KAFKA_SOURCE","config":{"authType":"NONE","bootstrapServers":"hidden",
            "groupId":"hidden","topics":["hidden"],"format":"JSON","consumeMode":"timestamp","startupTimestampMillis":123}},
            {"id":"f","type":"TRANSFORM","operator":"FILTER","config":{"condition":"amount >= 200","onError":"REJECT"}},
            {"id":"m","type":"SINK","operator":"MYSQL_SINK","config":{"url":"jdbc:mysql://localhost/shop",
            "password":"hidden","table":"orders","fields":["id","amount"],"writeMode":"INSERT"}},
            {"id":"k","type":"SINK","operator":"KAFKA_SINK","config":{"authType":"NONE","bootstrapServers":"hidden","topic":"hidden",
            "deliveryGuarantee":"AT_LEAST_ONCE","format":"JSON"}}],"edges":[
            {"id":"1","sourceNodeId":"s","sourcePortId":"records","targetNodeId":"f","targetPortId":"records"},
            {"id":"2","sourceNodeId":"f","sourcePortId":"matched","targetNodeId":"m","targetPortId":"records"},
            {"id":"3","sourceNodeId":"f","sourcePortId":"rejected","targetNodeId":"k","targetPortId":"records"}]}
            """;
    @Autowired MockMvc mvc;
    @Autowired ObjectMapper json;
    @MockBean UserDetailsService users;
    @MockBean PipelineRepository pipelines;
    @MockBean PipelineExecutionSnapshots snapshots;
    @MockBean PipelineRevisionService revisions;
    @MockBean FlinkRuntimeTargetService targets;
    @MockBean FlinkMetricsClient metrics;
    @MockBean DeploymentCoordinator deployments;
@MockBean ReplacementPolicy replacements;
    private final MockHttpSession session = new MockHttpSession();
    private final Pipeline pipeline = new Pipeline();
    private final FlinkRuntimeTarget target = new FlinkRuntimeTarget();

    @BeforeEach
    void before() {
        for (String name : List.of("admin", "other")) {
            when(users.loadUserByUsername(name)).thenReturn(User.withUsername(name).password("x").roles("ADMIN").build());
        }
        target.setJobManagerUrl("http://localhost:8081/hidden");
        pipeline.setId(7L);
        pipeline.setEditRevision(2);
        pipeline.setDefinitionJson(HTTP);
        when(targets.findTarget()).thenReturn(Optional.of(target));
        when(pipelines.findById(7L)).thenReturn(Optional.of(pipeline));
        when(pipelines.findEditRevision(7L)).thenReturn(Optional.of(2L));
    }

    @Test
    void enforcesAuthorizationAndStrictQueries() throws Exception {
        mvc.perform(post(URL).contentType("application/json").content(PREPARE).with(user("admin").roles("ADMIN")))
                .andExpect(status().isForbidden());
        mvc.perform(request(URL, PREPARE).with(user("admin").roles("ADMIN", "INTERNAL"))).andExpect(status().isForbidden());
        for (String invalid : List.of(PREPARE.replace("7,", "7.1,"), PREPARE.replace("7,", "7,\"pipelineId\":7,"),
                PREPARE.replace("1}", "null}"), PREPARE.replace("1}", "1,\"testMode\":true}"), PREPARE + " ".repeat(1024))) {
            mvc.perform(request(URL, invalid)).andExpect(status().isBadRequest()).andExpect(jsonPath("$.traceId").isString());
        }
        when(users.loadUserByUsername("admin")).thenReturn(User.withUsername("admin").password("x").roles("USER").build());
        mvc.perform(request(URL, PREPARE)).andExpect(status().isForbidden());
        mvc.perform(get("/api/deployments?pipelineId=7").with(user("admin").roles("ADMIN"))).andExpect(status().isForbidden());
        verifyNoInteractions(deployments, metrics, pipelines);
    }

    @Test
    void privatePlanRequiresExactRevisionAndReplaySurvivesSessionLoss() throws Exception {
        String response = mvc.perform(request(URL, PREPARE)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
        assertThat(response).contains("HTTP GET", "HTTP POST", "NONE").doesNotContain("hidden", "owner", "namespace", "targetFingerprint");
        var view = json.readTree(response);
        String id = view.path("planId").asText();
        String revision = view.path("planRevision").asText();
        String path = URL + "/" + id + "/confirm";
        String confirmation = json.writeValueAsString(java.util.Map.of("planRevision", revision, "idempotencyKey", id));
        mvc.perform(request(path, confirmation).session(new MockHttpSession())).andExpect(status().isNotFound());
        mvc.perform(request(path, confirmation).with(user("other").roles("ADMIN"))).andExpect(status().isNotFound());
        mvc.perform(request(path, confirmation.replace(revision, UUID.randomUUID().toString()))).andExpect(status().isConflict());
        var result = new Deployment(UUID.randomUUID().toString(), 7L, 2L, JOB, "PREFLIGHT", "PENDING", "UNKNOWN",
                1, null, List.of(), id, 1, "NONE", null, ReleasePlan.Mode.START, null, null, null, null, null, null);
        when(deployments.confirm(any(), anyString())).thenReturn(result);
        mvc.perform(request(path, confirmation)).andExpect(status().isAccepted());
        when(deployments.replay("admin", id, revision, id)).thenReturn(Optional.of(result));
        mvc.perform(request(path, confirmation).session(new MockHttpSession())).andExpect(status().isAccepted())
                .andExpect(jsonPath("$.deploymentId").value(result.deploymentId()));
        verify(deployments).confirm(argThat(p -> p.owner().equals("admin") && p.baseRevision() == 2), eq(id));
        when(deployments.recheck("admin", result.deploymentId())).thenReturn(result);
        mvc.perform(request("/api/deployments/" + result.deploymentId() + "/recheck", "{}")).andExpect(status().isOk());
    }

    @Test
    void requiresBoundTerminalEvidenceAndReportsPolicyChanges() throws Exception {
        pipeline.setDefinitionJson(KAFKA);
        pipeline.setLastRunStatus(PipelineRunStatus.STOPPED);
        pipeline.setLastJobId(JOB);
        mvc.perform(request(URL, PREPARE)).andExpect(status().isConflict());
        when(snapshots.hasJobBinding(pipeline)).thenReturn(true);
        mvc.perform(request(URL, PREPARE)).andExpect(status().isConflict());
        verifyNoInteractions(metrics);
        when(snapshots.targetMatches(pipeline, target)).thenReturn(true);
        when(snapshots.acceptedRevisionFor(pipeline)).thenReturn(1L);
        when(revisions.read(7L, 1)).thenReturn(KAFKA.replace("200", "100").replace("orders", "prior"));
        when(metrics.observeJob(target, JOB)).thenReturn(
                new FlinkMetricsClient.JobObservation("JOB_NOT_FOUND", "UNKNOWN", null, null, null, null),
                new FlinkMetricsClient.JobObservation("OK", "INITIALIZING", PipelineRunStatus.RUNNING, null, null, null),
                new FlinkMetricsClient.JobObservation("OK", "CANCELED", PipelineRunStatus.STOPPED, null, null, null));
        mvc.perform(request(URL, PREPARE)).andExpect(jsonPath("$.code").value("JOB_UNCONFIRMED"));
        mvc.perform(request(URL, PREPARE)).andExpect(jsonPath("$.code").value("JOB_ACTIVE"));
        String result = mvc.perform(request(URL, PREPARE)).andExpect(status().isOk()).andReturn().getResponse()
                .getContentAsString(java.nio.charset.StandardCharsets.UTF_8);
        assertThat(result).contains("timestamp 123", "100 → 200", "INSERT", "AT_LEAST_ONCE", "CANCELED").containsPattern("settings changed|配置已变更")
                .doesNotContain("hidden", "password", "orders");
        for (String field : List.of("timestamp", "INSERT", "AT_LEAST_ONCE")) {
            pipeline.setDefinitionJson(KAFKA.replace(field, ""));
            mvc.perform(request(URL, PREPARE)).andExpect(status().isUnprocessableEntity());
        }
    }

    @Test
    void supersededAndExpiredSessionPlansCannotConfirm() {
        var store = new ReleaseSession();
        var stale = new ReleasePlan("id", "rev", "admin", 7L, 1, "target", null, "NONE", null, 1, null, 1, null, null);
        long first = store.begin(7L);
        long second = store.begin(7L);
        assertThatThrownBy(() -> store.put(first, stale)).isInstanceOf(ReleasePlans.Rejected.class);
        store.put(second, stale);
        assertThatThrownBy(() -> store.get("admin", "id")).isInstanceOf(ReleasePlans.Rejected.class);
    }

    private MockHttpServletRequestBuilder request(String path, String body) {
        return post(path).contentType("application/json").content(body).locale(Locale.US)
                .session(session).with(user("admin").roles("ADMIN")).with(csrf());
    }
}

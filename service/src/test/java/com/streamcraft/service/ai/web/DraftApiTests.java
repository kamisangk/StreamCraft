package com.streamcraft.service.ai.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.user;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.service.ai.draft.DraftCompiler;
import com.streamcraft.service.ai.service.AssistantAccess;
import com.streamcraft.service.ai.settings.AiSettings;
import com.streamcraft.service.ai.settings.AiSettingsService;
import com.streamcraft.service.ai.service.DraftPreview;
import com.streamcraft.service.config.SecurityConfig;
import com.streamcraft.service.config.StreamCraftAuthProperties;
import com.streamcraft.service.pipeline.persistence.PipelineRepository;
import com.streamcraft.service.pipeline.service.PipelineDefinitionService;
import com.streamcraft.service.pipeline.service.PipelineExecutionService;
import com.streamcraft.service.pipeline.web.PipelinePreviewOutputResponse;
import com.streamcraft.service.pipeline.web.PipelinePreviewResponse;
import com.streamcraft.service.security.InternalAccessProperties;
import com.streamcraft.service.security.InternalTokenFilter;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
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

@WebMvcTest(value = DraftApiController.class, properties = {
        "streamcraft.auth.remember-me-key=test-remember-me-key", "streamcraft.internal.token=test-internal-token"})
@EnableConfigurationProperties({StreamCraftAuthProperties.class, InternalAccessProperties.class})
@Import({SecurityConfig.class, InternalTokenFilter.class, AssistantAccess.class, AssistantSessions.class, DraftPreview.class})
class DraftApiTests {
    @MockBean private AiSettingsService settings;

    @org.junit.jupiter.api.BeforeEach
    void enableAssistant() {
        when(settings.current()).thenReturn(new AiSettings(1, true, true, true, true, false, "", "", "", 3000));
    }

    private static final String API = "/api/ai/drafts";
    private static final String EDIT = """
            {"pipelineId":7,"baseRevision":0,"clientRevision":3,"instruction":"Change threshold from 100 to 200"}
            """;
    private static final String CHECK = """
            {"draftRevision":1,"clientRevision":3}
            """;
    private final MockHttpSession session = new MockHttpSession();
    @Autowired MockMvc mvc;
    @Autowired ObjectMapper json;
    @MockBean PipelineRepository pipelines;
    @MockBean PipelineDefinitionService definitions;
    @MockBean DraftCompiler compiler;
    @MockBean PipelineExecutionService execution;
    @MockBean UserDetailsService users;

    @BeforeEach
    void setup() {
        for (String name : List.of("admin", "other")) {
            when(users.loadUserByUsername(name)).thenReturn(User.withUsername(name).password("x").roles("ADMIN").build());
        }
        when(pipelines.findEditRevision(7L)).thenReturn(Optional.of(0L));
        when(definitions.getDefinition(7L)).thenReturn(json.createObjectNode().put("password", "protected-value"));
        when(compiler.compile(any(), any(), any(), any())).thenReturn(
                new DraftCompiler.Result(null, "filter-1", "amount >= 100", "amount >= 200"));
    }

    @Test
    void requiresCsrfCurrentAdminAndStrictInput() throws Exception {
        mvc.perform(post(API).contentType("application/json").content(EDIT).with(user("admin").roles("ADMIN")))
                .andExpect(status().isForbidden());
        mvc.perform(request(API, EDIT).with(user("admin").roles("ADMIN", "INTERNAL"))).andExpect(status().isForbidden());
        mvc.perform(request(API, EDIT.replace("3,", "3.5,"))).andExpect(status().isBadRequest());
        mvc.perform(request(API, EDIT.replace("3,", "3,\"clientRevision\":4,"))).andExpect(status().isBadRequest());
        mvc.perform(request(API, EDIT.replace("3,", "3,\"deploy\":true,"))).andExpect(status().isBadRequest());
        mvc.perform(request(API, EDIT.replace("3,", "3," + " ".repeat(131072)))).andExpect(status().isBadRequest());
        verifyNoInteractions(compiler, execution, definitions);
    }

    @Test
    void scopesDraftBySessionOwnerAndVersion() throws Exception {
        String url = generate();
        mvc.perform(get(url).with(user("admin").roles("ADMIN"))).andExpect(status().isNotFound());
        mvc.perform(get(url).session(session).with(user("other").roles("ADMIN"))).andExpect(status().isNotFound());
        mvc.perform(get(url).session(session).with(user("admin").roles("ADMIN"))).andExpect(status().isOk())
                .andExpect(jsonPath("$.nodeId").value("filter-1")).andExpect(jsonPath("$.definition").doesNotExist());
        mvc.perform(request(url + "/preview", CHECK.replace("3", "4"))).andExpect(status().isConflict());
        mvc.perform(request(url + "/preview", CHECK.replace("1", "2"))).andExpect(status().isConflict());
        when(pipelines.findEditRevision(7L)).thenReturn(Optional.of(1L));
        mvc.perform(request(url + "/preview", CHECK)).andExpect(status().isConflict());
        mvc.perform(get(url).session(session).with(user("admin").roles("ADMIN"))).andExpect(status().isConflict());
        mvc.perform(request(API, EDIT)).andExpect(status().isConflict());
        verifyNoInteractions(execution);
    }

    @Test
    void rechecksAfterCompilationAndRejectsAmbiguity() throws Exception {
        when(pipelines.findEditRevision(7L)).thenReturn(Optional.of(0L), Optional.of(1L));
        mvc.perform(request(API, EDIT)).andExpect(status().isConflict());
        when(compiler.compile(any(), any(), any(), any())).thenThrow(new IllegalArgumentException("secret"));
        mvc.perform(request(API, """
                {"instruction":"create orders","clientRevision":0}
                """)).andExpect(status().isUnprocessableEntity()).andExpect(jsonPath("$.code").value("NEEDS_INPUT"));
        verifyNoInteractions(execution);
    }

    @Test
    void comparesOnlyCanonicalSamplesAndRejectsInvalidCoreResults() throws Exception {
        String preview = generate() + "/preview";
        when(compiler.preview(anyString())).thenAnswer(call -> json.createObjectNode()
                .put("condition", call.getArgument(0, String.class)));
        when(execution.preview(argThat(request -> request != null && request.definitionJson().equals("{\"condition\":\"amount >= 100\"}"))))
                .thenReturn(routes(new int[]{360, 100, 120, 200}, 99));
        when(execution.preview(argThat(request -> request != null
                && request.definitionJson().equals("{\"condition\":\"amount >= 200\"}"))))
                .thenReturn(routes(new int[]{360, 200}, 120, 100, 99), routes(new int[]{200}, 99),
                        routes(new int[]{360, 200}, 120, 120, 99));
        var response = mvc.perform(request(preview, CHECK)).andExpect(status().isOk()).andReturn().getResponse();
        var samples = json.readTree(response.getContentAsString()).path("samples");
        assertThat(samples.size()).isEqualTo(5);
        for (int i = 0; i < 5; i++) {
            int amount = List.of(99, 100, 120, 200, 360).get(i);
            assertThat(samples.get(i).path("amount").intValue()).isEqualTo(amount);
            assertThat(samples.get(i).path("before").asText()).isEqualTo(amount >= 100 ? "MYSQL_SINK" : "KAFKA_SINK");
            assertThat(samples.get(i).path("after").asText()).isEqualTo(amount >= 200 ? "MYSQL_SINK" : "KAFKA_SINK");
        }
        mvc.perform(request(preview, CHECK)).andExpect(status().isServiceUnavailable());
        mvc.perform(request(preview, CHECK)).andExpect(status().isServiceUnavailable());
    }

    @Test
    void concurrentReplacementAndExpiryFailClosed() {
        var sessions = new AssistantSessions();
        var now = Instant.EPOCH;
        String id = sessions.open("admin", null, now);
        Draft draft = new Draft(id, null, null, 0, 1, null, "filter-1", null, "amount >= 100");
        assertThat(sessions.publish("admin", draft, now)).isTrue();
        assertThat(sessions.publish("admin", draft, now)).isFalse();
        assertThat(sessions.draft("admin", id, now.plusSeconds(1800))).isNull();
    }

    private String generate() throws Exception {
        String body = mvc.perform(request(API, EDIT)).andExpect(status().isOk())
                .andExpect(jsonPath("$.draftRevision").value(1)).andReturn().getResponse().getContentAsString();
        assertThat(body).doesNotContain("protected-value", "password", "Change threshold");
        return API + "/" + json.readTree(body).get("conversationId").textValue();
    }

    private MockHttpServletRequestBuilder request(String url, String body) {
        return post(url).session(session).contentType("application/json").content(body)
                .with(user("admin").roles("ADMIN")).with(csrf());
    }

    private PipelinePreviewResponse routes(int[] matched, int... rejected) {
        return new PipelinePreviewResponse(List.of(output("mysql-1", matched), output("kafka-1", rejected)));
    }

    private PipelinePreviewOutputResponse output(String id, int[] amounts) {
        return new PipelinePreviewOutputResponse(id, id, Arrays.stream(amounts)
                .mapToObj(value -> "{\"amount\":" + value + "}").toList());
    }
}

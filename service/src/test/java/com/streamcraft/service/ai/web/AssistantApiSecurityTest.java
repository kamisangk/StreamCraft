package com.streamcraft.service.ai.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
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
import com.streamcraft.service.ai.model.ModelGateway;
import com.streamcraft.service.ai.service.AssistantAccess;
import com.streamcraft.service.ai.settings.AiSettings;
import com.streamcraft.service.ai.settings.AiSettingsService;
import com.streamcraft.service.ai.service.StatusEvidence;
import com.streamcraft.service.ai.service.StatusEvidenceService;
import com.streamcraft.service.config.SecurityConfig;
import com.streamcraft.service.config.StreamCraftAuthProperties;
import com.streamcraft.service.security.InternalAccessProperties;
import com.streamcraft.service.security.InternalTokenFilter;
import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.annotation.Import;
import org.springframework.mock.web.MockHttpSession;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

@WebMvcTest(value = AssistantApiController.class, properties = {
        "streamcraft.auth.remember-me-key=test-remember-me-key",
        "streamcraft.internal.token=test-internal-token"})
@EnableConfigurationProperties({StreamCraftAuthProperties.class, InternalAccessProperties.class})
@Import({SecurityConfig.class, InternalTokenFilter.class, AssistantAccess.class, AssistantSessions.class})
@ExtendWith(OutputCaptureExtension.class)
class AssistantApiSecurityTest {
    @MockBean private AiSettingsService settings;

    @org.junit.jupiter.api.BeforeEach
    void enableAssistant() {
        when(settings.current()).thenReturn(new AiSettings(1, true, true, true, true, false, "", "", "", 3000));
    }


    private static final String QUERY = "/api/ai/status-queries";
    private static final String SESSION = "/api/ai/sessions/{id}";
    private static final String HEALTH = "/api/ai/health";
    private static final String MARKER = "fake-key-019827";

    @Autowired private MockMvc mvc;
    @Autowired private ObjectMapper mapper;
    @MockBean private StatusEvidenceService evidence;
    @MockBean private ModelGateway model;
    @MockBean private UserDetailsService users;

    @BeforeEach
    void admins() {
        for (String name : new String[]{"admin", "other"}) {
            when(users.loadUserByUsername(name)).thenReturn(User.withUsername(name).password("x").roles("ADMIN").build());
        }
    }

    @Test
    void requiresAdminAndCsrfAndKeepsInternalTokenDefinitionOnly() throws Exception {
        mvc.perform(get(HEALTH).header("X-StreamCraft-Internal-Token", "test-internal-token"))
                .andExpect(status().is3xxRedirection());
        mvc.perform(get(HEALTH).with(user("admin").roles("INTERNAL"))).andExpect(status().isForbidden());
        mvc.perform(get(HEALTH).with(user("admin").roles("ADMIN", "INTERNAL"))).andExpect(status().isForbidden());
        mvc.perform(query("{}").with(user("reader"))).andExpect(status().isForbidden());
        mvc.perform(post(QUERY).with(user("admin").roles("ADMIN")).contentType("application/json").content("{}"))
                .andExpect(status().isForbidden());
        verifyNoInteractions(evidence, model);
        when(model.health()).thenReturn("DISABLED");
        mvc.perform(get(HEALTH).with(user("admin").roles("ADMIN"))).andExpect(status().isOk())
                .andExpect(jsonPath("$.modelStatus").value("DISABLED"));
    }

    @Test
    void preservesFactsDuringOutageAndBindsReferenceToSessionOwnerAndScope(CapturedOutput output) throws Exception {
        var session = new MockHttpSession();
        when(evidence.query(7L, null)).thenReturn(new StatusEvidence(Instant.EPOCH, "FLINK", "PARTIAL",
                "MISSING_METRICS", 7L, "RUNNING", "RUNNING", "RUNNING",
                Map.of("durationMs", new StatusEvidence.Metric(false, null)), Map.of(), "STANDALONE"));
        when(model.explain(any(), any())).thenThrow(new IllegalStateException(MARKER));
        String answer = mvc.perform(query("""
                {"question":"How is it doing? token=%s","pipelineId":7}
                """.formatted(MARKER)).session(session)).andExpect(status().isOk())
                .andExpect(jsonPath("$.modelStatus").value("UNAVAILABLE"))
                .andExpect(jsonPath("$.evidence.rawState").value("RUNNING"))
                .andExpect(jsonPath("$.explanation").doesNotExist()).andReturn().getResponse().getContentAsString();
        verify(model).explain(eq(new ModelGateway.Facts("RUNNING", 0, 1)), any());
        assertThat(answer).doesNotContain(MARKER);
        String id = mapper.readTree(answer).get("conversationId").asText();
        mvc.perform(get(SESSION, id).session(session).with(user("admin").roles("ADMIN")))
                .andExpect(status().isOk()).andExpect(jsonPath("$.pipelineId").value(7))
                .andExpect(jsonPath("$.question").doesNotExist());
        mvc.perform(get(SESSION, id).with(user("admin").roles("ADMIN"))).andExpect(status().isNotFound());
        mvc.perform(get(SESSION, id).session(session).with(user("other").roles("ADMIN")))
                .andExpect(status().isNotFound());
        mvc.perform(query("""
                {"question":"状态","conversationId":"%s","pipelineId":8}
                """.formatted(id)).session(session)).andExpect(status().isConflict());
        mvc.perform(query("""
                {"question":"指标","conversationId":"%s"}
                """.formatted(id)).session(session)).andExpect(status().isOk())
                .andExpect(jsonPath("$.modelStatus").value("NOT_REQUESTED"))
                .andExpect(jsonPath("$.conversationId").value(id));
        when(users.loadUserByUsername("admin")).thenReturn(User.withUsername("admin").password("x").roles("USER").build());
        mvc.perform(get(SESSION, id).session(session).with(user("admin").roles("ADMIN")))
                .andExpect(status().isForbidden());
        assertThat(output.getAll()).doesNotContain(MARKER);
    }

    @Test
    void invalidAndUnsupportedRequestsFailBeforeLookup(CapturedOutput output) throws Exception {
        for (String body : new String[]{MARKER, "x".repeat(10241), """
                {"question":"status","pipelineId":2.5}
                """, """
                {"question":"restart failed jobs"}
                """, """
                {"question":"指标"}
                """}) {
            String response = mvc.perform(query(body)).andExpect(status().isBadRequest())
                    .andReturn().getResponse().getContentAsString();
            assertThat(response).doesNotContain(MARKER);
        }
        verifyNoInteractions(evidence, model);
        assertThat(output.getAll()).doesNotContain(MARKER);
    }

    @Test
    void platformAndAmbiguousNamesStayLocal() throws Exception {
        when(evidence.query(null, null)).thenReturn(new StatusEvidence(Instant.EPOCH, "STORED", "COMPLETE",
                "OK", null, "UNKNOWN", "UNKNOWN", "UNKNOWN", Map.of(), Map.of("TOTAL", 3L), "PLATFORM"));
        when(evidence.query(null, "orders")).thenReturn(new StatusEvidence(Instant.EPOCH, "STORED", "NEEDS_INPUT",
                "AMBIGUOUS", null, "UNKNOWN", "UNKNOWN", "UNKNOWN", Map.of(), Map.of(), "UNKNOWN"));
        mvc.perform(query("""
                {"question":"平台运行情况怎么样？"}
                """)).andExpect(status().isOk()).andExpect(jsonPath("$.evidence.counts.TOTAL").value(3))
                .andExpect(jsonPath("$.conversationId").isString());
        mvc.perform(query("""
                {"question":"Is the job healthy?","pipelineName":"orders"}
                """)).andExpect(status().isOk()).andExpect(jsonPath("$.evidence.reason").value("AMBIGUOUS"))
                .andExpect(jsonPath("$.conversationId").doesNotExist());
        verifyNoInteractions(model);
    }

    @Test
    void boundsAndExpiresReferences() {
        AssistantSessions sessions = new AssistantSessions();
        String first = sessions.open("admin", 1L, Instant.EPOCH);
        for (long i = 2; i <= 16; i++) {
            sessions.open("admin", i, Instant.EPOCH);
        }
        String last = sessions.open("admin", 17L, Instant.EPOCH);
        assertThat(sessions.find("admin", first, Instant.EPOCH)).isNull();
        assertThat(sessions.find("admin", last, Instant.EPOCH)).isNotNull();
        assertThat(sessions.find("admin", last, Instant.EPOCH.plusSeconds(1800))).isNull();
    }

    private MockHttpServletRequestBuilder query(String body) {
        return post(QUERY).with(user("admin").roles("ADMIN")).with(csrf().asHeader())
                .contentType("application/json").content(body);
    }
}

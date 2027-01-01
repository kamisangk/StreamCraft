package com.streamcraft.service.scheduler;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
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
import com.streamcraft.service.config.SecurityConfig;
import com.streamcraft.service.config.StreamCraftAuthProperties;
import com.streamcraft.service.security.InternalAccessProperties;
import com.streamcraft.service.security.InternalTokenFilter;
import java.time.Instant;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.mock.web.MockHttpSession;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

@WebMvcTest(value = InspectionApiController.class, properties = {
        "streamcraft.auth.remember-me-key=test-remember-me-key", "streamcraft.internal.token=test-internal-token"})
@EnableConfigurationProperties({StreamCraftAuthProperties.class, InternalAccessProperties.class})
@Import({SecurityConfig.class, InternalTokenFilter.class, AssistantAccess.class, InspectionPreviewSession.class})
class InspectionApiTests {
    @MockBean private AiSettingsService settings;

    @org.junit.jupiter.api.BeforeEach
    void enableAssistant() {
        when(settings.current()).thenReturn(new AiSettings(1, true, true, true, true, false, "", "", "", 3000));
    }

    private static final String API = "/api/inspections";
    private static final String DAILY = """
            {"scope":"PLATFORM","frequency":"DAILY","hour":9,"minute":0}
            """;
    private static final InspectionPlan PLAN = new InspectionPlan(InspectionPlan.Scope.PLATFORM, null,
            InspectionPlan.Frequency.DAILY, 9, 0, "Asia/Shanghai");
    private static final String ID = UUID.randomUUID().toString();
    private static final String RUN = UUID.randomUUID().toString();
    @Autowired private MockMvc mvc;
    @Autowired private ObjectMapper mapper;
    @Autowired private AssistantAccess access;
    @MockBean private InspectionService service;
    @MockBean private UserDetailsService users;

    @BeforeEach
    void admins() {
        for (String name : List.of("admin", "other")) {
            when(users.loadUserByUsername(name)).thenReturn(User.withUsername(name).password("x").roles("ADMIN").build());
        }
    }

    @Test
    void requiresCurrentInteractiveAdminAndCsrf() throws Exception {
        mvc.perform(get(API).header("X-StreamCraft-Internal-Token", "test-internal-token"))
                .andExpect(status().is3xxRedirection());
        mvc.perform(get(API).with(user("reader"))).andExpect(status().isForbidden());
        mvc.perform(get(API).with(user("admin").roles("ADMIN", "INTERNAL"))).andExpect(status().isForbidden());
        mvc.perform(post(API + "/preview").with(user("admin").roles("ADMIN")).contentType("application/json")
                .content(DAILY)).andExpect(status().isForbidden());
        when(users.loadUserByUsername("admin")).thenReturn(User.withUsername("admin").password("x").roles("USER").build());
        mvc.perform(write("/preview", DAILY)).andExpect(status().isForbidden());
        mvc.perform(get(API + "/" + ID + "/history").with(user("admin").roles("ADMIN")))
                .andExpect(status().isForbidden());
        verifyNoInteractions(service);
    }

    @Test
    void previewRequiresExplicitOwnerBoundConfirmationOfExactlyTheReviewedPlan() throws Exception {
        var session = new MockHttpSession();
        var next = PLAN.nextThree(Instant.parse("2026-12-30T00:00:00Z"));
        when(service.preview("admin", PLAN)).thenReturn(next);
        String response = mvc.perform(write("/preview", DAILY).session(session)).andExpect(status().isOk())
                .andExpect(jsonPath("$.plan.zone").value("Asia/Shanghai"))
                .andExpect(jsonPath("$.next.length()").value(3))
                .andExpect(jsonPath("$.next[0]").value("2026-12-30T01:00:00Z"))
                .andReturn().getResponse().getContentAsString();
        String id = mapper.readTree(response).get("previewId").asText();
        String confirm = "{\"previewId\":\"" + id + "\",\"confirmed\":true}";
        mvc.perform(write("", confirm)).andExpect(status().isNotFound());
        mvc.perform(write("", confirm).session(session).with(user("other").roles("ADMIN")))
                .andExpect(status().isNotFound());
        for (String invalid : List.of(confirm.replace("true", "false"), confirm.replace("true", "\"true\""),
                confirm.replace("}", ",\"minute\":10}"))) {
            mvc.perform(write("", invalid).session(session)).andExpect(status().isBadRequest());
        }
        when(service.create("admin", id, PLAN)).thenReturn(new InspectionSchedule(id, PLAN, 1, true, next.get(0)));
        mvc.perform(write("", confirm).session(session)).andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(id)).andExpect(jsonPath("$.plan.hour").value(9));
    }

    @Test
    void rejectsMalformedOrAmbiguousCommandsBeforeLookup() throws Exception {
        for (String invalid : List.of("null", "x".repeat(1025), DAILY + "{}", DAILY.replace("\"DAILY\"", "0"),
                DAILY.replace("9", "9.1"), DAILY.replace("9", "\"9\""), DAILY.replace(",\"minute\":0", ""),
                DAILY.replace("}", ",\"minute\":20}"), DAILY.replace("}", ",\"owner\":\"other\"}"))) {
            mvc.perform(write("/preview", invalid)).andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.code").value("INVALID_QUERY"));
        }
        mvc.perform(write("/preview?owner=other", DAILY)).andExpect(status().isBadRequest());
        mvc.perform(write("/" + ID + "/pause", "{}")).andExpect(status().isBadRequest());
        mvc.perform(write("/" + ID + "/run", "{\"revision\":1}")).andExpect(status().isBadRequest());
        verifyNoInteractions(service);
    }

    @Test
    void passesRevisionAndManualRequestIdAndScopesHistoryToOwner() throws Exception {
        when(service.pause("admin", ID, 1)).thenReturn(new InspectionSchedule(ID, PLAN, 2, false, null));
        when(service.resume("admin", ID, 1)).thenThrow(new IllegalStateException("private-marker"));
        mvc.perform(write("/" + ID + "/pause", "{\"revision\":1}")).andExpect(status().isOk())
                .andExpect(jsonPath("$.enabled").value(false)).andExpect(jsonPath("$.revision").value(2));
        String error = mvc.perform(write("/" + ID + "/resume", "{\"revision\":1}")).andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("CONFLICT")).andReturn().getResponse().getContentAsString();
        assertThat(error).doesNotContain("private-marker");
        var report = new InspectionReport(Instant.EPOCH, "STORED", "UNAVAILABLE", 4, 0, null, null);
        var run = new InspectionRun(RUN, ID, 3, Instant.EPOCH, true, "COMPLETED", report);
        String request = UUID.randomUUID().toString();
        when(service.runNow("admin", ID, 3, request)).thenReturn(run);
        when(service.history("admin", ID)).thenReturn(List.of(run));
        when(service.detail("other", ID, RUN)).thenThrow(new NoSuchElementException());
        mvc.perform(write("/" + ID + "/run", "{\"revision\":3,\"requestId\":\"" + request + "\"}"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.id").value(RUN));
        String history = API + "/" + ID + "/history";
        mvc.perform(get(history).with(user("admin").roles("ADMIN"))).andExpect(status().isOk())
                .andExpect(jsonPath("$[0].report.coverage").value("UNAVAILABLE"))
                .andExpect(jsonPath("$[0].report.failures").doesNotExist());
        mvc.perform(get(history + "/" + RUN).with(user("other").roles("ADMIN"))).andExpect(status().isNotFound());
    }

    @Test
    void disabledSchedulerStillAllowsAssistantHistory() {
        when(settings.current()).thenReturn(new AiSettings(2, true, true, true, false, false, "", "", "", 3000));
        var controller = new InspectionApiController(access, service, new InspectionPreviewSession());
        var current = users.loadUserByUsername("admin");
        var admin = UsernamePasswordAuthenticationToken.authenticated(current, null, current.getAuthorities());
        assertThat(controller.list(admin).enabled()).isFalse();
        assertThat(controller.history(admin, ID)).isEmpty();
        assertThatThrownBy(() -> controller.preview(admin, null)).isInstanceOf(AccessDeniedException.class);
    }

    @Test
    void anotherPreviewSupersedesThePriorOneAndSessionReferencesExpire() {
        var session = new InspectionPreviewSession();
        var first = session.store("admin", PLAN, Instant.EPOCH);
        var second = session.store("admin", PLAN, Instant.EPOCH);
        assertThatThrownBy(() -> session.reviewed("admin", first, Instant.EPOCH)).isInstanceOf(NoSuchElementException.class);
        assertThatThrownBy(() -> session.reviewed("admin", second, Instant.EPOCH.plusSeconds(300)))
                .isInstanceOf(IllegalStateException.class);
    }

    private MockHttpServletRequestBuilder write(String path, String body) {
        return post(API + path).with(user("admin").roles("ADMIN")).with(csrf().asHeader())
                .contentType("application/json").content(body);
    }
}

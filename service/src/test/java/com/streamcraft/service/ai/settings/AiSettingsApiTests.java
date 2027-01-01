package com.streamcraft.service.ai.settings;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.user;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.streamcraft.service.runtime.service.FlinkCredentialStore;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.servlet.MockMvc;

@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:ai-settings-${random.uuid};DB_CLOSE_DELAY=-1",
"spring.datasource.hikari.maximum-pool-size=2",
        "spring.datasource.driver-class-name=org.h2.Driver", "spring.jpa.database-platform=org.hibernate.dialect.H2Dialect",
        "streamcraft.auth.remember-me-key=test-remember-me-key", "streamcraft.internal.token=test-core",
        "STREAMCRAFT_FLINK_CREDENTIAL_KEY=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
})
@AutoConfigureMockMvc
class AiSettingsApiTests {
    private static final String URL = "/api/settings/ai";
    private static final String BODY = """
            {"revision":%d,"enabled":true,"modelEnabled":true,"draftsEnabled":true,"deploymentsEnabled":false,
             "inspectionsEnabled":false,"baseUrl":"https://provider.invalid/v1","modelName":"test-model",
             "timeoutMs":3000,"apiKey":"%s","clearApiKey":false}
            """;
    @Autowired MockMvc http;
    @Autowired JdbcTemplate jdbc;
    @Autowired FlinkCredentialStore cipher;
    @Autowired AiSettingsService settings;

    @Test
    void rejectsUnprivilegedStaleInternalAndCsrfFreeRequests() throws Exception {
        http.perform(get(URL).with(user("reader"))).andExpect(status().isForbidden());
        http.perform(get(URL).with(user("former-admin").roles("ADMIN"))).andExpect(status().isForbidden());
        http.perform(get(URL).with(user("admin").roles("ADMIN", "INTERNAL"))).andExpect(status().isForbidden());
        http.perform(put(URL).with(user("admin").roles("ADMIN")).contentType(MediaType.APPLICATION_JSON)
                .content(BODY.formatted(0, "unused"))).andExpect(status().isForbidden());
        http.perform(post(URL + "/test").with(user("admin").roles("ADMIN")).contentType(MediaType.APPLICATION_JSON)
                .content(BODY.formatted(0, "unused"))).andExpect(status().isForbidden());
    }

    @Test
    void settingsSurviveReloadAndRemainAccessibleWhenTheConsoleIsOff() throws Exception {
        var admin = user("admin").roles("ADMIN");
        String marker = UUID.randomUUID().toString();
        http.perform(get(URL).with(admin)).andExpect(status().isOk()).andExpect(jsonPath("$.enabled").value(false));
        http.perform(get("/api/ai/health").with(admin)).andExpect(status().isForbidden());
        String response = http.perform(put(URL).with(admin).with(csrf()).contentType(MediaType.APPLICATION_JSON)
                .content(BODY.formatted(0, marker))).andExpect(status().isOk())
                .andExpect(jsonPath("$.apiKeyConfigured").value(true)).andExpect(jsonPath("$.apiKey").doesNotExist())
                .andReturn().getResponse().getContentAsString();
        assertThat(response).doesNotContain(marker);
        assertThat(jdbc.queryForObject("select encrypted_key from ai_settings", String.class)).doesNotContain(marker);
        assertThat(new AiSettingsService(jdbc, cipher).current().apiKey()).isEqualTo(marker);
        http.perform(get("/api/ai/health").with(admin)).andExpect(jsonPath("$.modelStatus").value("READY"));
        http.perform(put(URL).with(admin).with(csrf()).contentType(MediaType.APPLICATION_JSON)
                .content(BODY.formatted(0, ""))).andExpect(status().isConflict());
        for (String invalid : new String[]{BODY.formatted(1, "").replace("provider.invalid", "other.invalid"),
                BODY.formatted(1, marker).replace("https:", "http:"), BODY.formatted(1, marker).replace("3000", "0"),
                BODY.formatted(1, marker).replace("3000", "3000,\"timeoutMs\":2000")}) {
            http.perform(put(URL).with(admin).with(csrf()).contentType(MediaType.APPLICATION_JSON).content(invalid))
                    .andExpect(status().isBadRequest()).andExpect(jsonPath("$.code").value("INVALID_SETTINGS"));
        }
        http.perform(put(URL).with(admin).with(csrf()).contentType(MediaType.APPLICATION_JSON)
                .content(BODY.formatted(1, "").replace("\"enabled\":true", "\"enabled\":false")))
                .andExpect(status().isOk()).andExpect(jsonPath("$.revision").value(2));
        assertThat(settings.current().apiKey()).isEqualTo(marker);
        http.perform(get("/api/ai/health").with(admin)).andExpect(status().isForbidden());
        http.perform(put(URL).with(admin).with(csrf()).contentType(MediaType.APPLICATION_JSON)
                .content(BODY.formatted(2, "").replace("\"modelEnabled\":true", "\"modelEnabled\":false")
                        .replace("\"clearApiKey\":false", "\"clearApiKey\":true")))
                .andExpect(status().isOk()).andExpect(jsonPath("$.apiKeyConfigured").value(false));
        assertThat(jdbc.queryForObject("select encrypted_key from ai_settings", String.class)).isNull();
        http.perform(get("/api/ai/health").with(admin)).andExpect(jsonPath("$.modelStatus").value("DISABLED"));
    }
}

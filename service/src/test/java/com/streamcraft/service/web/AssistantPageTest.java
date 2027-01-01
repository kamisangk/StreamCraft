package com.streamcraft.service.web;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.user;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.streamcraft.service.ai.service.AssistantAccess;
import com.streamcraft.service.ai.settings.AiSettings;
import com.streamcraft.service.ai.settings.AiSettingsService;
import com.streamcraft.service.config.SecurityConfig;
import com.streamcraft.service.config.StreamCraftAuthProperties;
import com.streamcraft.service.security.InternalAccessProperties;
import com.streamcraft.service.security.InternalTokenFilter;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(value = PageController.class, properties = {
        "streamcraft.auth.remember-me-key=test-remember-me-key",
        "streamcraft.internal.token=test-internal-token"})
@EnableConfigurationProperties({StreamCraftAuthProperties.class, InternalAccessProperties.class})
@Import({SecurityConfig.class, InternalTokenFilter.class, AssistantAccess.class})
class AssistantPageTest {
    @MockBean private AiSettingsService settings;

    @org.junit.jupiter.api.BeforeEach
    void enableAssistant() {
        when(settings.current()).thenReturn(new AiSettings(1, true, true, true, true, false, "", "", "", 3000));
    }

    @Autowired private MockMvc mvc;
    @MockBean private UserDetailsService users;

    @Test
    void adminCanQueryAndReturnFromStudio() throws Exception {
        when(users.loadUserByUsername("admin")).thenReturn(User.withUsername("admin").password("unused").roles("ADMIN").build());
        var admin = user("admin").roles("ADMIN");
        mvc.perform(get("/ai").param("lang", "en-US").with(admin))
                .andExpect(status().isOk())
                .andExpect(content().string(containsString("<h1>AI console</h1>")))
                .andExpect(content().string(containsString("data-nav-key=\"ai\"")))
                .andExpect(content().string(containsString("data-token=\"")))
                .andExpect(content().string(containsString("/js/ai.js")));
        mvc.perform(get("/ai").param("lang", "zh-CN").with(admin))
                .andExpect(content().string(containsString("<h1>AI 工作台</h1>")));
        mvc.perform(get("/studio/42").with(admin))
                .andExpect(status().isOk())
                .andExpect(content().string(containsString("id=\"ai-return\"")));
    }

    @Test
    void staleAdministratorCannotOpenConsoleOrSeeEntries() throws Exception {
        when(users.loadUserByUsername("admin")).thenReturn(User.withUsername("admin").password("unused").roles("USER").build());
        var admin = user("admin").roles("ADMIN");
        mvc.perform(get("/ai").with(admin)).andExpect(status().isForbidden());
        for (String path : new String[]{"/main", "/studio/42"}) {
            mvc.perform(get(path).with(admin)).andExpect(status().isOk())
                    .andExpect(content().string(not(containsString("href=\"/ai\""))))
                    .andExpect(content().string(not(containsString("/js/ai.js"))));
        }
    }
}

package com.streamcraft.service.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.user;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.streamcraft.service.flink.client.FlinkConnection;
import com.streamcraft.service.flink.client.FlinkOverviewClient;
import com.streamcraft.service.flink.client.FlinkOverviewResponse;
import com.streamcraft.service.runtime.persistence.FlinkRuntimeTargetRepository;
import com.streamcraft.service.runtime.service.FlinkRuntimeTargetService;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

@SpringBootTest(properties = {
        "streamcraft.auth.remember-me-key=test-remember-me-key",
        "streamcraft.internal.token=test-internal-token",
        "spring.datasource.url=jdbc:h2:mem:flink-target-${random.uuid};DB_CLOSE_DELAY=-1;MODE=PostgreSQL",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.hikari.maximum-pool-size=2",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "STREAMCRAFT_FLINK_CREDENTIAL_KEY=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
})
@AutoConfigureMockMvc
class FlinkTargetApiTestCase {
    @MockBean FlinkOverviewClient overview;
    @Autowired MockMvc mvc;
    @Autowired FlinkRuntimeTargetRepository repository;
    @Autowired FlinkRuntimeTargetService targets;

    @Test
    void testSaveReadAndRotateCredentialsOnTheSameEndpoint() throws Exception {
        String path = "/api/runtime-target/standalone";
        String payload = """
                {"jobManagerUrl":"https://flink.example/proxy/","authType":"API_KEY",
                 "headers":[{"name":"X-API-Key","value":"test-credential"}]}
                """;
        when(overview.fetchOverview(anyString(), any(FlinkConnection.class))).thenAnswer(invocation -> {
            assertThat((String) invocation.getArgument(0)).isEqualTo("https://flink.example/proxy");
            Map<String, String> headers = invocation.getArgument(1, FlinkConnection.class).headers();
            assertThat(headers.get("X-API-Key")).isIn("test-credential", "rotated-value");
            return new FlinkOverviewResponse(1, 4, 3, "2.2.0");
        });
        mvc.perform(get("/runtime-target").with(user("admin"))).andExpect(status().isOk());
        mvc.perform(post(path + "/test").with(user("admin")).with(csrf())
                        .contentType(MediaType.APPLICATION_JSON).content(payload))
                .andExpect(status().isOk()).andExpect(jsonPath("$.status").value("CONNECTED"));
        assertThat(repository.count()).isZero();
        mvc.perform(put(path).with(user("admin")).with(csrf()).contentType(MediaType.APPLICATION_JSON).content(payload))
                .andExpect(status().isOk()).andExpect(jsonPath("$.credentialsConfigured").value(true));
        var first = targets.requireTarget();
        assertThat(first.getEncryptedHeaders()).startsWith("v1:").doesNotContain("test-credential");
        var response = mvc.perform(get("/api/runtime-target").with(user("admin")))
                .andExpect(status().isOk()).andExpect(jsonPath("$.headerNames[0]").value("X-API-Key"))
                .andReturn().getResponse().getContentAsString();
        assertThat(response).doesNotContain("test-credential", first.getEncryptedHeaders());
        mvc.perform(put(path).with(user("admin")).with(csrf()).contentType(MediaType.APPLICATION_JSON)
                        .content(payload.replace("test-credential", "rotated-value"))).andExpect(status().isOk());
        assertThat(repository.updateValidation(first)).isZero();
        assertThat(targets.revalidate().getFlinkVersion()).isEqualTo("2.2.0");
        assertThat(repository.count()).isOne();
    }
}

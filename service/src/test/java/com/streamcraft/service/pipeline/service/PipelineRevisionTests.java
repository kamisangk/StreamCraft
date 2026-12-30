package com.streamcraft.service.pipeline.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doAnswer;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.service.config.UiMessageService;
import com.streamcraft.service.pipeline.model.Pipeline;
import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import com.streamcraft.service.pipeline.persistence.PipelineRepository;
import com.streamcraft.service.pipeline.web.PipelineApiController;
import com.streamcraft.service.pipeline.web.PipelineRevisionConflictHandler;
import com.streamcraft.service.pipeline.web.SavePipelineRequest;
import com.streamcraft.service.runtime.service.FlinkCredentialStore;
import java.util.Base64;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Transactional(propagation = Propagation.NOT_SUPPORTED)
@DataJpaTest(properties = "spring.jpa.database-platform=org.hibernate.dialect.H2Dialect", showSql = false)
class PipelineRevisionTests extends PipelineRevisionFixture {
    @Test
    void knownBaseReturnsConflictAndLegacyWritesStillAdvanceTheHead() throws Exception {
        Pipeline first = create();
        Long id = first.getId();
        assertThat(first.getEditRevision()).isEqualTo(1);
        jdbc.update("update pipelines set last_job_id = 'job', last_run_status = 'RUNNING' where id = ?", id);
        Pipeline edited = crud.save(new SavePipelineRequest(id, first.getName(), null, graph("second")));
        assertThat(edited.getEditRevision()).isEqualTo(2);
        assertThat(edited.getLastJobId()).isEqualTo("job");
        assertThat(edited.getLastRunStatus()).isEqualTo(PipelineRunStatus.RUNNING);
        assertThatThrownBy(() -> revisions.pin(first)).isInstanceOf(PipelineRevisionConflictException.class);
        var api = new PipelineApiController(crud, null, null, null);
        var mvc = MockMvcBuilders.standaloneSetup(api).setControllerAdvice(new PipelineRevisionConflictHandler()).build();
        String stale = new ObjectMapper().writeValueAsString(new SavePipelineRequest(id, "stale", null, graph("stale"), 1L));
        mvc.perform(post("/api/pipelines").contentType(MediaType.APPLICATION_JSON).content(stale))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.message").value(messages.get("pipeline.error.revisionConflict")));
        assertThat(pipelines.findById(id).orElseThrow().getName()).isEqualTo(first.getName());
        assertThat(revisions.read(id, 1)).isEqualTo(first.getDefinitionJson());
        assertThat(revisions.read(id, 2)).isEqualTo(edited.getDefinitionJson());
        assertThatThrownBy(() -> revisions.read(id, 3)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void deleteLosesItsAuthorityWhenAnotherSaveCommitsDuringTheRemoteCheck() {
        Pipeline initial = create();
        Long id = initial.getId();
        doAnswer(call -> {
            crud.save(new SavePipelineRequest(id, initial.getName(), null, graph("newer"), 1L));
            return null;
        }).when(snapshots).reconcileTerminal(id);
        assertThatThrownBy(() -> crud.delete(id)).isInstanceOf(PipelineRevisionConflictException.class);
        assertThat(pipelines.findById(id).orElseThrow().getEditRevision()).isEqualTo(2);
    }

    @Test
    void oneKnownBaseCanAdvanceOnlyOnce() throws Exception {
        race(create());
    }

    @Test
    void appendFailureRollsBackBothGraphAndRevisionAndReplayedCiphertextFailsClosed() {
        Pipeline first = create();
        Long id = first.getId();
        String encrypted = jdbc.queryForObject("select encrypted_definition from pipeline_revisions where pipeline_id = ?",
                String.class, id);
        assertThat(encrypted).startsWith("v1:").doesNotContain("sensitive-fixture");
        jdbc.update("insert into pipeline_revisions(pipeline_id, revision, encrypted_definition) values (?, 2, ?)",
                id, encrypted);
        assertThatThrownBy(() -> crud.save(new SavePipelineRequest(id, "second", null, graph("second"), 1L)))
                .isInstanceOf(DataIntegrityViolationException.class);
        Pipeline current = pipelines.findById(id).orElseThrow();
        assertThat(current.getEditRevision()).isOne();
        assertThat(current.getDefinitionJson()).isEqualTo(first.getDefinitionJson());
        assertThatThrownBy(() -> revisions.read(id, 2)).isInstanceOf(IllegalStateException.class);
        Pipeline other = create();
        jdbc.update("update pipeline_revisions set encrypted_definition = ? where pipeline_id = ?", encrypted, other.getId());
        assertThatThrownBy(() -> revisions.pin(other)).isInstanceOf(IllegalStateException.class);
    }
}

@Import({PipelineRunClaimService.class, PipelineRevisionService.class, PipelineCrudService.class, PipelineDefinitionService.class,
        PipelineDefinitionValidator.class, PipelineDefinitionNormalizer.class, FlinkCredentialStore.class,
        ObjectMapper.class, UiMessageService.class})
abstract class PipelineRevisionFixture {
    @Autowired PipelineRevisionService revisions;
    @Autowired PipelineCrudService crud;
    @Autowired PipelineRepository pipelines;
    @Autowired JdbcTemplate jdbc;
    @Autowired UiMessageService messages;
    @MockBean PipelineRuntimeStateSupport runtime;
    @MockBean PipelineExecutionSnapshots snapshots;

    @DynamicPropertySource
    static void key(DynamicPropertyRegistry properties) {
        properties.add("STREAMCRAFT_FLINK_CREDENTIAL_KEY", () -> Base64.getEncoder().encodeToString(new byte[32]));
    }

    static String graph(String value) {
        return """
                { "nodes": [], "edges": [], "password": "%s" }
                """.formatted(value);
    }

    Pipeline create() {
        return crud.save(new SavePipelineRequest(null, UUID.randomUUID().toString(), null, graph("sensitive-fixture")));
    }

    void race(Pipeline first) throws Exception {
        Long id = first.getId();
        var start = new CyclicBarrier(2);
        var pool = Executors.newFixedThreadPool(2);
        Callable<String> save = () -> {
            String value = UUID.randomUUID().toString();
            start.await(5, TimeUnit.SECONDS);
            try {
                return crud.save(new SavePipelineRequest(id, first.getName(), value, graph(value), 1L)).getDefinitionJson();
            } catch (PipelineRevisionConflictException expected) {
                return "conflict";
            }
        };
        try {
            var a = pool.submit(save);
            var b = pool.submit(save);
            List<String> results = List.of(a.get(15, TimeUnit.SECONDS), b.get(15, TimeUnit.SECONDS));
            Pipeline current = pipelines.findById(id).orElseThrow();
            assertThat(results).containsExactlyInAnyOrder("conflict", current.getDefinitionJson());
            assertThat(current.getEditRevision()).isEqualTo(2);
            assertThat(revisions.read(id, 1)).isEqualTo(first.getDefinitionJson());
            assertThat(revisions.read(id, 2)).isEqualTo(current.getDefinitionJson());
        } finally {
            pool.shutdownNow();
        }
    }
}

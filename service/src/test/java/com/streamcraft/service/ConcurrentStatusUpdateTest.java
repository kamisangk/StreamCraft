package com.streamcraft.service;

import static org.assertj.core.api.Assertions.assertThat;

import com.streamcraft.service.pipeline.model.Pipeline;
import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import com.streamcraft.service.pipeline.persistence.PipelineRepository;
import com.streamcraft.service.runtime.client.StandaloneValidationResponse;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import com.streamcraft.service.runtime.model.RuntimeTargetStatus;
import com.streamcraft.service.runtime.persistence.FlinkRuntimeTargetRepository;
import com.streamcraft.service.runtime.service.FlinkRuntimeTargetService;
import com.streamcraft.service.runtime.service.RuntimeTargetValidationScheduler;
import com.streamcraft.service.runtime.web.SaveStandaloneRuntimeTargetRequest;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.boot.test.autoconfigure.orm.jpa.TestEntityManager;

@DataJpaTest(properties = {"spring.jpa.database-platform=org.hibernate.dialect.H2Dialect",
        "spring.flyway.enabled=false", "spring.jpa.hibernate.ddl-auto=create-drop"})
class ConcurrentStatusUpdateTest {

    @Test
    void lateCancellationCannotStopAReplacementJob(@Autowired PipelineRepository repository,
            @Autowired TestEntityManager entityManager) {
        Pipeline pipeline = new Pipeline();
        pipeline.setName("orders");
        pipeline.setDefinitionJson("{}");
        pipeline.setLastJobId("replacement");
        pipeline.setLastRunStatus(PipelineRunStatus.RUNNING);
        Long id = repository.saveAndFlush(pipeline).getId();
        entityManager.clear();

        assertThat(repository.updateRunStatus(id, "old", PipelineRunStatus.STOPPED, "late", Instant.now())).isZero();
        assertThat(repository.updateRunStatus(id, "replacement", PipelineRunStatus.STOPPED, "done", Instant.now())).isOne();
        assertThat(repository.findById(id).orElseThrow().getLastRunMessage()).isEqualTo("done");
    }

    @Test
    void delayedHealthCheckCannotOverwriteANewTarget(@Autowired FlinkRuntimeTargetRepository repository,
            @Autowired TestEntityManager entityManager) {
        var healthy = new StandaloneValidationResponse(true, "CONNECTED", "ok", "2.2", 2, 8, 4);
        var settings = new FlinkRuntimeTargetService(repository, url -> healthy);
        settings.saveStandalone(new SaveStandaloneRuntimeTargetRequest("http://old"));
        entityManager.flush();
        var checker = new FlinkRuntimeTargetService(repository, url -> {
            assertThat(url).isEqualTo("http://old");
            entityManager.clear();
            settings.saveStandalone(new SaveStandaloneRuntimeTargetRequest("http://new"));
            entityManager.flush();
            throw new IllegalStateException("old endpoint offline");
        });

        new RuntimeTargetValidationScheduler(checker).revalidateTarget();
        entityManager.flush();
        entityManager.clear();
        FlinkRuntimeTarget current = settings.requireTarget();
        assertThat(current.getJobManagerUrl()).isEqualTo("http://new");
        assertThat(current.getStatus()).isEqualTo(RuntimeTargetStatus.CONNECTED);
        assertThat(current.getTotalSlots()).isEqualTo(8);

        var unavailable = new FlinkRuntimeTargetService(repository, url -> null);
        new RuntimeTargetValidationScheduler(unavailable).revalidateTarget();
        entityManager.flush();
        entityManager.clear();
        assertThat(settings.requireTarget().getStatus()).isEqualTo(RuntimeTargetStatus.UNREACHABLE);
        assertThat(settings.requireTarget().getTotalSlots()).isNull();
    }
}

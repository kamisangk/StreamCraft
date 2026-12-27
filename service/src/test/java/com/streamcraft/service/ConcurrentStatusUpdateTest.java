package com.streamcraft.service;

import static org.assertj.core.api.Assertions.assertThat;

import com.streamcraft.service.pipeline.model.Pipeline;
import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import com.streamcraft.service.pipeline.persistence.PipelineRepository;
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
}

package com.streamcraft.service.pipeline.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.streamcraft.service.pipeline.model.Pipeline;
import com.streamcraft.service.pipeline.web.SavePipelineRequest;
import java.nio.file.Files;
import java.sql.DriverManager;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Transactional(propagation = Propagation.NOT_SUPPORTED)
@DataJpaTest(properties = "spring.datasource.hikari.maximum-pool-size=3", showSql = false)
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
class PipelineRevisionUpgradeTests extends PipelineRevisionFixture {
    @DynamicPropertySource
    static void upgrade(DynamicPropertyRegistry properties) throws Exception {
        var db = Files.createTempFile("pipeline-upgrade-", ".db");
        db.toFile().deleteOnExit();
        String url = "jdbc:sqlite:" + db;
        Flyway.configure().dataSource(url, null, null).target("1").load().migrate();
        try (var connection = DriverManager.getConnection(url); var sql = connection.createStatement()) {
            // Use Hibernate's pre-Flyway primary key shape to exercise rowid reuse after deletion.
            String schema;
            try (var row = sql.executeQuery("select sql from sqlite_master where name = 'pipelines'")) {
                row.next();
                schema = row.getString(1).replace(" autoincrement", "");
            }
            sql.execute("drop table pipelines");
            sql.execute(schema);
            sql.execute("""
                    insert into pipelines(id, name, definition_json, created_at, updated_at) values
                        (3, 'existing', '{ "nodes": [], "edges": [] }', 1234567890000, 1234567890000),
                        (7, 'retired', '{ "nodes": [], "edges": [] }', 1234567890000, 1234567890000)
                    """);
        }
        Flyway.configure().dataSource(url, null, null).target("5").load().migrate();
        try (var connection = DriverManager.getConnection(url); var sql = connection.createStatement()) {
            sql.execute("""
                    insert into pipeline_run_claims(pipeline_id, job_id, owner_token, status, claimed_at, updated_at, version)
                    values (3, 'legacy-job', 'owner', 'SUBMITTING', 1234567890000, 1234567890000, 9)
                    """);
        }
        properties.add("spring.datasource.url", () -> url);
    }

    @Test
    void h2UpgradeKeepsTheExistingJobWithoutCreatingExecutionEvidence() {
        String url = "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1";
        var source = new DriverManagerDataSource(url, "sa", "");
        Flyway.configure().dataSource(source).target("5").load().migrate();
        var db = new JdbcTemplate(source);
        db.update("""
                insert into pipelines(name, definition_json, created_at, updated_at, last_job_id, last_run_status)
                values ('existing', '{}', current_timestamp, current_timestamp, 'job', 'RUNNING')
                """);
        db.update("""
                insert into pipeline_run_claims(pipeline_id, job_id, owner_token, status, claimed_at, updated_at, version)
                values (1, 'job', 'owner', 'RUNNING', current_timestamp, current_timestamp, 7)
                """);
        Flyway.configure().dataSource(source).load().migrate();
        assertThat(db.queryForObject("""
                select count(*) from pipelines p join pipeline_run_claims c on p.id = c.pipeline_id
                where p.edit_revision = 0 and p.last_job_id = c.job_id and c.status = 'RUNNING' and c.version = 7
                """, Integer.class)).isOne();
        assertThat(db.queryForObject("select count(*) from pipeline_revisions", Integer.class)).isZero();
        assertThat(db.queryForObject("select count(*) from pipeline_executions", Integer.class)).isZero();
    }

    @Test
    void upgradePreservesActiveClaimAndOnlyPinsTheLegacyHeadOnNewAcceptance() {
        Pipeline existing = pipelines.findById(3L).orElseThrow();
        assertThat(existing.getEditRevision()).isZero();
        assertThat(existing.getDefinitionJson()).isEqualTo("{ \"nodes\": [], \"edges\": [] }");
        assertThat(jdbc.queryForObject("select count(*) from pipeline_run_claims where pipeline_id = 3 "
                + "and job_id = 'legacy-job' and status = 'SUBMITTING' and owner_token = 'owner' and version = 9",
                Integer.class)).isOne();
        assertThatThrownBy(() -> crud.delete(3L)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> revisions.read(3L, 0)).isInstanceOf(IllegalStateException.class);
        assertThat(revisions.pin(existing)).isZero();
        assertThat(revisions.pin(existing)).isZero();
        Pipeline edited = crud.save(new SavePipelineRequest(3L, existing.getName(), null, graph("changed"), 0L));
        assertThat(edited.getEditRevision()).isOne();
        assertThat(revisions.read(3L, 0)).isEqualTo("{\"nodes\":[],\"edges\":[]}");
        assertThat(revisions.read(3L, 1)).isEqualTo(edited.getDefinitionJson());
    }

    @Test
    void retiredIdsAndEncryptedRevisionsSurviveDeleteAndConcurrentSaves() throws Exception {
        crud.delete(7L);
        Pipeline first = create();
        assertThat(first.getId()).isGreaterThan(7L);
        race(first);
        crud.delete(first.getId());
        assertThat(revisions.read(first.getId(), 1)).isEqualTo(first.getDefinitionJson());
        Pipeline replacement = create();
        assertThat(replacement.getId()).isGreaterThan(first.getId());
    }
}

package com.streamcraft.service.pipeline.service;

import com.streamcraft.service.config.UiMessageService;
import com.streamcraft.service.pipeline.model.Pipeline;
import com.streamcraft.service.runtime.service.FlinkCredentialStore;
import java.util.Optional;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Owns encrypted snapshots. Execution authorization is checked before materialization. */
@Service
public class PipelineRevisionService {
    private final JdbcTemplate jdbc;
    private final PipelineDefinitionNormalizer normalizer;
    private final FlinkCredentialStore credentials;
    private final UiMessageService messages;
    private final boolean sqlite;

    public PipelineRevisionService(JdbcTemplate jdbc, PipelineDefinitionNormalizer normalizer,
            FlinkCredentialStore credentials, UiMessageService messages) {
        this.jdbc = jdbc;
        this.normalizer = normalizer;
        this.credentials = credentials;
        this.messages = messages;
        this.sqlite = jdbc.execute((ConnectionCallback<Boolean>) connection ->
                connection.getMetaData().getDatabaseProductName().equalsIgnoreCase("SQLite"));
    }

    // Preserve IDs even on SQLite databases originally created without AUTOINCREMENT.
    Optional<Long> createSqliteHead(Pipeline pipeline) {
        if (!sqlite) return Optional.empty();
        Long id = jdbc.queryForObject("""
                update pipeline_identity set last_id = max(last_id, coalesce((select max(id) from pipelines), 0)) + 1
                returning last_id
                """, Long.class);
        long now = System.currentTimeMillis();
        jdbc.update("""
                insert into pipelines(id, name, description, definition_json, edit_revision, created_at, updated_at)
                values (?, ?, ?, ?, ?, ?, ?)
                """, id, pipeline.getName(), pipeline.getDescription(), pipeline.getDefinitionJson(),
                pipeline.getEditRevision(), now, now);
        return Optional.of(id);
    }

    @Transactional(propagation = org.springframework.transaction.annotation.Propagation.MANDATORY)
    public void recordPublication(Pipeline pipeline) {
        append(pipeline);
    }

    void append(Pipeline pipeline) {
        append(pipeline.getId(), pipeline.getEditRevision(), pipeline.getDefinitionJson());
    }

    private void append(long id, long revision, String normalized) {
        String encrypted = credentials.encryptPipelineRevision(id, revision, normalized);
        jdbc.update("insert into pipeline_revisions(pipeline_id, revision, encrypted_definition) values (?, ?, ?)",
                id, revision, encrypted);
    }

    // Acquire the same write lock as save. SQLite does not support SELECT FOR UPDATE.
    void lock(Pipeline pipeline) {
        int matched = jdbc.update("""
                update pipelines set edit_revision = edit_revision where id = ? and edit_revision = ?
                and (last_job_id = ? or (last_job_id is null and ? is null))
                """, pipeline.getId(), pipeline.getEditRevision(), pipeline.getLastJobId(), pipeline.getLastJobId());
        if (matched != 1) throw new PipelineRevisionConflictException(messages);
    }

    @Transactional
    public long pin(Pipeline pipeline) {
        lock(pipeline);
        Long id = pipeline.getId();
        long revision = pipeline.getEditRevision();
        String current = jdbc.queryForObject("select definition_json from pipelines where id = ?", String.class, id);
        if (!pipeline.getDefinitionJson().equals(current)) throw new PipelineRevisionConflictException(messages);
        String normalized = normalizer.normalize(current);
        Optional<String> stored = encrypted(id, revision);
        if (revision == 0 && stored.isEmpty()) {
            // No revision was inferred for pre-migration jobs. Only a new acceptance can pin this head.
            append(id, revision, normalized);
        } else if (!normalized.equals(open(id, revision, stored))) {
            throw new PipelineRevisionConflictException(messages);
        }
        return revision;
    }

    public String read(Long pipelineId, long revision) {
        return open(pipelineId, revision, encrypted(pipelineId, revision));
    }

    private Optional<String> encrypted(Long pipelineId, long revision) {
        return jdbc.query("select encrypted_definition from pipeline_revisions where pipeline_id = ? and revision = ?",
                (rs, index) -> rs.getString(1), pipelineId, revision).stream().findFirst();
    }

    private String open(Long pipelineId, long revision, Optional<String> stored) {
        try {
            return credentials.decryptPipelineRevision(pipelineId, revision, stored.orElseThrow(IllegalArgumentException::new));
        } catch (IllegalArgumentException ex) {
            throw new IllegalStateException(messages.get("pipeline.error.snapshotUnavailable"));
        }
    }
}

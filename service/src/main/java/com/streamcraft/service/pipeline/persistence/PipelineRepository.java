package com.streamcraft.service.pipeline.persistence;

import com.streamcraft.service.pipeline.model.Pipeline;
import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.transaction.annotation.Transactional;

public interface PipelineRepository extends JpaRepository<Pipeline, Long> {

    interface StoredJob {
        Long getId();
        String getLastJobId();
        PipelineRunStatus getLastRunStatus();
    }

    interface StoredCount {
        PipelineRunStatus getRunStatus();
        long getTotal();
        long getWithJobId();
    }

    @Query("select p.editRevision from Pipeline p where p.id = :id")
    Optional<Long> findEditRevision(Long id);

    Optional<StoredJob> findStoredJobById(Long id);

    List<StoredJob> findTop2ByNameIgnoreCase(String name);

    @Query("select p.lastRunStatus as runStatus, count(p) as total, "
            + "count(nullif(trim(p.lastJobId), '')) as withJobId from Pipeline p group by p.lastRunStatus")
    List<StoredCount> countStoredStatuses();

    @Transactional
    @Modifying
    @Query("""
            update Pipeline p set p.lastRunStatus = :status, p.lastRunMessage = :message, p.updatedAt = :now
            where p.id = :id and p.lastJobId = :jobId and p.lastRunStatus = 'RUNNING'
            """)
    int updateRunStatus(Long id, String jobId, PipelineRunStatus status, String message, Instant now);

    // The first SQL statement on an edit must be a write, including on SQLite.
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            update Pipeline p set p.name = :name, p.description = :description, p.definitionJson = :definition,
                p.editRevision = p.editRevision + 1, p.updatedAt = :now
            where p.id = :id and (:baseRevision is null or p.editRevision = :baseRevision)
            """)
    int updateDefinition(Long id, Long baseRevision, String name, String description, String definition, Instant now);

    List<Pipeline> findAllByOrderByUpdatedAtDesc();

    List<Pipeline> findByLastRunStatus(PipelineRunStatus lastRunStatus);
}

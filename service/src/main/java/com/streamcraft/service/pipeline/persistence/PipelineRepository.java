package com.streamcraft.service.pipeline.persistence;

import com.streamcraft.service.pipeline.model.Pipeline;
import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import java.time.Instant;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.transaction.annotation.Transactional;

public interface PipelineRepository extends JpaRepository<Pipeline, Long> {

    @Transactional
    @Modifying
    @Query("""
            update Pipeline p set p.lastRunStatus = :status, p.lastRunMessage = :message, p.updatedAt = :now
            where p.id = :id and p.lastJobId = :jobId and p.lastRunStatus = 'RUNNING'
            """)
    int updateRunStatus(Long id, String jobId, PipelineRunStatus status, String message, Instant now);

    List<Pipeline> findAllByOrderByUpdatedAtDesc();

    List<Pipeline> findByLastRunStatus(PipelineRunStatus lastRunStatus);
}

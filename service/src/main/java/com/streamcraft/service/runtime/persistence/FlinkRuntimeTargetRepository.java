package com.streamcraft.service.runtime.persistence;

import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

public interface FlinkRuntimeTargetRepository extends JpaRepository<FlinkRuntimeTarget, Long> {

    @Transactional
    @Modifying
    @Query("""
            update FlinkRuntimeTarget t set t.status = :#{#snapshot.status},
                t.statusMessage = :#{#snapshot.statusMessage}, t.flinkVersion = :#{#snapshot.flinkVersion},
                t.taskManagerCount = :#{#snapshot.taskManagerCount}, t.totalSlots = :#{#snapshot.totalSlots},
                t.availableSlots = :#{#snapshot.availableSlots}, t.lastValidatedAt = :#{#snapshot.lastValidatedAt},
                t.updatedAt = :#{#snapshot.lastValidatedAt}
            where t.id = :#{#snapshot.id} and t.jobManagerUrl = :#{#snapshot.jobManagerUrl}
              and coalesce(t.connectionRevision, '') = coalesce(:#{#snapshot.connectionRevision}, '')
            """)
    int updateValidation(@Param("snapshot") FlinkRuntimeTarget snapshot);
}

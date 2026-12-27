package com.streamcraft.service.pipeline.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.service.overview.service.OverviewService;
import com.streamcraft.service.pipeline.model.Pipeline;
import com.streamcraft.service.pipeline.monitor.service.GlobalTaskMonitorService;
import com.streamcraft.service.pipeline.persistence.PipelineRepository;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import com.streamcraft.service.runtime.service.FlinkRuntimeTargetService;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class RuntimeSnapshotQueryTest {
    private final FlinkRuntimeTargetService targets = mock(FlinkRuntimeTargetService.class);
    private final PipelineRepository repository = mock(PipelineRepository.class);
    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void overviewAndMonitorReadOneCurrentTargetPerRefresh() {
        var support = new PipelineRuntimeStateSupport(null, targets, null);
        var query = new PipelineRuntimeQueryService(repository, support);
        var overview = new OverviewService(targets, query, mapper);
        var monitor = new GlobalTaskMonitorService(query, targets);
        FlinkRuntimeTarget target = new FlinkRuntimeTarget();
        target.setTotalSlots(12);
        when(targets.findTarget()).thenReturn(Optional.empty(), Optional.of(target));
        when(repository.findAllByOrderByUpdatedAtDesc()).thenReturn(List.of(new Pipeline()));

        assertThat(overview.getOverview().summary().totalRuntimeTargets()).isZero();
        verify(targets).findTarget();
        assertThat(monitor.getMonitor().summary().totalSlots()).isEqualTo(12);
        verify(targets, times(2)).findTarget();
    }
}

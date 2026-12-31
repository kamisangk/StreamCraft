package com.streamcraft.service.pipeline.service;

import static org.assertj.core.api.Assertions.assertThat;

import com.streamcraft.service.pipeline.model.NodeMetrics;
import com.streamcraft.service.pipeline.model.PipelineMetrics;
import java.util.List;
import org.junit.jupiter.api.Test;

class BoundaryMetricsTests {
    private static final String GRAPH = """
            {"nodes":[{"id":"s","type":"SOURCE"},{"id":"f","type":"TRANSFORM"},
                {"id":"a","type":"SINK"},{"id":"b","type":"SINK"}]}
            """;

    @Test
    void countsOnlyExpectedDirectionsAndSeparatesMeasurementFromDelivery() {
        var value = read(3L, 1L, 2L);
        assertThat(value).isEqualTo(new BoundaryMetrics(3L, 3L, 1, 1, 2, 2, 4, true));
        assertThat(read(3L, 3L, 3L).sinkInputRecords()).isEqualTo(6L);
        assertThat(read(0L, 0L, 0L).sourceOutputRecords()).isZero();
        var partial = read(3L, 1L, null);
        assertThat(partial).isEqualTo(new BoundaryMetrics(3L, null, 1, 1, 1, 2, 4, false));
        assertThat(BoundaryMetrics.aggregate(List.of(value, partial)))
                .isEqualTo(new BoundaryMetrics(6L, null, 2, 2, 3, 4, 8, false));
    }

    @Test
    void countsGraphWithoutMetricsAndWithholdsAmbiguousTotals() {
        assertThat(BoundaryMetrics.read(GRAPH, null).nodeCount()).isEqualTo(4);
        assertThat(BoundaryMetrics.read(null, null).nodeCount()).isNull();
        assertThat(BoundaryMetrics.read(GRAPH.replace("SOURCE", "unknown"), null).sourceCount()).isNull();
        assertThat(read(3L, 1L, Long.MAX_VALUE).sinkInputRecords()).isNull();
        assertThat(BoundaryMetrics.aggregate(List.of()).sinkInputRecords()).isNull();
    }

    @Test
    void preservesKnownGraphSizeAndRejectsStaleCountersWithoutLosingMeasuredZeros() {
        var unknown = BoundaryMetrics.read(GRAPH.replace("SOURCE", "unknown"), null);
        assertThat(BoundaryMetrics.aggregate(List.of(unknown)).nodeCount()).isEqualTo(4);
        String graph = GRAPH.replace("TRANSFORM", "SOURCE");
        var metrics = new PipelineMetrics();
        metrics.setNodeMetrics(List.of(new NodeMetrics("s", "", null, 4L), new NodeMetrics("f", "", null, 0L)));
        assertThat(BoundaryMetrics.read(graph, metrics).sourceOutputRecords()).isEqualTo(4L);
        metrics.setCollectionStatus(com.streamcraft.service.pipeline.model.RuntimeDataAvailability.UNAVAILABLE);
        assertThat(BoundaryMetrics.read(graph, metrics).sourceOutputRecords()).isNull();
    }

    private BoundaryMetrics read(Long source, Long left, Long right) {
        var metrics = new PipelineMetrics();
        String reason = "NODE_METRICS_PARTIALLY_EXPOSED";
        metrics.setNodeMetrics(List.of(NodeMetrics.partial("s", "", null, source, reason),
                new NodeMetrics("f", "", 3L, 3L), NodeMetrics.partial("a", "", left, null, reason),
                NodeMetrics.partial("b", "", right, null, reason)));
        return BoundaryMetrics.read(GRAPH, metrics);
    }
}

package com.streamcraft.service.pipeline.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.service.pipeline.client.FlinkMetricsClient;
import com.streamcraft.service.pipeline.model.Pipeline;
import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import com.streamcraft.service.pipeline.model.RuntimeDataAvailability;
import com.streamcraft.service.pipeline.persistence.PipelineRepository;
import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.RestTemplate;

class RuntimeBudgetTests {
    @Test
    void slowVertexPreservesOtherNodesAndOtherJobsWithoutRepeatingDiscovery() throws Exception {
        var vertices = new ObjectMapper().readTree("""
                [{"id":"a","name":"output-metrics-s-records"}, {"id":"b","name":"input-metrics-k-records"}]
                """);
        var rest = mock(RestTemplate.class);
        var requests = new AtomicInteger();
        var slow = new CountDownLatch(1);
        when(rest.exchange(any(URI.class), eq(HttpMethod.GET), any(HttpEntity.class), eq(String.class)))
                .thenAnswer(call -> {
                    requests.incrementAndGet();
                    URI uri = call.getArgument(0);
                    if (uri.getPath().endsWith("/1/vertices/a/metrics")) slow.await(6, TimeUnit.SECONDS);
                    String metric = uri.getPath().endsWith("/a/metrics") ? "s.output_records" : "k.input_records";
                    String value = uri.getQuery() == null ? "" : ",\"value\":\"0\"";
                    return ResponseEntity.ok("[{\"id\":\"streamcraft.node." + metric + "\"" + value + "}]");
                });
        var client = new FlinkMetricsClient(rest);
        var repository = mock(PipelineRepository.class);
        var support = mock(PipelineRuntimeStateSupport.class);
        var jobs = IntStream.rangeClosed(1, 12).mapToObj(id -> {
            var job = new Pipeline();
            job.setId((long) id);
            return job;
        }).toList();
        when(repository.findAllByOrderByUpdatedAtDesc()).thenReturn(jobs);
        when(support.buildRuntimeSnapshot(any(), any())).thenAnswer(call -> {
            Pipeline row = call.getArgument(0);
            String id = row.getId().toString();
            var job = new FlinkMetricsClient.JobDetails("http://flink/jobs/" + id, id, PipelineRunStatus.RUNNING, 0, vertices);
            return new PipelineRuntimeSnapshot(row, client.getJobMetrics(job, List.of("s", "k"), Map.of()));
        });
        var query = new PipelineRuntimeQueryService(repository, support);
        long start = System.nanoTime();
        var result = query.listRuntimeSnapshots(null);
        long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        System.out.printf("12 jobs, 24 vertices, one delayed discovery, %d requests in %d ms%n", requests.get(), elapsed);
        assertThat(elapsed).isLessThan(3300);
        assertThat(requests).hasValue(47);
        assertThat(result).extracting(PipelineRuntimeSnapshot::pipeline).containsExactlyElementsOf(jobs);
        var first = result.get(0);
        assertThat(first.metricsCollectionStatus()).isEqualTo(RuntimeDataAvailability.PARTIAL);
        assertThat(first.metrics().getNodeMetrics().get(0).getOutputRecords()).isNull();
        assertThat(first.metrics().getNodeMetrics().get(1).getInputRecords()).isZero();
        assertThat(result.subList(1, 12)).allSatisfy(snapshot -> assertThat(snapshot.totalOutputRecords()).isZero());
        slow.countDown();
        assertThat(query.listRuntimeSnapshots(null)).allSatisfy(snapshot -> assertThat(snapshot.totalOutputRecords()).isZero());
        assertThat(requests).hasValue(95);
        assertThat(first.metrics().getNodeMetrics().get(0).getOutputRecords()).isNull();
    }
}

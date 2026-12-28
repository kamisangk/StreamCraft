package com.streamcraft.service.pipeline.client;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.service.flink.client.FlinkConnection;
import com.streamcraft.service.pipeline.model.NodeMetrics;
import com.streamcraft.service.pipeline.model.PipelineMetrics;
import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import com.streamcraft.service.pipeline.model.RuntimeDataAvailability;
import com.streamcraft.service.runtime.model.FlinkAuthType;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import com.streamcraft.service.runtime.service.FlinkConnections;
import java.net.URI;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.util.UriComponentsBuilder;

public class FlinkMetricsClient {

    private static final Pattern COLLECTOR = Pattern.compile("(?:^|[\\s,(])(?:input-|output-)?metrics-([^\\s,()]+)");
    private static final Pattern COUNTER = Pattern.compile("(?:^|\\.)streamcraft\\.node\\.(.+)\\.(input|output)_records$");

    private final RestTemplate restTemplate;
    private final FlinkConnections connections;
    private final ObjectMapper objectMapper;

    public FlinkMetricsClient(RestTemplate restTemplate) {
        this(restTemplate, null);
    }

    public FlinkMetricsClient(RestTemplate restTemplate, FlinkConnections connections) {
        this.connections = connections;
        this.restTemplate = restTemplate;
        this.objectMapper = new ObjectMapper();
    }

    public record JobDetails(String jobUrl, String jobId, PipelineRunStatus status, long startTime, JsonNode vertices,
            @JsonIgnore FlinkRuntimeTarget target) {
        public JobDetails {
            if (target != null && !jobUrl.equals(FlinkMetricsClient.jobUrl(target.getJobManagerUrl(), jobId))) {
                throw new IllegalArgumentException("Job URL does not match the Flink target.");
            }
        }

        public JobDetails(String jobUrl, String jobId, PipelineRunStatus status, long startTime, JsonNode vertices) {
            this(jobUrl, jobId, status, startTime, vertices, null);
        }
    }

    private FlinkConnection request(FlinkRuntimeTarget target) {
        if (target == null || target.getAuthType() == FlinkAuthType.NONE && !target.isCustomCa() && !target.isMtls()) {
            return FlinkConnection.plain(Map.of());
        }
        return connections.resolve(target);
    }

    public JobDetails getJobDetails(String flinkRestUrl, String jobId) {
        return getJobDetails(flinkRestUrl, jobId, null);
    }

    public JobDetails getJobDetails(FlinkRuntimeTarget target, String jobId) {
        return getJobDetails(target.getJobManagerUrl(), jobId, target);
    }

    private static String jobUrl(String flinkRestUrl, String jobId) {
        String baseUrl = flinkRestUrl.endsWith("/") ? flinkRestUrl.substring(0, flinkRestUrl.length() - 1) : flinkRestUrl;
        return baseUrl + "/jobs/" + jobId;
    }

    private JobDetails getJobDetails(String flinkRestUrl, String jobId, FlinkRuntimeTarget target) {
        String jobUrl = jobUrl(flinkRestUrl, jobId);
        try {
            JsonNode job = get(URI.create(jobUrl), request(target));
            return new JobDetails(jobUrl, jobId, mapFlinkStateToRunStatus(job.path("state").asText()),
                    job.path("start-time").asLong(), job.path("vertices"), target);
        } catch (HttpClientErrorException exception) {
            throw exception;
        } catch (Exception exception) {
            throw new RuntimeException("Failed to fetch Flink job status.");
        }
    }

    public PipelineRunStatus getJobStatus(String flinkRestUrl, String jobId) {
        return getJobDetails(flinkRestUrl, jobId).status();
    }

    public PipelineMetrics getJobMetrics(String flinkRestUrl, String jobId, List<String> nodeIds, Map<String, String> nodeNames) {
        return getJobMetrics(getJobDetails(flinkRestUrl, jobId), nodeIds, nodeNames);
    }

    public PipelineMetrics getJobMetrics(JobDetails job, List<String> nodeIds, Map<String, String> nodeNames) {
        PipelineMetrics metrics = new PipelineMetrics();
        metrics.setJobId(job.jobId());
        metrics.setStatus(job.status());
        try {
            long startTime = job.startTime();
            if (startTime > 0) {
                metrics.setStartTime(Instant.ofEpochMilli(startTime));
                metrics.setDuration(System.currentTimeMillis() - startTime);
            }

            Map<String, NodeCounters> counters = new HashMap<>();
            for (String nodeId : nodeIds) {
                counters.put(nodeId, new NodeCounters());
            }
            FlinkConnection request = request(job.target());
            String verticesUrl = job.jobUrl() + "/vertices/";
            for (JsonNode vertex : job.vertices()) {
                readVertex(verticesUrl + vertex.path("id").asText() + "/metrics", vertex.path("name").asText(), counters, request);
            }
            List<NodeMetrics> nodeMetricsList = new ArrayList<>();
            for (String nodeId : nodeIds) {
                nodeMetricsList.add(counters.get(nodeId).result(nodeId, nodeNames.get(nodeId)));
            }

            metrics.setNodeMetrics(nodeMetricsList);
            int unavailableNodeCount = (int) nodeMetricsList.stream()
                    .filter(nodeMetrics -> nodeMetrics.getCollectionStatus() != RuntimeDataAvailability.AVAILABLE)
                    .count();
            metrics.setUnavailableNodeCount(unavailableNodeCount);
            if (nodeMetricsList.isEmpty()) {
                metrics.setCollectionStatus(RuntimeDataAvailability.NO_DATA);
                metrics.setUnavailableReason("NODE_METRICS_NOT_REQUESTED");
            } else if (unavailableNodeCount == 0) {
                metrics.setCollectionStatus(RuntimeDataAvailability.AVAILABLE);
                metrics.setUnavailableReason(null);
            } else if (unavailableNodeCount == nodeMetricsList.size()) {
                boolean hasQueryFailure = nodeMetricsList.stream()
                        .anyMatch(nodeMetrics -> nodeMetrics.getCollectionStatus() == RuntimeDataAvailability.UNAVAILABLE);
                boolean hasPartialData = nodeMetricsList.stream()
                        .anyMatch(nodeMetrics -> nodeMetrics.getCollectionStatus() == RuntimeDataAvailability.PARTIAL);
                if (hasQueryFailure) {
                    metrics.setCollectionStatus(RuntimeDataAvailability.UNAVAILABLE);
                    metrics.setUnavailableReason("NODE_METRICS_UNAVAILABLE");
                } else if (hasPartialData) {
                    metrics.setCollectionStatus(RuntimeDataAvailability.PARTIAL);
                    metrics.setUnavailableReason("NODE_METRICS_NOT_COMPLETE");
                } else {
                    metrics.setCollectionStatus(RuntimeDataAvailability.NO_DATA);
                    metrics.setUnavailableReason("NODE_METRICS_NOT_FOUND");
                }
            } else if (unavailableNodeCount > 0) {
                metrics.setCollectionStatus(RuntimeDataAvailability.PARTIAL);
                metrics.setUnavailableReason("NODE_METRICS_PARTIALLY_UNAVAILABLE");
            }
        } catch (Exception exception) {
            throw new RuntimeException("Failed to fetch Flink metrics: " + exception.getMessage(), exception);
        }

        return metrics;
    }

    private JsonNode get(URI uri, FlinkConnection request) throws java.io.IOException {
        String body = request.execute(headers -> request.client(restTemplate).exchange(uri, HttpMethod.GET,
                new HttpEntity<>(FlinkConnection.httpHeaders(headers)), String.class).getBody());
        return objectMapper.readTree(body);
    }

    private void readVertex(String url, String name, Map<String, NodeCounters> counters, FlinkConnection request) {
        // Collector names carry port suffixes. Only the metric ID gives the exact node ID.
        Set<NodeCounters> owners = new HashSet<>();
        Matcher collector = COLLECTOR.matcher(name);
        while (collector.find()) {
            String key = collector.group(1);
            while (!counters.containsKey(key) && key.contains("-")) {
                key = key.substring(0, key.lastIndexOf('-'));
            }
            NodeCounters owner = counters.get(key);
            if (owner != null) {
                owner.found = true;
                owners.add(owner);
            }
        }
        if (owners.isEmpty()) {
            return;
        }

        Map<NodeCounters, List<String>> byNode = new HashMap<>();
        Set<String> requested = new LinkedHashSet<>();
        Map<String, JsonNode> values = new HashMap<>();
        try {
            for (JsonNode metric : get(URI.create(url), request)) {
                String id = metric.path("id").asText();
                Matcher counter = COUNTER.matcher(id);
                if (!counter.find()) {
                    continue;
                }
                NodeCounters owner = counters.get(counter.group(1));
                if (owner != null && requested.add(id)) {
                    owner.found = true;
                    owners.add(owner);
                    byNode.computeIfAbsent(owner, ignored -> new ArrayList<>()).add(id);
                }
            }
            if (requested.isEmpty()) {
                return;
            }
            var uri = UriComponentsBuilder.fromHttpUrl(url)
                    .queryParam("get", String.join(",", requested)).build().encode().toUri();
            for (JsonNode metric : get(uri, request)) {
                values.put(metric.path("id").asText(), metric.path("value"));
            }
        } catch (Exception exception) {
            owners.forEach(owner -> owner.failed = true);
            return;
        }
        byNode.forEach((owner, ids) -> owner.addVertex(ids, values));
    }

    private static final class NodeCounters {
        private boolean found;
        private boolean failed;
        private Long input;
        private Long output;

        private void addVertex(List<String> ids, Map<String, JsonNode> values) {
            Long nextInput = input;
            Long nextOutput = output;
            try {
                for (String id : ids) {
                    JsonNode value = values.get(id);
                    long count = Long.parseLong(value == null ? null : value.asText());
                    if (id.endsWith(".input_records")) {
                        nextInput = Math.addExact(nextInput == null ? 0L : nextInput, count);
                    } else {
                        nextOutput = Math.addExact(nextOutput == null ? 0L : nextOutput, count);
                    }
                }
                input = nextInput;
                output = nextOutput;
            } catch (NumberFormatException | ArithmeticException exception) {
                failed = true;
            }
        }

        private NodeMetrics result(String id, String name) {
            if (input == null && output == null) {
                if (failed) {
                    return NodeMetrics.unavailable(id, name, "NODE_METRICS_QUERY_FAILED");
                }
                return NodeMetrics.noData(id, name, found ? "NODE_METRICS_NOT_EXPOSED" : "NODE_VERTEX_NOT_FOUND");
            }
            if (failed || input == null || output == null) {
                return NodeMetrics.partial(id, name, input, output,
                        failed ? "NODE_METRICS_QUERY_FAILED" : "NODE_METRICS_PARTIALLY_EXPOSED");
            }
            return new NodeMetrics(id, name, input, output);
        }
    }

    private PipelineRunStatus mapFlinkStateToRunStatus(String flinkState) {
        return switch (flinkState.toUpperCase()) {
            case "RUNNING" -> PipelineRunStatus.RUNNING;
            case "FAILED" -> PipelineRunStatus.FAILED;
            case "CANCELED", "FINISHED" -> PipelineRunStatus.STOPPED;
            default -> PipelineRunStatus.RUNNING;
        };
    }
}

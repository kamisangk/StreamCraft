package com.streamcraft.service.pipeline.client;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.databind.DeserializationFeature;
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
        this.objectMapper = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS,
                DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY);
    }

    public record JobDetails(String jobUrl, String jobId, PipelineRunStatus status, long startTime, JsonNode vertices,
            @JsonIgnore FlinkRuntimeTarget target, String rawState, Instant sampledAt, Long durationMs) {
        public JobDetails {
            if (target != null && !jobUrl.equals(FlinkMetricsClient.jobUrl(target.getJobManagerUrl(), jobId))) {
                throw new IllegalArgumentException("Job URL does not match the Flink target.");
            }
        }

        public JobDetails(String jobUrl, String jobId, PipelineRunStatus status, long startTime, JsonNode vertices,
                FlinkRuntimeTarget target) {
            this(jobUrl, jobId, status, startTime, vertices, target,
                    status == null ? null : status.name(), Instant.now(), null);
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
            String state = validatedState(job, jobId);
            if (state == null) throw new InvalidJobResponseException();
            Long start = nonNegative(job.path("start-time"));
            return new JobDetails(jobUrl, jobId, mapFlinkStateToRunStatus(state), start == null ? 0 : start,
                    job.path("vertices"), target, state, Instant.now(), duration(job));
        } catch (java.io.IOException exception) {
            throw new InvalidJobResponseException();
        } catch (HttpClientErrorException | InvalidJobResponseException exception) {
            throw exception;
        } catch (Exception exception) {
            throw new RuntimeException("Failed to fetch Flink job status.");
        }
    }

    public static final class InvalidJobResponseException extends RuntimeException {
        private InvalidJobResponseException() {
            super("Invalid Flink job response.");
        }
    }

    private static String validatedState(JsonNode job, String jobId) {
        if (job == null || jobId == null || jobId.isBlank()
                || !jobId.equalsIgnoreCase(job.path("jid").textValue())) return null;
        String state = job.path("state").textValue();
        return state != null && JOB_STATES.contains(state) ? state : null;
    }

    private static Long duration(JsonNode job) {
        Long duration = nonNegative(job.path("duration"));
        if (duration != null) return duration;
        Long start = nonNegative(job.path("start-time"));
        Long end = nonNegative(job.path("end-time"));
        return start != null && start > 0 && end != null && end >= start ? end - start : null;
    }

    private static final int MAX_JOB_BYTES = 1024 * 1024;
    private static final Set<String> JOB_STATES = Set.of("INITIALIZING", "CREATED", "RUNNING", "FAILING",
            "FAILED", "CANCELLING", "CANCELED", "FINISHED", "RESTARTING", "SUSPENDED", "RECONCILING");

    public record JobObservation(String reason, String rawState, PipelineRunStatus status,
            Long durationMs, Long runningTasks, Long totalTasks) {
        private static JobObservation missing(String reason) {
            return new JobObservation(reason, "UNKNOWN", null, null, null, null);
        }
    }

    /** One bounded job detail lookup. Never follow vertex IDs or infer tasks from the current definition. */
    public JobObservation observeJob(FlinkRuntimeTarget target, String jobId) {
        if (jobId == null || jobId.isBlank()) return JobObservation.missing("MISSING_JOB_ID");
        if (!jobId.matches("[0-9a-fA-F]{32}")) return JobObservation.missing("INVALID_JOB_ID");
        if (target == null || target.getJobManagerUrl() == null || target.getJobManagerUrl().isBlank()) {
            return JobObservation.missing("NO_TARGET");
        }
        try {
            URI uri = URI.create(jobUrl(target.getJobManagerUrl(), jobId));
            FlinkConnection connection = request(target);
            byte[] body = connection.execute(headers -> connection.client(restTemplate).execute(uri, HttpMethod.GET,
                    request -> request.getHeaders().setAll(headers),
                    response -> response.getBody().readNBytes(MAX_JOB_BYTES + 1)));
            if (body == null || body.length > MAX_JOB_BYTES) return JobObservation.missing("INVALID_RESPONSE");
            JsonNode job = objectMapper.readTree(body);
            String state = validatedState(job, jobId);
            if (state == null) {
                return JobObservation.missing("INVALID_RESPONSE");
            }
            JsonNode vertices = job.path("vertices");
            Long total = sumTasks(vertices, false);
            Long running = sumTasks(vertices, true);
            if (total != null && running != null && running > total) running = null;
            return new JobObservation("OK", state, mapFlinkStateToRunStatus(state),
                    duration(job), running, total);
        } catch (HttpClientErrorException ex) {
            return JobObservation.missing(ex.getStatusCode().value() == 404 ? "JOB_NOT_FOUND" : "UNAVAILABLE");
        } catch (java.io.IOException ex) {
            return JobObservation.missing("INVALID_RESPONSE");
        } catch (RuntimeException ex) {
            for (Throwable cause = ex; cause != null; cause = cause.getCause()) {
                if (cause instanceof java.net.http.HttpTimeoutException || cause instanceof java.net.SocketTimeoutException) {
                    return JobObservation.missing("TIMEOUT");
                }
            }
            return JobObservation.missing("UNAVAILABLE");
        }
    }

    private static Long sumTasks(JsonNode vertices, boolean running) {
        if (!vertices.isArray() || vertices.isEmpty()) return null;
        long total = 0;
        for (JsonNode vertex : vertices) {
            Long value = nonNegative(running ? vertex.path("tasks").path("RUNNING") : vertex.path("parallelism"));
            if (value == null || value > Integer.MAX_VALUE) return null;
            total += value;
        }
        return total;
    }

    private static Long nonNegative(JsonNode value) {
        return value.isIntegralNumber() && value.canConvertToLong() && value.longValue() >= 0 ? value.longValue() : null;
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
        metrics.setRuntimeState(job.rawState());
        metrics.setSampledAt(job.sampledAt());
        metrics.setDuration(job.durationMs());
        try {
            long startTime = job.startTime();
            if (startTime > 0) {
                metrics.setStartTime(Instant.ofEpochMilli(startTime));
                if (job.durationMs() == null && "RUNNING".equals(job.rawState())
                        && job.sampledAt().toEpochMilli() >= startTime) {
                    metrics.setDuration(job.sampledAt().toEpochMilli() - startTime);
                }
            }

            Map<String, NodeCounters> counters = new HashMap<>();
            for (String nodeId : nodeIds) {
                counters.put(nodeId, new NodeCounters());
            }
            FlinkConnection request = request(job.target());
            String verticesUrl = job.jobUrl() + "/vertices/";
            var vertices = new ArrayList<JsonNode>();
            job.vertices().forEach(vertices::add);
            // Readers only build updates. Apply them on this thread so late replies cannot mutate a snapshot.
            List<Runnable> updates = VERTICES.collect(vertices,
                    vertex -> readVertex(verticesUrl + vertex.path("id").asText() + "/metrics",
                            vertex.path("name").asText(), counters, request),
                    vertex -> failedVertex(owners(vertex.path("name").asText(), counters)));
            updates.forEach(Runnable::run);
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
                if (hasQueryFailure && !hasPartialData) {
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
        return body == null ? null : objectMapper.readTree(body);
    }

    private static final RuntimeBatch VERTICES = new RuntimeBatch("flink-vertex", 16, 4, 1400);

    private Set<NodeCounters> owners(String name, Map<String, NodeCounters> counters) {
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
                owners.add(owner);
            }
        }
        return owners;
    }

    private Runnable failedVertex(Set<NodeCounters> owners) {
        return () -> owners.forEach(owner -> owner.failed = true);
    }

    private Runnable readVertex(String url, String name, Map<String, NodeCounters> counters, FlinkConnection request) {
        Set<NodeCounters> owners = owners(name, counters);
        if (owners.isEmpty()) return () -> {};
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
                    owners.add(owner);
                    byNode.computeIfAbsent(owner, ignored -> new ArrayList<>()).add(id);
                }
            }
            if (Thread.currentThread().isInterrupted()) return failedVertex(owners);
            if (requested.isEmpty()) {
                return () -> owners.forEach(owner -> owner.found = true);
            }
            var uri = UriComponentsBuilder.fromHttpUrl(url)
                    .queryParam("get", String.join(",", requested)).build().encode().toUri();
            for (JsonNode metric : get(uri, request)) {
                values.put(metric.path("id").asText(), metric.path("value"));
            }
        } catch (Exception exception) {
            return failedVertex(owners);
        }
        return () -> {
            owners.forEach(owner -> owner.found = true);
            byNode.forEach((owner, ids) -> owner.addVertex(ids, values));
        };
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
                    if (count < 0) throw new NumberFormatException();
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

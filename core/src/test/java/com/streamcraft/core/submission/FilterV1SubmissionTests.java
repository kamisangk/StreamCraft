package com.streamcraft.core.submission;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.core.cli.CoreCommandLineOptions;
import com.streamcraft.core.model.PipelineDefinition;
import com.streamcraft.core.runtime.ExecutionMode;
import com.streamcraft.core.runtime.PipelineRuntime;
import com.streamcraft.core.runtime.PipelineRuntimeDependencies;
import com.streamcraft.shared.UpgradeCompatibility;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FilterV1SubmissionTests {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String GRAPH = """
            {"pipelineId":"42","nodes":[
            {"id":"s","name":"in","type":"SOURCE","operator":"KAFKA_SOURCE","config":{"bootstrapServers":"localhost:9092",
            "groupId":"orders","topics":["events"],"format":"JSON","consumeMode":"earliest"}},
            {"id":"f","name":"gate","type":"TRANSFORM","operator":"FILTER","config":{"condition":"amount >= 200","onError":"REJECT"}},
            {"id":"m","name":"db","type":"SINK","operator":"MYSQL_SINK","config":{"url":"jdbc:mysql://localhost/shop",
            "table":"orders","fields":["id","amount"],"writeMode":"INSERT"}},
            {"id":"k","name":"out","type":"SINK","operator":"KAFKA_SINK","config":{"bootstrapServers":"localhost:9092",
            "topic":"rejections","deliveryGuarantee":"AT_LEAST_ONCE","format":"JSON"}}],"edges":[
            {"id":"1","sourceNodeId":"s","sourcePortId":"records","targetNodeId":"f","targetPortId":"records"},
            {"id":"2","sourceNodeId":"f","sourcePortId":"matched","targetNodeId":"m","targetPortId":"records"},
            {"id":"3","sourceNodeId":"f","sourcePortId":"rejected","targetNodeId":"k","targetPortId":"records"}]}
            """;

    @Test
    void onlyNumericThresholdMayChange() throws Exception {
        var before = JSON.readTree(GRAPH);
        String after = GRAPH.replace("200", "250.10");
        assertTrue(UpgradeCompatibility.compatible(before, JSON.readTree(after)));
        assertNull(UpgradeCompatibility.threshold(JSON.readTree(GRAPH.replace("groupId", "missing"))));
        assertNull(UpgradeCompatibility.threshold(JSON.readTree(GRAPH.replace("topics", "missing"))));
        assertEquals("200", UpgradeCompatibility.threshold(before));
        assertFalse(UpgradeCompatibility.compatible(before, JSON.readTree(GRAPH.replace("200", "200.0"))));
        for (String mutation : List.of("events", "orders", "rejections", "earliest", "matched", "records", "REJECT",
                "AT_LEAST_ONCE", "MYSQL_SINK", "JSON", "amount", "250.10")) {
            assertFalse(UpgradeCompatibility.compatible(before, JSON.readTree(after.replace(mutation, "other"))), mutation);
        }
    }

    @Test
    void packagedProgramReceivesIdentityButOnlyOuterJobRestores(@TempDir Path dir) throws Exception {
        String location = dir.toUri().toString();
        String[] args = {"--file", "graph", "--job-id", "0".repeat(32), "--parallelism", "1",
                "--cluster-base-url", "http://localhost:8081", "--operator-identity", "filter-v1", "--restore-savepoint", location};
        var outer = CoreCommandLineOptions.parse(args);
        var nested = new RemoteSubmissionArgumentsBuilder().build(outer);
        var inner = CoreCommandLineOptions.parse(nested.toArray(String[]::new));
        assertEquals("filter-v1", inner.operatorIdentity());
        assertNull(inner.restoreSavepoint());
        JobGraph job = new JobGraph("restore");
        assertThrows(IllegalArgumentException.class, () -> FilterV1Submission.restore(job, location));
        Files.writeString(dir.resolve("_metadata"), "fixture");
        FilterV1Submission.restore(job, outer.restoreSavepoint());
        assertEquals(location, job.getSavepointRestoreSettings().getRestorePath());
        assertFalse(job.getSavepointRestoreSettings().allowNonRestoredState());
        assertThrows(IllegalArgumentException.class, () -> CoreCommandLineOptions.parse(
                new String[]{"--file", "graph", "--cluster-base-url", "http://localhost:8081", "--restore-savepoint", location}));
        args[9] = "unknown";
        assertThrows(IllegalArgumentException.class, () -> CoreCommandLineOptions.parse(args));
    }

    @Test
    void flinkGeneratesSameOperatorIdsAcrossRebuilds() throws Exception {
        assertEquals(operatorIds(GRAPH), operatorIds(GRAPH.replace("200", "250")));
    }

    private Set<String> operatorIds(String graph) throws Exception {
        var definition = JSON.readValue(graph, PipelineDefinition.class);
        try (var env = StreamExecutionEnvironment.getExecutionEnvironment()) {
            env.setParallelism(1);
            env.enableCheckpointing(1000);
            new PipelineRuntime(env, PipelineRuntimeDependencies.defaults(), false, ExecutionMode.RUN).run(definition);
            assertTrue(env.getConfig().hasAutoGeneratedUIDsEnabled());
            FilterV1Submission.identify(env, definition);
            assertFalse(env.getConfig().hasAutoGeneratedUIDsEnabled());
            var stream = env.getStreamGraph();
            var ids = new HashSet<String>();
            stream.getJobGraph().getVertices().forEach(vertex -> vertex.getOperatorIDs().forEach(
                    pair -> assertTrue(ids.add(pair.getGeneratedOperatorID().toString()))));
            assertEquals(13, ids.size());
            return ids;
        }
    }
}

package com.streamcraft.core.runtime;

import static com.streamcraft.core.runtime.RedisFixture.array;
import static com.streamcraft.core.runtime.RedisFixture.bulk;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.shared.redis.RedisSourceConfig;
import java.io.IOException;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;

class RedisSourceTest {

    @Test
    void validatesBeforeOpeningAndForcesSingleReader() {
        var json = new ObjectMapper().createObjectNode().put("host", "localhost").put("password", "private");
        var config = RedisSourceConfig.parse(json);
        assertEquals(6379, config.redis().port());
        assertEquals("*", config.keyPattern());
        assertEquals(100, config.scanCount());
        assertEquals(100, config.pipelineSize());
        assertEquals(256, RedisSourceConfig.parse(json.deepCopy().put("scanCount", 512)).pipelineSize());
        assertEquals(RedisSourceConfig.ReadMode.FULL, config.readMode());
        assertFalse(config.toString().contains("private"));
        var env = StreamExecutionEnvironment.getExecutionEnvironment().setParallelism(4);
        var node = new PipelineNode("id", "source", null, null, json);
        assertEquals(1, new RedisSourceFactory().create(env, node).getParallelism());
        for (var invalid : List.of(json.deepCopy().put("mode", "CLUSTER"), json.deepCopy().put("dataType", "LIST"),
                json.deepCopy().put("port", 65536), json.deepCopy().put("database", -1),
                json.deepCopy().put("timeoutMs", 0), json.deepCopy().put("scanCount", 0),
                json.deepCopy().put("readMode", "INCREMENTAL"), json.deepCopy().put("pollIntervalMillis", 0),
                json.deepCopy().put("pipelineSize", 4097), json.deepCopy().put("maxPolls", -1),
                json.deepCopy().put("valueField", "key"), json.deepCopy().put("keyPattern", " "))) {
            var error = assertThrows(IllegalArgumentException.class, () -> RedisSourceConfig.parse(invalid));
            assertFalse(error.getMessage().contains("private"));
        }
    }

    @Test
    void resumesUnreadKeysAndCursorAcrossEmptyPagesAndExpiry() throws Exception {
        try (var server = new RedisFixture(command -> switch (command.get(0)) {
            case "AUTH", "SELECT" -> "+OK\r\n";
            case "SCAN" -> switch (command.get(1)) {
                case "0" -> "*2\r\n" + bulk("17") + array("u:1", "u:2");
                case "17" -> "*2\r\n" + bulk("19") + array();
                case "19" -> "*2\r\n" + bulk("0") + array("u:gone", "u:3");
                default -> throw new AssertionError(command);
            };
            case "GET" -> bulk(command.get(1).equals("u:gone") ? null : "data");
            default -> throw new AssertionError(command);
        })) {
            var config = RedisSourceConfig.parse(server.config().put("keyPattern", "u:*").put("scanCount", 2)
                    .put("username", "user").put("password", "pass").put("database", 3));
            var source = new RedisSource(config);
            List<DataEntity> rows = new ArrayList<>();
            var output = output(rows);
            var codec = source.getSplitSerializer();
            var split = RedisSource.Split.INITIAL;
            for (int polls : List.of(1, 3, 1)) {
                try (var reader = source.createReader(null)) {
                    var waiting = reader.isAvailable();
                    assertFalse(waiting.isDone());
                    reader.addSplits(List.of(split));
                    assertTrue(waiting.isDone());
                    reader.notifyNoMoreSplits();
                    for (int i = 0; i < polls; i++) {
                        assertEquals(InputStatus.MORE_AVAILABLE, reader.pollNext(output));
                    }
                    var state = reader.snapshotState(1);
                    if (rows.size() == 3) {
                        assertTrue(state.isEmpty());
                        assertEquals(InputStatus.END_OF_INPUT, reader.pollNext(output));
                    } else {
                        split = codec.deserialize(codec.getVersion(), codec.serialize(state.get(0)));
                    }
                }
            }
            assertEquals(List.of("u:1", "u:2", "u:3"), rows.stream().map(DataEntity::id).toList());
            assertEquals(Map.of("key", "u:1", "value", "data"), rows.get(0).fields());
            assertTrue(server.commands().contains(List.of("AUTH", "user", "pass")));
            assertTrue(server.commands().contains(List.of("SELECT", "3")));
            var scans = server.commands().stream().filter(cmd -> cmd.get(0).equals("SCAN")).toList();
            assertEquals(List.of("0", "17", "19"), scans.stream().map(cmd -> cmd.get(1)).toList());
            assertTrue(scans.get(0).containsAll(List.of("MATCH", "u:*", "COUNT", "2")));
            assertThrows(IOException.class, () -> codec.deserialize(3, new byte[0]));
        }
    }

    @Test
    void restoresPollingDelayAndCountsFullScansAcrossCheckpoints() throws Exception {
        try (var server = new RedisFixture(command -> switch (command.get(0)) {
            case "SCAN" -> command.get(1).equals("0") ? "*2\r\n" + bulk("2") + array()
                    : "*2\r\n" + bulk("0") + array("u:1");
            case "GET" -> bulk("data");
            default -> throw new AssertionError(command);
        })) {
            var json = server.config().put("readMode", "POLLING").put("pollIntervalMillis", 60_000);
            assertEquals(Boundedness.CONTINUOUS_UNBOUNDED, new RedisSource(RedisSourceConfig.parse(json)).getBoundedness());
            var source = new RedisSource(RedisSourceConfig.parse(json.put("maxPolls", 2)));
            assertEquals(Boundedness.BOUNDED, source.getBoundedness());
            var codec = source.getSplitSerializer();
            var legacy = codec.deserialize(1, "{\"nextCursor\":\"0\",\"unreadKeys\":[]}".getBytes());
            assertEquals(RedisSource.Split.INITIAL, legacy);
            List<DataEntity> rows = new ArrayList<>();
            var output = output(rows);
            RedisSource.Split checkpoint;
            try (var reader = source.createReader(null)) {
                reader.addSplits(List.of(legacy));
                assertEquals(InputStatus.MORE_AVAILABLE, reader.pollNext(output));
                assertEquals(InputStatus.NOTHING_AVAILABLE, reader.pollNext(output));
                checkpoint = codec.deserialize(codec.getVersion(), codec.serialize(reader.snapshotState(1).get(0)));
                assertEquals(1, checkpoint.completedPolls());
                assertTrue(checkpoint.nextPollAtMillis() > System.currentTimeMillis());
            }
            try (var reader = source.createReader(null)) {
                reader.addSplits(List.of(checkpoint));
                reader.notifyNoMoreSplits();
                assertFalse(reader.isAvailable().isDone());
                assertEquals(InputStatus.NOTHING_AVAILABLE, reader.pollNext(output));
                assertEquals(List.of(checkpoint), reader.snapshotState(2));
            }
            try (var reader = source.createReader(null)) {
                reader.addSplits(List.of(new RedisSource.Split(checkpoint.nextCursor(), checkpoint.unreadKeys(),
                        checkpoint.completedPolls(), System.currentTimeMillis() + 10)));
                reader.isAvailable().get(2, TimeUnit.SECONDS);
                assertEquals(InputStatus.MORE_AVAILABLE, reader.pollNext(output));
                assertEquals(InputStatus.MORE_AVAILABLE, reader.pollNext(output));
                assertEquals(InputStatus.END_OF_INPUT, reader.pollNext(output));
                assertTrue(reader.snapshotState(3).isEmpty());
            }
            assertEquals(List.of("u:1", "u:1"), rows.stream().map(DataEntity::id).toList());
        }
    }

    @Test
    void pipelinesBoundedGroupsAndCheckpointsPrefetchedKeysInOrder() throws Exception {
        // The server withholds both replies until both GETs arrive, so sequential reads would time out.
        try (var server = new RedisFixture(command -> switch (command.get(1)) {
            case "one" -> "";
            case "two" -> bulk("a") + bulk("b");
            case "three" -> bulk("c");
            default -> throw new AssertionError(command);
        }); var reader = new RedisSourceReader(RedisSourceConfig.parse(server.config().put("pipelineSize", 2)))) {
            reader.addSplits(List.of(new RedisSource.Split(null, List.of("one", "two", "three"))));
            List<DataEntity> rows = new ArrayList<>();
            reader.pollNext(output(rows));
            assertEquals(List.of(List.of("GET", "one"), List.of("GET", "two")), server.commands());
            assertEquals(List.of("two", "three"), reader.snapshotState(1).get(0).unreadKeys());
            reader.pollNext(output(rows));
            reader.pollNext(output(rows));
            assertEquals(List.of("a", "b", "c"), rows.stream().map(row -> row.fields().get("value")).toList());
            assertEquals(3, server.commands().size());
            assertTrue(reader.snapshotState(2).isEmpty());
        }
    }

    @Test
    void hashPipelineSkipsExpiredKeysAndRetainsFailedKeys() throws Exception {
        try (var server = new RedisFixture(command -> switch (command.get(1)) {
            case "gone" -> "";
            case "bad" -> array() + "-WRONGTYPE private diagnostic\r\n";
            default -> throw new AssertionError(command);
        }); var reader = new RedisSourceReader(RedisSourceConfig.parse(server.config().put("dataType", "HASH")))) {
            reader.addSplits(List.of(new RedisSource.Split(null, List.of("gone", "bad"))));
            List<DataEntity> rows = new ArrayList<>();
            reader.pollNext(output(rows));
            var failure = assertThrows(IllegalStateException.class, () -> reader.pollNext(output(rows)));
            assertEquals("Redis read failed.", failure.getMessage());
            assertTrue(rows.isEmpty());
            assertEquals(List.of("bad"), reader.snapshotState(1).get(0).unreadKeys());
        }
    }

    @Test
    void readsHashAsMap() throws Exception {
        try (var server = new RedisFixture(command -> switch (command.get(0)) {
            case "SCAN" -> "*2\r\n" + bulk("0") + array("one");
            case "HGETALL" -> array("name", "Zoë");
            default -> throw new AssertionError(command);
        }); var reader = new RedisSourceReader(RedisSourceConfig.parse(server.config().put("dataType", "HASH")
                .put("valueField", "details")))) {
            List<DataEntity> rows = new ArrayList<>();
            reader.addSplits(List.of(RedisSource.Split.INITIAL));
            reader.pollNext(output(rows));
            assertEquals(Map.of("name", "Zoë"), rows.get(0).fields().get("details"));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void enumeratorCheckpointsOnlyUnassignedWork() throws Exception {
        var source = new RedisSource(RedisSourceConfig.parse(new ObjectMapper().createObjectNode().put("host", "localhost")));
        List<Object> assignments = new ArrayList<>();
        var context = (SplitEnumeratorContext<RedisSource.Split>) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{SplitEnumeratorContext.class}, (proxy, method, args) -> {
                    if (method.getName().equals("assignSplit")) {
                        assignments.add(args[0]);
                    }
                    return null;
                });
        var enumerator = source.createEnumerator(context);
        enumerator.addReader(0);
        var restored = source.restoreEnumerator(context, enumerator.snapshotState(1));
        restored.addReader(0);
        assertEquals(List.of(RedisSource.Split.INITIAL), assignments);
        var returned = new RedisSource.Split("7", List.of("u:8"));
        restored.addSplitsBack(List.of(returned), 0);
        assertEquals(returned, restored.snapshotState(2));
        restored.addReader(0);
        assertEquals(List.of(RedisSource.Split.INITIAL, returned), assignments);
    }

    @SuppressWarnings("unchecked")
    private static ReaderOutput<DataEntity> output(List<DataEntity> rows) {
        return (ReaderOutput<DataEntity>) Proxy.newProxyInstance(ReaderOutput.class.getClassLoader(),
                new Class<?>[]{ReaderOutput.class}, (proxy, method, args) -> {
                    if (method.getName().equals("collect")) {
                        rows.add((DataEntity) args[0]);
                    }
                    return null;
                });
    }
}

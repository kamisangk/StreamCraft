package com.streamcraft.core.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.model.PipelineNodeType;
import com.streamcraft.core.model.PipelineOperator;
import com.streamcraft.shared.mysqlcdc.MysqlCdcSourceConfigParser;
import io.debezium.relational.TableId;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.cdc.connectors.mysql.source.MySqlSource;
import org.apache.flink.cdc.connectors.mysql.source.assigners.state.BinlogPendingSplitsState;
import org.apache.flink.cdc.connectors.mysql.source.offset.BinlogOffset;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlBinlogSplit;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSnapshotSplit;
import org.apache.flink.cdc.connectors.mysql.table.StartupOptions;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.InstantiationUtil;
import org.junit.jupiter.api.Test;

class MysqlCdcSourceFactoryTestCase {
    private final ObjectNode config = new ObjectMapper().createObjectNode()
            .put("hostname", "localhost").put("username", "cdc").put("password", " secret ")
            .put("database", "sales").put("table", "order$items").put("serverId", "5401-5402");

    @Test
    void appliesLiteralFiltersAndPerReaderSettings() {
        config.put("serverTimeZone", "Asia/Shanghai").put("splitSize", 500).put("fetchSize", 128);
        var actual = source().getConfigFactory().createConfig(1);
        assertEquals(3306, actual.getPort());
        assertEquals(" secret ", actual.getPassword());
        assertTrue(actual.getDatabaseFilter().test("sales"));
        assertTrue(actual.getTableFilter().test(new TableId("sales", null, "order$items")));
        assertFalse(actual.getTableFilter().test(new TableId("sales", null, "orders")));
        assertEquals("5402", actual.getDbzProperties().getProperty("database.server.id"));
        assertEquals("Asia/Shanghai", actual.getServerTimeZone());
        assertEquals(500, actual.getSplitSize());
        assertEquals(128, actual.getFetchSize());
        assertEquals(StartupOptions.initial(), actual.getStartupOptions());
    }

    @Test
    void passesConnectionAndSnapshotSettingsToFlink() throws Exception {
        config.put("connectTimeoutMillis", 750).put("connectMaxRetries", 5).put("connectionPoolSize", 8)
                .put("heartbeatIntervalMillis", 0).put("chunkKeyColumn", "order_id")
                .put("includeSchemaChanges", true).put("outputMode", "row").putArray("includeOperations").add("U");
        var actual = InstantiationUtil.clone(source()).getConfigFactory().createConfig(0);
        assertEquals(Duration.ofMillis(750), actual.getConnectTimeout());
        assertEquals(5, actual.getConnectMaxRetries());
        assertEquals(8, actual.getConnectionPoolSize());
        assertEquals("0", actual.getDbzProperties().getProperty("heartbeat.interval.ms"));
        assertEquals("order_id", actual.getChunkKeyColumns().get(new ObjectPath("sales", "order$items")));
        assertTrue(actual.isIncludeSchemaChanges());
    }

    @Test
    void configuresAllStartupModesAndOnlyBoundsSnapshot() {
        config.put("startupFile", "mysql-bin.000027").put("startupPosition", 455L)
                .put("startupTimestampMillis", 1715000000456L);
        Map<String, StartupOptions> modes = Map.of(
                "initial", StartupOptions.initial(), "SNAPSHOT", StartupOptions.snapshot(),
                "LATEST", StartupOptions.latest(), "EARLIEST", StartupOptions.earliest(),
                "SPECIFIC", StartupOptions.specificOffset("mysql-bin.000027", 455L),
                "TIMESTAMP", StartupOptions.timestamp(1715000000456L));
        modes.forEach((mode, expected) -> {
            config.put("startupMode", mode);
            var source = source();
            assertEquals(expected, source.getConfigFactory().createConfig(0).getStartupOptions());
            assertEquals(expected.isSnapshotOnly() ? Boundedness.BOUNDED : Boundedness.CONTINUOUS_UNBOUNDED,
                    source.getBoundedness());
        });
    }

    @Test
    void capsSourceParallelismAtTheAvailableServerIds() throws Exception {
        try (var env = StreamExecutionEnvironment.getExecutionEnvironment()) {
            env.setParallelism(4);
            var node = new PipelineNode("cdc", "orders", PipelineNodeType.SOURCE, PipelineOperator.MYSQL_CDC_SOURCE, config);
            var source = new MysqlCdcSourceFactory().create(env, node);
            assertEquals(2, source.getParallelism());
            assertEquals(DataEntity.class, source.getType().getTypeClass());
            config.put("serverId", 5401);
            assertEquals(1, new MysqlCdcSourceFactory().create(env, node).getParallelism());
        }
    }

    @Test
    void roundTripsNativeSnapshotAndBinlogCheckpointState() throws Exception {
        var source = InstantiationUtil.clone(source());
        var offset = BinlogOffset.ofBinlogFilePosition("mysql-bin.000017", 9876);
        var snapshot = new MySqlSnapshotSplit(new TableId("sales", null, "orders"), 0,
                RowType.of(new BigIntType()), new Object[]{1L}, new Object[]{20L}, offset, Map.of());
        var binlog = new MySqlBinlogSplit("binlog-split", offset, BinlogOffset.ofNonStopping(), List.of(), Map.of(), 0);
        var splits = source.getSplitSerializer();
        assertEquals(snapshot, splits.deserialize(splits.getVersion(), splits.serialize(snapshot)));
        assertEquals(binlog, splits.deserialize(splits.getVersion(), splits.serialize(binlog)));
        var state = new BinlogPendingSplitsState(true);
        var enumerator = source.getEnumeratorCheckpointSerializer();
        assertEquals(state, enumerator.deserialize(enumerator.getVersion(), enumerator.serialize(state)));
    }

    @Test
    void rejectsMissingOffsetsBadServerIdsAndInvalidConnectionSettings() {
        assertInvalid(config.deepCopy().put("startupMode", "SPECIFIC"), "startupFile");
        assertInvalid(config.deepCopy().put("startupMode", "SPECIFIC").put("startupFile", "bin"), "startupPosition");
        assertInvalid(config.deepCopy().put("startupMode", "TIMESTAMP").put("startupTimestampMillis", -1),
                "startupTimestampMillis");
        assertInvalid(config.deepCopy().put("startupMode", "OTHER"), "startupMode");
        assertInvalid(config.deepCopy().put("serverId", 0), "serverId");
        assertInvalid(config.deepCopy().put("serverId", "4-2"), "serverId");
        assertInvalid(config.deepCopy().put("serverId", "2147483648"), "serverId");
        assertInvalid(config.deepCopy().put("port", 65536), "port");
        assertInvalid(config.deepCopy().put("table", ".*"), "table");
        assertInvalid(config.deepCopy().put("splitSize", 1), "splitSize");
        assertInvalid(config.deepCopy().put("fetchSize", 1.5), "fetchSize");
        assertInvalid(config.deepCopy().put("serverTimeZone", "bad-zone"), "serverTimeZone");
        assertInvalid(config.deepCopy().put("connectTimeoutMillis", 249), "connectTimeoutMillis");
        assertInvalid(config.deepCopy().put("connectMaxRetries", 0), "connectMaxRetries");
        assertInvalid(config.deepCopy().put("connectionPoolSize", 1), "connectionPoolSize");
        assertInvalid(config.deepCopy().put("heartbeatIntervalMillis", -1), "heartbeatIntervalMillis");
        assertInvalid(config.deepCopy().put("chunkKeyColumn", "a,b"), "chunkKeyColumn");
        assertInvalid(config.deepCopy().put("outputMode", "invalid"), "outputMode");
        assertInvalid(config.deepCopy().put("includeSchemaChanges", "true"), "includeSchemaChanges");
        config.putArray("includeOperations").add("x");
        assertInvalid(config, "includeOperations");
    }

    private static void assertInvalid(ObjectNode bad, String field) {
        var error = assertThrows(IllegalArgumentException.class,
                () -> MysqlCdcSourceConfigParser.parse(bad, IllegalArgumentException::new));
        assertTrue(error.getMessage().contains(field));
    }

    private MySqlSource<DataEntity> source() {
        return MysqlCdcSourceFactory.buildSource(MysqlCdcSourceConfigParser.parse(config, IllegalArgumentException::new));
    }
}

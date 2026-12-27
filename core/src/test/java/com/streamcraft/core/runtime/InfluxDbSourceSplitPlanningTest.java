package com.streamcraft.core.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.shared.influxdb.InfluxDbSourceConfig;
import com.streamcraft.shared.influxdb.InfluxDbSourceConfigParser;
import java.util.List;
import org.junit.jupiter.api.Test;

class InfluxDbSourceSplitPlanningTest {
    @Test
    void createsStableMeasurementSplits() {
        InfluxDbSourceConfig config = new InfluxDbSourceConfig(
                "http://localhost:8086", "metrics", "select * from cpu", "{}", "ms", 30, 1000,
                InfluxDbSourceConfig.ReadMode.FULL, "", InfluxDbSourceConfig.CursorType.STRING, "", 1000, 0,
                "", "", "", "", List.of("cpu", "mem"), 1, "", "", "", 0);
        List<InfluxDbSourceSplit> splits = InfluxDbSource.splitPlan(config);
        assertEquals(List.of("influxdb:measurement:cpu", "influxdb:measurement:mem"),
                splits.stream().map(InfluxDbSourceSplit::splitId).toList());
        assertEquals("select * from \"mem\"", new InfluxDbQueryClient(config).sql(splits.get(1)));
    }

    @Test
    void createsDeterministicTimeSplits() {
        InfluxDbSourceConfig config = new InfluxDbSourceConfig(
                "http://localhost:8086", "metrics", "select * from cpu where x = 1 order by time limit 5",
                "{}", "ms", 30, 1000, InfluxDbSourceConfig.ReadMode.FULL, "time", InfluxDbSourceConfig.CursorType.LONG, "", 1000, 0,
                "", "time", "", "", List.of(), 2, "time", "0", "100", 0);
        List<InfluxDbSourceSplit> splits = InfluxDbSource.splitPlan(config);
        assertEquals(List.of("0", "50"), splits.stream().map(InfluxDbSourceSplit::rangeStart).toList());
        assertEquals(List.of("50", "100"), splits.stream().map(InfluxDbSourceSplit::rangeEnd).toList());
        var client = new InfluxDbQueryClient(config);
        assertEquals("select * from cpu where x = 1 and time >= 0 and time < 50 order by time limit 5",
                client.sql(splits.get(0)));
        assertEquals("select * from cpu where x = 1 and time >= 50 and time <= 100 order by time limit 5",
                client.sql(splits.get(1)));
    }

    @Test
    void timestampBoundsUseUtcLiteralsAfterCheckpointRestore() throws Exception {
        var json = new ObjectMapper().readTree("""
                {"url":"localhost:8086", "database":"metrics", "sql":"select * from cpu", "epoch":"n",
                 "cursorType":"TIMESTAMP", "splitField":"time", "splitCount":2, "splitOverlapMillis":250,
                 "splitStart":"2026-01-01T08:00:00+08:00", "splitEnd":"2026-01-01T00:00:02Z"}
                """);
        var config = InfluxDbSourceConfigParser.parse(json, IllegalArgumentException::new);
        var client = new InfluxDbQueryClient(config);
        var splits = InfluxDbSource.splitPlan(config);
        var serializer = new InfluxDbSourceSplitSerializer();
        var restored = serializer.deserialize(serializer.getVersion(), serializer.serialize(splits.get(1)));
        assertEquals("select * from cpu where time >= '2026-01-01T00:00:00Z' and time < '2026-01-01T00:00:01Z'",
                client.sql(splits.get(0)));
        assertEquals("select * from cpu where time >= '2026-01-01T00:00:00.750Z' and time <= '2026-01-01T00:00:02Z'",
                client.sql(restored));
    }

    @Test
    void convertsOverlapMillisToNanosecondsOnlyForLongTimeColumn() {
        var config = new InfluxDbSourceConfig("http://localhost:8086", "metrics", "select * from cpu", "{}",
                "ms", 30, 1000, InfluxDbSourceConfig.ReadMode.FULL, "", InfluxDbSourceConfig.CursorType.LONG,
                "", 1000, 0, "", "", "", "", List.of(), 2, "time", "0", "10000000", 1);
        assertEquals("4000000", InfluxDbSource.splitPlan(config).get(1).rangeStart());
    }

    @Test
    void rejectsInvalidRangesBeforePlanning() throws Exception {
        var json = new ObjectMapper().createObjectNode().put("url", "localhost:8086").put("database", "metrics")
                .put("sql", "select * from cpu").put("splitField", "time").put("splitCount", 3)
                .put("cursorType", "LONG").put("splitStart", "1");
        for (String end : List.of("invalid", "0", "1", "3")) {
            json.put("splitEnd", end);
            assertThrows(IllegalArgumentException.class,
                    () -> InfluxDbSourceConfigParser.parse(json, IllegalArgumentException::new));
        }
        json.put("cursorType", "TIMESTAMP").put("splitEnd", "2026-01-01T00:00:00Z");
        assertThrows(IllegalArgumentException.class,
                () -> InfluxDbSourceConfigParser.parse(json, IllegalArgumentException::new));
    }

    @Test
    void rejectsErrorsInsteadOfTreatingThemAsEmptySplits() {
        var config = new InfluxDbSourceConfig("http://localhost:8086", "metrics", "select * from cpu", "{}",
                "ms", 30, 1000, InfluxDbSourceConfig.ReadMode.FULL, "", InfluxDbSourceConfig.CursorType.STRING,
                "", 1000, 0, "", "", "", "");
        var decoder = new InfluxDbResultDecoder(config);
        assertThrows(IllegalStateException.class, () -> decoder.decode("{\"error\":\"query failed\"}"));
        assertThrows(IllegalStateException.class, () -> decoder.decode("{\"results\":[{}, {\"error\":\"failed\"}]}"));
    }
}

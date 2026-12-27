package com.streamcraft.core.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.streamcraft.shared.influxdb.InfluxDbSourceConfig;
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
    void rejectsErrorsInsteadOfTreatingThemAsEmptySplits() {
        var config = new InfluxDbSourceConfig("http://localhost:8086", "metrics", "select * from cpu", "{}",
                "ms", 30, 1000, InfluxDbSourceConfig.ReadMode.FULL, "", InfluxDbSourceConfig.CursorType.STRING,
                "", 1000, 0, "", "", "", "");
        var decoder = new InfluxDbResultDecoder(config);
        assertThrows(IllegalStateException.class, () -> decoder.decode("{\"error\":\"query failed\"}"));
        assertThrows(IllegalStateException.class, () -> decoder.decode("{\"results\":[{}, {\"error\":\"failed\"}]}"));
    }
}

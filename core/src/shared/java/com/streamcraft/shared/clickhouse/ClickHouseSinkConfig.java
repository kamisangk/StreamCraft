package com.streamcraft.shared.clickhouse;

import com.fasterxml.jackson.databind.JsonNode;
import com.streamcraft.shared.warehouse.WarehouseSinkConfig;
import java.io.Serializable;

public record ClickHouseSinkConfig(String host, String database, String table, int bulkSize, boolean asyncInsert,
                                   WarehouseSinkConfig write) implements Serializable {

    public static ClickHouseSinkConfig parse(JsonNode config) {
        return new ClickHouseSinkConfig(
                WarehouseSinkConfig.endpoint(WarehouseSinkConfig.text(config, "host", ""), "host"),
                WarehouseSinkConfig.identifier(config, "database"),
                WarehouseSinkConfig.identifier(config, "table"),
                WarehouseSinkConfig.positive(config, "bulkSize", 20_000),
                WarehouseSinkConfig.flag(config, "asyncInsert"),
                WarehouseSinkConfig.parse(config, "default"));
    }
}

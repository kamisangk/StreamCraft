package com.streamcraft.shared.doris;

import com.fasterxml.jackson.databind.JsonNode;
import com.streamcraft.shared.warehouse.WarehouseSinkConfig;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

public record DorisSinkConfig(List<String> fenodes, String database, String table, String labelPrefix,
                              int batchSize, boolean strictMode, int loadTimeoutSeconds, WarehouseSinkConfig write) implements Serializable {

    public DorisSinkConfig {
        fenodes = List.copyOf(fenodes);
    }

    public static DorisSinkConfig parse(JsonNode config) {
        List<String> nodes = new ArrayList<>();
        if (config != null && config.path("fenodes").isArray()) {
            for (JsonNode node : config.path("fenodes")) {
                if (!node.isTextual()) {
                    throw new IllegalArgumentException("Doris fenodes must contain HTTP(S) endpoints.");
                }
                nodes.add(WarehouseSinkConfig.endpoint(node.textValue(), "fenodes"));
            }
        } else {
            for (String node : WarehouseSinkConfig.text(config, "fenodes", "").split(",", -1)) {
                nodes.add(WarehouseSinkConfig.endpoint(node, "fenodes"));
            }
        }
        if (nodes.isEmpty()) {
            throw new IllegalArgumentException("Doris fenodes is required.");
        }
        String prefix = WarehouseSinkConfig.text(config, "labelPrefix", "streamcraft");
        // Doris labels are limited to 128 characters, including the separator and UUID.
        if (!prefix.matches("[A-Za-z0-9_-]{1,91}")) {
            throw new IllegalArgumentException("Doris labelPrefix must contain 1-91 letters, digits, underscores or hyphens.");
        }
        return new DorisSinkConfig(nodes,
                WarehouseSinkConfig.identifier(config, "database"),
                WarehouseSinkConfig.identifier(config, "table"), prefix,
                WarehouseSinkConfig.positive(config, "batchSize", 1024),
                WarehouseSinkConfig.flag(config, "strictMode"),
                config.hasNonNull("loadTimeoutSeconds") ? WarehouseSinkConfig.positive(config, "loadTimeoutSeconds", 0) : 0,
                WarehouseSinkConfig.parse(config, ""));
    }
}

package com.streamcraft.service.flink.client;

@FunctionalInterface
public interface FlinkTargetConnections {
    FlinkConnection connection(String baseUrl);
}

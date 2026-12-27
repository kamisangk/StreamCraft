package com.streamcraft.shared.mysqlcdc;

import java.util.Set;

public record MysqlCdcSourceConfig(
        String hostname,
        int port,
        String username,
        String password,
        String database,
        String table,
        String serverId,
        int serverIdCount,
        String serverTimeZone,
        StartupMode startupMode,
        String startupFile,
        long startupPosition,
        long startupTimestampMillis,
        int splitSize,
        int fetchSize,
        int connectTimeoutMillis,
        int connectMaxRetries,
        int connectionPoolSize,
        int heartbeatIntervalMillis,
        String chunkKeyColumn,
        boolean includeSchemaChanges,
        Set<String> includeOperations,
        OutputMode outputMode) {

    public static final Set<String> ROW_OPERATIONS = Set.of("r", "c", "u", "d");

    public enum OutputMode {
        ENVELOPE, ROW
    }

    public enum StartupMode {
        INITIAL, SNAPSHOT, EARLIEST, LATEST, SPECIFIC, TIMESTAMP
    }
}

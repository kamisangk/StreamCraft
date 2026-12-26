package com.streamcraft.shared.mysqlcdc;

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
        int fetchSize) {

    public enum StartupMode {
        INITIAL, SNAPSHOT, EARLIEST, LATEST, SPECIFIC, TIMESTAMP
    }
}

package com.streamcraft.core.runtime;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.shared.mysqlcdc.MysqlCdcSourceConfig;
import com.streamcraft.shared.mysqlcdc.MysqlCdcSourceConfigParser;
import java.time.Duration;
import java.util.regex.Pattern;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.cdc.connectors.mysql.source.MySqlSource;
import org.apache.flink.cdc.connectors.mysql.table.StartupOptions;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.catalog.ObjectPath;

public class MysqlCdcSourceFactory {

    public DataStream<DataEntity> create(StreamExecutionEnvironment env, PipelineNode node) {
        MysqlCdcSourceConfig config = MysqlCdcSourceConfigParser.parse(node.config(), IllegalArgumentException::new);
        int parallelism = Math.min(Math.max(1, env.getParallelism()), config.serverIdCount());
        return env.fromSource(buildSource(config), WatermarkStrategy.noWatermarks(), node.name())
                .setParallelism(parallelism);
    }

    static MySqlSource<DataEntity> buildSource(MysqlCdcSourceConfig config) {
        // Debezium interprets database and qualified table filters as regular expressions.
        var builder = MySqlSource.<DataEntity>builder()
                .hostname(config.hostname())
                .port(config.port())
                .username(config.username())
                .password(config.password())
                .databaseList(Pattern.quote(config.database()))
                .tableList(Pattern.quote(config.database() + "." + config.table()))
                .serverId(config.serverId())
                .serverTimeZone(config.serverTimeZone())
                .splitSize(config.splitSize())
                .fetchSize(config.fetchSize())
                .startupOptions(startupOptions(config))
                .connectTimeout(Duration.ofMillis(config.connectTimeoutMillis()))
                .connectMaxRetries(config.connectMaxRetries())
                .connectionPoolSize(config.connectionPoolSize())
                .heartbeatInterval(Duration.ofMillis(config.heartbeatIntervalMillis()))
                .includeSchemaChanges(config.includeSchemaChanges())
                .deserializer(new MysqlCdcDeserializationSchema(config.includeOperations(), config.outputMode(),
                        config.includeSchemaChanges()));
        if (!config.chunkKeyColumn().isEmpty()) {
            builder.chunkKeyColumn(new ObjectPath(config.database(), config.table()), config.chunkKeyColumn());
        }
        return builder.build();
    }

    private static StartupOptions startupOptions(MysqlCdcSourceConfig config) {
        return switch (config.startupMode()) {
            case INITIAL -> StartupOptions.initial();
            case SNAPSHOT -> StartupOptions.snapshot();
            case EARLIEST -> StartupOptions.earliest();
            case LATEST -> StartupOptions.latest();
            case SPECIFIC -> StartupOptions.specificOffset(config.startupFile(), config.startupPosition());
            case TIMESTAMP -> StartupOptions.timestamp(config.startupTimestampMillis());
        };
    }
}

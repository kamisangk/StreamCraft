package com.streamcraft.core.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.model.PipelineOperator;
import com.streamcraft.shared.jdbc.JdbcSinkConfig;
import com.streamcraft.shared.jdbc.JdbcSinkConfig.WriteMode;
import com.streamcraft.shared.jdbc.JdbcSinkConfigParser;
import com.streamcraft.shared.jdbc.MysqlConnectorConfig;
import com.streamcraft.shared.jdbc.PostgresqlConnectorConfig;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Collectors;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.datastream.DataStream;

public class JdbcSinkFactory {

    public void attach(DataStream<DataEntity> stream, PipelineNode sinkNode) {
        JdbcSinkConfig config = switch (sinkNode.operator()) {
            case MYSQL_SINK -> MysqlConnectorConfig.parseSink(sinkNode.config(), IllegalArgumentException::new);
            case POSTGRESQL_SINK -> PostgresqlConnectorConfig.parseSink(sinkNode.config());
            default -> JdbcSinkConfigParser.parse(sinkNode.config(), IllegalArgumentException::new);
        };
        stream.addSink(new JdbcSinkFunction(config, null, sinkNode.operator()))
                .name(sinkNode.name());
    }

    /**
     * Checkpoint-aware legacy sink with at-least-once delivery semantics.
     *
     * <p>Buffered records are committed in one JDBC transaction before a
     * checkpoint snapshot returns. Failed or aborted checkpoints can replay
     * committed records because JDBC and Flink do not share a distributed
     * transaction.
     */
    static final class JdbcSinkFunction extends CheckpointedBatchSink {

        private static final long serialVersionUID = 1L;

        private final JdbcSinkConfig config;
        private final PipelineOperator operator;
        private transient Connection connection;
        private transient ObjectMapper objectMapper;

        JdbcSinkFunction(JdbcSinkConfig config, Connection connection) {
            this(config, connection, PipelineOperator.JDBC_SINK);
        }

        JdbcSinkFunction(JdbcSinkConfig config, Connection connection, PipelineOperator operator) {
            super(config.batchSize(), config.flushIntervalMillis());
            this.config = config;
            this.connection = connection;
            this.operator = operator;
        }

        @Override
        public void open(OpenContext openContext) throws Exception {
            if (connection == null) {
                Class.forName(config.driver());
                connection = DriverManager.getConnection(config.url(), connectionProperties(config));
            }
            connection.setAutoCommit(false);
            objectMapper = new ObjectMapper();
            super.open(openContext);
        }

        @Override
        public synchronized void close() throws Exception {
            try (Connection ignored = connection) {
                super.close();
            }
        }

        @Override
        void writeBatch(List<DataEntity> records) throws Exception {
            try {
                if (config.writeMode() == WriteMode.UPSERT && operator == PipelineOperator.JDBC_SINK) {
                    flushUpserts(records);
                } else {
                    flushInserts(records);
                }
                connection.commit();
            } catch (Exception exception) {
                try {
                    connection.rollback();
                } catch (Exception rollbackException) {
                    exception.addSuppressed(rollbackException);
                }
                throw exception;
            }
        }

        private void flushInserts(List<DataEntity> records) throws Exception {
            String sql = switch (operator) {
                case MYSQL_SINK -> mysqlInsertSql(config);
                case POSTGRESQL_SINK -> postgresqlInsertSql(config);
                default -> insertSql(config);
            };
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                for (DataEntity record : records) {
                    bindFields(statement, config.fields(), record.fields(), 1);
                    statement.addBatch();
                }
                statement.executeBatch();
            }
        }

        private void flushUpserts(List<DataEntity> records) throws Exception {
            try (PreparedStatement updateStatement = connection.prepareStatement(updateSql(config));
                    PreparedStatement insertStatement = connection.prepareStatement(insertSql(config))) {
                for (DataEntity record : records) {
                    bindUpsertUpdate(updateStatement, record.fields());
                    int updatedRows = updateStatement.executeUpdate();
                    if (updatedRows == 0) {
                        bindFields(insertStatement, config.fields(), record.fields(), 1);
                        // Later updates in this transaction must see new keys using the database's equality rules.
                        insertStatement.executeUpdate();
                    }
                }
            }
        }

        private void bindUpsertUpdate(PreparedStatement statement, Map<String, Object> fields) throws Exception {
            int index = bindFields(statement, config.nonKeyFields(), fields, 1);
            bindFields(statement, config.keyFields(), fields, index);
        }

        private int bindFields(
                PreparedStatement statement,
                List<String> fieldNames,
                Map<String, Object> fields,
                int startIndex) throws Exception {
            int index = startIndex;
            for (String fieldName : fieldNames) {
                statement.setObject(index, normalizeJdbcValue(resolveField(fields, fieldName)));
                index++;
            }
            return index;
        }

        private Object normalizeJdbcValue(Object value) throws Exception {
            if (value instanceof Map<?, ?> || value instanceof List<?>) {
                return objectMapper.writeValueAsString(value);
            }
            return value;
        }
    }

    static String insertSql(JdbcSinkConfig config) {
        return "insert into "
                + config.tablePath()
                + " ("
                + String.join(", ", config.fields())
                + ") values ("
                + placeholders(config.fields().size())
                + ")";
    }

    static String updateSql(JdbcSinkConfig config) {
        String assignments = config.nonKeyFields().stream()
                .map(field -> field + " = ?")
                .reduce((left, right) -> left + ", " + right)
                .orElseThrow(() -> new IllegalArgumentException(
                        "JDBC Sink UPSERT mode requires at least one non-key field."));
        String predicates = config.keyFields().stream()
                .map(field -> field + " = ?")
                .reduce((left, right) -> left + " and " + right)
                .orElseThrow(() -> new IllegalArgumentException(
                        "JDBC Sink UPSERT mode requires at least one key field."));
        return "update " + config.tablePath() + " set " + assignments + " where " + predicates;
    }

    static String postgresqlInsertSql(JdbcSinkConfig config) {
        String columns = config.fields().stream().map(PostgresqlConnectorConfig::quote).collect(Collectors.joining(", "));
        String insert = "insert into " + config.tablePath() + " (" + columns + ") values ("
                + placeholders(config.fields().size()) + ")";
        if (config.writeMode() != WriteMode.UPSERT) {
            return insert;
        }
        String keys = config.keyFields().stream().map(PostgresqlConnectorConfig::quote).collect(Collectors.joining(", "));
        String updates = config.nonKeyFields().stream().map(PostgresqlConnectorConfig::quote)
                .map(column -> column + " = excluded." + column)
                .collect(Collectors.joining(", "));
        return insert + " on conflict (" + keys + ") do update set " + updates;
    }

    private static String mysqlInsertSql(JdbcSinkConfig config) {
        String columns = config.fields().stream().map(JdbcSinkFactory::mysqlColumn).collect(Collectors.joining(", "));
        String insert = "insert into " + config.tablePath() + " (" + columns + ") values ("
                + placeholders(config.fields().size()) + ")";
        if (config.writeMode() != WriteMode.UPSERT) {
            return insert;
        }
        String updates = config.nonKeyFields().stream().map(JdbcSinkFactory::mysqlColumn)
                .map(column -> column + " = values(" + column + ")")
                .collect(Collectors.joining(", "));
        return insert + " on duplicate key update " + updates;
    }

    private static String mysqlColumn(String field) {
        return "`" + field + "`";
    }

    private static String placeholders(int count) {
        return String.join(", ", java.util.Collections.nCopies(count, "?"));
    }

    private static Object resolveField(Map<String, Object> fields, String fieldName) {
        if (fields == null || fieldName == null || fieldName.isBlank()) {
            return null;
        }
        if (fields.containsKey(fieldName)) {
            return fields.get(fieldName);
        }

        Object current = fields;
        for (String segment : fieldName.split("\\.", -1)) {
            if (segment.isEmpty()) {
                return null;
            }
            if (!(current instanceof Map<?, ?> currentMap)) {
                return null;
            }
            current = currentMap.get(segment);
            if (current == null) {
                return null;
            }
        }
        return current;
    }

    private static Properties connectionProperties(JdbcSinkConfig config) {
        Properties properties = new Properties();
        if (!config.username().isBlank()) {
            properties.setProperty("user", config.username());
        }
        if (!config.password().isEmpty()) {
            properties.setProperty("password", config.password());
        }
        return properties;
    }
}

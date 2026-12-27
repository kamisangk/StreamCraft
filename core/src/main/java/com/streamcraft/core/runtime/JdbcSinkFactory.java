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
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;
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
        private transient Exception uncertainTransaction;
        private transient boolean failedFlush;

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
            for (int retries = 0; ; retries++) {
                try {
                    ensureConnection();
                    break;
                } catch (SQLException failure) {
                    if (!JdbcConnections.retry(failure, retries, config.options())) {
                        throw failure;
                    }
                }
            }
            objectMapper = new ObjectMapper();
            super.open(openContext);
        }

        private void ensureConnection() throws Exception {
            if (connection == null) {
                Class.forName(config.driver());
                connection = JdbcConnections.open(config.url(), config.username(), config.password(), config.options(), false);
            }
            try {
                connection.setAutoCommit(false);
            } catch (SQLException failure) {
                discardConnection(failure);
                throw failure;
            }
        }

        private void discardConnection(SQLException failure) {
            try {
                connection.close();
            } catch (SQLException closeFailure) {
                failure.addSuppressed(closeFailure);
            } finally {
                connection = null;
            }
        }

        @Override
        public synchronized void close() throws Exception {
            // A final flush can replace a failed connection. Close the active one after all attempts.
            try {
                if (!failedFlush) {
                    super.close();
                }
            } finally {
                if (connection != null) {
                    connection.close();
                }
            }
        }

        @Override
        void writeBatch(List<DataEntity> records) throws Exception {
            if (uncertainTransaction != null) {
                throw new SQLException("JDBC transaction outcome is unknown.", uncertainTransaction);
            }
            failedFlush = true;
            for (int retries = 0; ; retries++) {
                try {
                    if (connection == null) {
                        ensureConnection();
                    }
                    executeTransaction(records);
                    failedFlush = false;
                    return;
                } catch (SQLException failure) {
                    if (uncertainTransaction != null || !JdbcConnections.retry(failure, retries, config.options())) {
                        throw failure;
                    }
                    if (connection != null && (failure instanceof SQLRecoverableException
                            || failure.getSQLState() != null && failure.getSQLState().startsWith("08"))) {
                        discardConnection(failure);
                    }
                }
            }
        }

        private void executeTransaction(List<DataEntity> records) throws Exception {
            boolean committing = false;
            try {
                if (config.writeMode() == WriteMode.UPSERT && operator == PipelineOperator.JDBC_SINK) {
                    flushUpserts(records);
                } else {
                    flushBatch(records);
                }
                committing = true;
                connection.commit();
            } catch (Exception failure) {
                // A rollback after a lost commit acknowledgement cannot establish whether the commit succeeded.
                if (committing) {
                    uncertainTransaction = failure;
                }
                try {
                    connection.rollback();
                } catch (Exception rollbackFailure) {
                    uncertainTransaction = failure;
                    failure.addSuppressed(rollbackFailure);
                }
                throw failure;
            }
        }

        private void applyTimeout(PreparedStatement statement) throws SQLException {
            if (config.options().queryTimeoutSeconds() > 0) {
                statement.setQueryTimeout(config.options().queryTimeoutSeconds());
            }
        }

        private void flushBatch(List<DataEntity> records) throws Exception {
            UnaryOperator<String> quote = switch (operator) {
                case MYSQL_SINK -> JdbcSinkFactory::mysqlColumn;
                case POSTGRESQL_SINK -> PostgresqlConnectorConfig::quote;
                default -> UnaryOperator.identity();
            };
            String sql = switch (config.writeMode()) {
                case UPDATE -> updateSql(config, quote);
                case DELETE -> "delete from " + config.tablePath() + " where " + predicates(config, quote);
                case INSERT, UPSERT -> switch (operator) {
                    case MYSQL_SINK -> mysqlInsertSql(config);
                    case POSTGRESQL_SINK -> postgresqlInsertSql(config);
                    default -> insertSql(config);
                };
            };
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                applyTimeout(statement);
                for (DataEntity record : records) {
                    switch (config.writeMode()) {
                        case UPDATE -> bindUpdate(statement, record.fields());
                        case DELETE -> bindFields(statement, config.keyFields(), record.fields(), 1);
                        case INSERT, UPSERT -> bindFields(statement, config.fields(), record.fields(), 1);
                    }
                    statement.addBatch();
                }
                statement.executeBatch();
            }
        }

        private void flushUpserts(List<DataEntity> records) throws Exception {
            try (PreparedStatement updateStatement = connection.prepareStatement(updateSql(config));
                    PreparedStatement insertStatement = connection.prepareStatement(insertSql(config))) {
                applyTimeout(updateStatement);
                applyTimeout(insertStatement);
                for (DataEntity record : records) {
                    bindUpdate(updateStatement, record.fields());
                    int updatedRows = updateStatement.executeUpdate();
                    if (updatedRows == 0) {
                        bindFields(insertStatement, config.fields(), record.fields(), 1);
                        // Later updates in this transaction must see new keys using the database's equality rules.
                        insertStatement.executeUpdate();
                    }
                }
            }
        }

        private void bindUpdate(PreparedStatement statement, Map<String, Object> fields) throws Exception {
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
                String path = config.fieldMappings().getOrDefault(fieldName, fieldName);
                statement.setObject(index, normalizeJdbcValue(resolveField(fields, path)));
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
        return updateSql(config, UnaryOperator.identity());
    }

    private static String updateSql(JdbcSinkConfig config, UnaryOperator<String> quote) {
        String assignments = config.nonKeyFields().stream()
                .map(field -> quote.apply(field) + " = ?")
                .reduce((left, right) -> left + ", " + right)
                .orElseThrow(() -> new IllegalArgumentException(
                        "JDBC Sink update requires at least one non-key field."));
        return "update " + config.tablePath() + " set " + assignments + " where " + predicates(config, quote);
    }

    private static String predicates(JdbcSinkConfig config, UnaryOperator<String> quote) {
        return config.keyFields().stream()
                .map(field -> quote.apply(field) + " = ?")
                .reduce((left, right) -> left + " and " + right)
                .orElseThrow(() -> new IllegalArgumentException(
                        "JDBC Sink requires at least one key field for a WHERE clause."));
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
}

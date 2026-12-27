package com.streamcraft.core.runtime;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.shared.jdbc.JdbcSourceConfig;
import com.streamcraft.shared.jdbc.PostgresqlConnectorConfig;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Owns a forward-only JDBC cursor across bounded fetches of one split. */
final class JdbcRowFetcher implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(JdbcRowFetcher.class);

    record JdbcRecord(DataEntity entity, String cursorValue, String uniqueId) {
    }

    record Page(ArrayDeque<JdbcRecord> rows, JdbcRecord lookahead) {
        boolean finished() {
            return lookahead == null;
        }
    }

    private final JdbcSourceConfig config;
    private Connection connection;
    private volatile PreparedStatement statement;
    private ResultSet resultSet;
    private ResultSetMetaData metadata;
    private int cursorIndex;
    private int idIndex;
    private JdbcRecord lookahead;

    JdbcRowFetcher(JdbcSourceConfig config) {
        this.config = config;
    }

    Page fetch(JdbcSourceSplit current) throws Exception {
        // Reopening a partially emitted query would duplicate rows, including ties spanning two pages.
        if (resultSet != null) {
            return readPage();
        }
        for (int retries = 0; ; retries++) {
            try {
                openQuery(current);
                return readPage();
            } catch (SQLException failure) {
                try {
                    close();
                } catch (SQLException closeFailure) {
                    failure.addSuppressed(closeFailure);
                }
                if (!JdbcConnections.retry(failure, retries, config.options())) {
                    throw failure;
                }
            }
        }
    }

    private Page readPage() throws SQLException {
        int limit = config.pageSize();
        ArrayDeque<JdbcRecord> rows = new ArrayDeque<>(limit);
        if (lookahead != null) {
            rows.add(lookahead);
        }
        while (rows.size() < limit) {
            JdbcRecord row = nextRecord();
            if (row == null) {
                break;
            }
            rows.add(row);
        }
        // A tie can straddle two pages. Only advance the checkpoint after the whole group was emitted.
        lookahead = rows.size() == limit ? nextRecord() : null;
        if (lookahead == null) {
            closeQuery();
            if (PostgresqlConnectorConfig.DRIVER.equals(config.driver())) {
                connection.commit();
            }
        }
        return new Page(rows, lookahead);
    }

    private void openQuery(JdbcSourceSplit current) throws Exception {
        ensureConnection();
        IncrementalSourceState state = current.state();
        String query;
        if (config.readMode() == JdbcSourceConfig.ReadMode.FULL) {
            query = rangeQuery(current);
        } else {
            query = JdbcSourceFactory.incrementalQuery(
                    config.resolvedQuery(),
                    column(config.cursorField()),
                    column(config.idField()),
                    state.cursorValue() != null);
        }
        statement = connection.prepareStatement(query);
        if (config.options().queryTimeoutSeconds() > 0) {
            statement.setQueryTimeout(config.options().queryTimeoutSeconds());
        }
        applyFetchSize(statement);
        if (config.readMode() == JdbcSourceConfig.ReadMode.FULL && hasRange(current)) {
            bindRangeParameters(statement, current);
        } else if (config.readMode() == JdbcSourceConfig.ReadMode.INCREMENTAL && state.cursorValue() != null) {
            bindIncrementalParameters(statement, state);
        }
        if (Thread.currentThread().isInterrupted()) {
            throw new InterruptedException("JDBC reader closed");
        }
        resultSet = statement.executeQuery();
        metadata = resultSet.getMetaData();
        cursorIndex = config.readMode() == JdbcSourceConfig.ReadMode.INCREMENTAL
                ? findColumnIndex(metadata, config.cursorField())
                : -1;
        idIndex = config.idField().isBlank() ? -1 : findColumnIndex(metadata, config.idField());
        if (config.readMode() == JdbcSourceConfig.ReadMode.INCREMENTAL && cursorIndex < 1) {
            throw new IllegalArgumentException(
                    "JDBC Source cursorField is not present in query result: " + config.cursorField());
        }
        if (!config.idField().isBlank() && idIndex < 1) {
            throw new IllegalArgumentException(
                    "JDBC Source idField is not present in query result: " + config.idField());
        }
    }

    private void closeQuery() throws SQLException {
        // Closing the statement also releases its current result set.
        if (statement != null) {
            statement.close();
            statement = null;
        }
        resultSet = null;
        metadata = null;
    }

    void cancel() {
        PreparedStatement active = statement;
        if (active != null) {
            try {
                active.cancel();
            } catch (SQLException failure) {
                LOG.debug("JDBC statement cancellation failed during shutdown", failure);
            }
        }
    }

    @Override
    public void close() throws SQLException {
        try (Connection ignored = connection) {
            closeQuery();
        } finally {
            connection = null;
            statement = null;
            resultSet = null;
            metadata = null;
            lookahead = null;
        }
    }

    private String column(String name) {
        return PostgresqlConnectorConfig.DRIVER.equals(config.driver()) && !name.isBlank()
                ? PostgresqlConnectorConfig.quote(name) : name;
    }

    private String rangeQuery(JdbcSourceSplit current) {
        if (!hasRange(current)) return config.resolvedQuery();
        String operator = current.upperInclusive() ? " <= ?" : " < ?";
        return "select * from (" + config.resolvedQuery().trim() + ") streamcraft_jdbc_range where "
                + column(current.rangeColumn()) + " >= ? and " + column(current.rangeColumn()) + operator
                + " order by " + column(current.rangeColumn());
    }

    private static boolean hasRange(JdbcSourceSplit split) {
        return split != null && !split.rangeColumn().isBlank()
                && !split.lowerBound().isBlank() && !split.upperBound().isBlank();
    }

    private void bindRangeParameters(PreparedStatement statement, JdbcSourceSplit current) throws SQLException {
        statement.setObject(1, JdbcSourceFactory.coerceCursor(current.lowerBound(), config.cursorType()));
        statement.setObject(2, JdbcSourceFactory.coerceCursor(current.upperBound(), config.cursorType()));
    }

    private JdbcRecord nextRecord() throws SQLException {
        while (resultSet.next()) {
            Object cursor = cursorIndex > 0 ? resultSet.getObject(cursorIndex) : null;
            if (cursorIndex > 0 && cursor == null) {
                LOG.warn("Skipping JDBC Source row because cursorField '{}' is null.", config.cursorField());
                continue;
            }
            Object uniqueId = idIndex > 0 ? resultSet.getObject(idIndex) : null;
            if (idIndex > 0 && uniqueId == null) {
                LOG.warn("Skipping JDBC Source row because idField '{}' is null.", config.idField());
                continue;
            }
            Map<String, Object> fields = rowFields(resultSet, metadata);
            return new JdbcRecord(
                    new DataEntity(resolveId(fields), resolveTimestamp(fields), fields, headers()),
                    cursor == null ? null : cursorString(cursor),
                    uniqueId == null ? null : String.valueOf(uniqueId));
        }
        return null;
    }

    private void bindIncrementalParameters(PreparedStatement statement, IncrementalSourceState state)
            throws SQLException {
        Object cursor = JdbcSourceFactory.coerceCursor(state.cursorValue(), config.cursorType());
        statement.setObject(1, cursor);
        if (!config.idField().isBlank()) {
            statement.setObject(2, cursor);
            if (PostgresqlConnectorConfig.DRIVER.equals(config.driver())) {
                // The checkpoint stores text. Let PostgreSQL infer the actual column type (e.g. bigint or UUID).
                statement.setObject(3, state.uniqueIdValue(), java.sql.Types.OTHER);
            } else {
                statement.setObject(3, state.uniqueIdValue());
            }
        }
    }

    private void ensureConnection() throws Exception {
        if (connection != null) {
            return;
        }
        Class.forName(config.driver());
        connection = JdbcConnections.open(config.url(), config.username(), config.password(), config.options(), true);
        if (PostgresqlConnectorConfig.DRIVER.equals(config.driver())) {
            // pgJDBC only uses a fetch cursor inside a transaction.
            connection.setReadOnly(true);
            connection.setAutoCommit(false);
        }
    }

    private void applyFetchSize(PreparedStatement statement) {
        try {
            statement.setFetchSize(config.fetchSize());
        } catch (SQLException exception) {
            LOG.warn("JDBC driver ignored fetchSize {}: {}", config.fetchSize(), exception.getMessage());
        }
    }

    private Map<String, Object> rowFields(ResultSet resultSet, ResultSetMetaData metadata) throws SQLException {
        Map<String, Object> fields = new java.util.LinkedHashMap<>();
        for (int index = 1; index <= metadata.getColumnCount(); index++) {
            String label = metadata.getColumnLabel(index);
            if (label == null || label.isBlank()) {
                label = metadata.getColumnName(index);
            }
            fields.put(label, normalizeSqlValue(resultSet.getObject(index)));
        }
        return fields;
    }

    private String resolveId(Map<String, Object> fields) {
        Object value = fieldValue(fields, config.idField());
        return value == null ? UUID.randomUUID().toString() : String.valueOf(value);
    }

    private long resolveTimestamp(Map<String, Object> fields) {
        if (config.timestampField().isBlank()) {
            return System.currentTimeMillis();
        }
        Object value = fieldValue(fields, config.timestampField());
        if (value instanceof Number number) {
            return number.longValue();
        }
        if (value instanceof String text && !text.isBlank()) {
            try {
                return Instant.parse(text).toEpochMilli();
            } catch (Exception ignored) {
                try {
                    return Timestamp.valueOf(text).getTime();
                } catch (Exception ignoredAgain) {
                    return System.currentTimeMillis();
                }
            }
        }
        return System.currentTimeMillis();
    }

    private Map<String, String> headers() {
        Map<String, String> headers = new HashMap<>();
        headers.put("source", "jdbc");
        headers.put("readMode", config.readMode().name());
        if (!config.cursorField().isBlank()) {
            headers.put("cursorField", config.cursorField());
        }
        return headers;
    }

    private static Object fieldValue(Map<String, Object> fields, String field) {
        if (field == null || field.isBlank()) {
            return null;
        }
        Object value = fields.get(field);
        if (value != null) {
            return value;
        }
        for (Map.Entry<String, Object> entry : fields.entrySet()) {
            if (field.equalsIgnoreCase(entry.getKey())) {
                return entry.getValue();
            }
        }
        return null;
    }

    private static String cursorString(Object value) {
        if (value instanceof Timestamp timestamp) {
            return timestamp.toInstant().toString();
        }
        return String.valueOf(value);
    }

    private static int findColumnIndex(ResultSetMetaData metadata, String fieldName) throws SQLException {
        for (int index = 1; index <= metadata.getColumnCount(); index++) {
            String label = metadata.getColumnLabel(index);
            String columnName = metadata.getColumnName(index);
            if (fieldName.equals(label) || fieldName.equalsIgnoreCase(label)
                    || fieldName.equals(columnName) || fieldName.equalsIgnoreCase(columnName)) {
                return index;
            }
        }
        return -1;
    }

    private static Object normalizeSqlValue(Object value) {
        if (value instanceof Timestamp timestamp) {
            return timestamp.toInstant().toString();
        }
        if (value instanceof Date date) {
            return date.toLocalDate().toString();
        }
        if (value instanceof Time time) {
            return time.toLocalTime().toString();
        }
        if (value instanceof BigDecimal decimal) {
            return decimal;
        }
        return value;
    }

}

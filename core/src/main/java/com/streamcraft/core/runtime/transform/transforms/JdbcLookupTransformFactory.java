package com.streamcraft.core.runtime.transform.transforms;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.runtime.transform.TransformFactory;
import com.streamcraft.core.runtime.transform.TransformOutputs;
import com.streamcraft.shared.fields.FieldPathSupport;
import com.streamcraft.shared.transforms.JdbcLookupConfig;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.util.Collector;

public final class JdbcLookupTransformFactory implements TransformFactory {

    private final boolean preview;

    public JdbcLookupTransformFactory() {
        this(false);
    }

    public JdbcLookupTransformFactory(boolean preview) {
        this.preview = preview;
    }

    @Override
    public TransformOutputs apply(DataStream<DataEntity> input, PipelineNode node) {
        JdbcLookupConfig config = JdbcLookupConfig.parse(node.config());
        // Preview preserves every sample, including INNER inputs, without creating a JDBC operator.
        if (preview) {
            return TransformOutputs.single(input);
        }
        return TransformOutputs.single(input.flatMap(new LookupFunction(config)).name(node.name()));
    }

    static final class LookupFunction extends RichFlatMapFunction<DataEntity, DataEntity> {

        private static final long serialVersionUID = 1L;
        private final JdbcLookupConfig config;
        private final String sql;
        private transient Connection connection;
        private transient PreparedStatement statement;
        private transient Map<List<Object>, CacheEntry> cache;

        LookupFunction(JdbcLookupConfig config) {
            this.config = config;
            String columns = config.fields().stream().map(JdbcLookupConfig.Field::column)
                    .collect(Collectors.joining(", "));
            String predicates = config.keyMappings().stream().map(key -> key.column() + " = ?")
                    .collect(Collectors.joining(" AND "));
            sql = "SELECT " + columns + " FROM " + config.tablePath() + " WHERE " + predicates;
        }

        @Override
        public void open(OpenContext context) {
            if (config.cacheEnabled()) {
                cache = new LinkedHashMap<>(16, 0.75f, true);
            }
        }

        @Override
        public void flatMap(DataEntity entity, Collector<DataEntity> out) {
            List<Object> parameters = new ArrayList<>(config.keyMappings().size());
            for (JdbcLookupConfig.KeyMapping key : config.keyMappings()) {
                Object value = FieldPathSupport.lookup(entity.fields(), key.source()).value();
                if (value == null) {
                    emitMiss(entity, out);
                    return;
                }
                parameters.add(value);
            }

            Object[] row;
            try {
                row = lookup(parameters);
            } catch (SQLException | ClassNotFoundException | RuntimeException failure) {
                if (config.onError() == JdbcLookupConfig.OnError.KEEP_ORIGINAL) {
                    out.collect(entity);
                    return;
                }
                // Driver diagnostics can contain the connection URL, credentials or bound data.
                throw new IllegalStateException("JDBC_LOOKUP failed to query the lookup table.");
            }
            if (row == null) {
                emitMiss(entity, out);
                return;
            }
            DataEntity output = entity;
            for (int i = 0; i < row.length; i++) {
                Object value = row[i] instanceof byte[] bytes ? bytes.clone() : row[i];
                output = output.withField(config.fields().get(i).targetField(), value);
            }
            out.collect(output);
        }

        private void emitMiss(DataEntity entity, Collector<DataEntity> out) {
            if (config.joinType() == JdbcLookupConfig.JoinType.LEFT) {
                out.collect(entity);
            }
        }

        private Object[] lookup(List<Object> parameters) throws SQLException, ClassNotFoundException {
            if (cache == null) {
                return query(parameters);
            }
            CacheEntry cached = cache.get(parameters);
            long ttlNanos = TimeUnit.MILLISECONDS.toNanos(config.cacheTtlMs());
            if (cached != null && System.nanoTime() - cached.createdNanos() < ttlNanos) {
                return cached.row();
            }
            Object[] row = query(parameters);
            cache.put(parameters, new CacheEntry(row, System.nanoTime()));
            if (cache.size() > config.cacheMaxSize()) {
                cache.remove(cache.keySet().iterator().next());
            }
            return row;
        }

        private Object[] query(List<Object> parameters) throws SQLException, ClassNotFoundException {
            for (int attempt = 0; ; attempt++) {
                try {
                    prepareStatement();
                    for (int i = 0; i < parameters.size(); i++) {
                        statement.setObject(i + 1, parameters.get(i));
                    }
                    try (ResultSet result = statement.executeQuery()) {
                        if (!result.next()) {
                            return null;
                        }
                        Object[] row = new Object[config.fields().size()];
                        for (int i = 0; i < row.length; i++) {
                            row[i] = normalize(result.getObject(i + 1));
                        }
                        return row;
                    }
                } catch (SQLException | ClassNotFoundException | RuntimeException failure) {
                    disconnect();
                    if (attempt >= config.maxRetries() || Thread.currentThread().isInterrupted()) {
                        throw failure;
                    }
                }
            }
        }

        private void prepareStatement() throws SQLException, ClassNotFoundException {
            if (statement != null) {
                return;
            }
            // Open lazily so connection failures follow the same retry and onError policy as reads.
            if (!config.driver().isEmpty()) {
                Class.forName(config.driver());
            }
            Properties properties = new Properties();
            if (!config.username().isEmpty()) {
                properties.setProperty("user", config.username());
            }
            if (!config.password().isEmpty()) {
                properties.setProperty("password", config.password());
            }
            connection = DriverManager.getConnection(config.url(), properties);
            statement = connection.prepareStatement(sql);
            statement.setMaxRows(1);
            statement.setQueryTimeout(1 + (config.timeoutMs() - 1) / 1000);
        }

        private static Object normalize(Object value) {
            if (value instanceof Timestamp timestamp) {
                return timestamp.toInstant().toString();
            }
            if (value instanceof java.sql.Date date) {
                return date.toLocalDate().toString();
            }
            if (value instanceof Time time) {
                return time.toLocalTime().toString();
            }
            return value;
        }

        private void disconnect() {
            try (Connection current = connection; PreparedStatement prepared = statement) {
                statement = null;
                connection = null;
            } catch (SQLException | RuntimeException ignored) {
                // Both closes were attempted. Keep driver details out of task diagnostics.
            }
        }

        @Override
        public void close() {
            disconnect();
            cache = null;
        }

        private record CacheEntry(Object[] row, long createdNanos) {
        }
    }
}

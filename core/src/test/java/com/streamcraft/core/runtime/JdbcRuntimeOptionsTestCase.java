package com.streamcraft.core.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineOperator;
import com.streamcraft.shared.jdbc.JdbcOptions;
import com.streamcraft.shared.jdbc.JdbcSinkConfigParser;
import com.streamcraft.shared.jdbc.JdbcSourceConfigParser;
import com.streamcraft.shared.jdbc.MysqlConnectorConfig;
import com.streamcraft.shared.jdbc.PostgresqlConnectorConfig;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransientException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class JdbcRuntimeOptionsTestCase {
    private final ObjectMapper mapper = new ObjectMapper();

    private ObjectNode base() {
        var config = mapper.createObjectNode().put("url", "jdbc:h2:mem:runtime_options").put("driver", "org.h2.Driver")
                .put("tablePath", "orders").put("table", "orders").put("maxRetries", 1)
                .put("queryTimeoutSeconds", 3).put("retryBackoffMillis", 0);
        config.putArray("fields").add("id").add("name").add("tenant");
        config.putArray("keyFields").add("tenant").add("id");
        config.putArray("primaryKeys").add("tenant").add("id");
        config.putObject("fieldMappings").put("id", "row.number").put("name", "row.customer");
        return config;
    }

    private DataEntity record(int id, String name) {
        return new DataEntity("1", 0L, Map.of("row", Map.of("number", id, "customer", name), "tenant", 7), Map.of());
    }

    @Test
    void mapsCompositeKeysAndUpdatesAndDeletesOnlyMatchingRowsAcrossDialects() throws Exception {
        for (var operator : List.of(PipelineOperator.JDBC_SINK, PipelineOperator.MYSQL_SINK, PipelineOperator.POSTGRESQL_SINK)) {
            String url = "jdbc:h2:mem:" + operator + ";MODE=MySQL;DATABASE_TO_LOWER=TRUE";
            try (var db = DriverManager.getConnection(url); var statement = db.createStatement()) {
                statement.execute("create table orders(id int, name varchar, tenant int, primary key(tenant, id))");
                statement.execute("insert into orders values(1,'keep',8)");
                for (String mode : List.of("INSERT", "UPDATE", "DELETE")) {
                    ObjectNode input = base().put("writeMode", mode);
                    var config = switch (operator) {
                        case MYSQL_SINK -> MysqlConnectorConfig.parseSink(input.put("url", "jdbc:mysql://localhost/db"),
                                IllegalArgumentException::new);
                        case POSTGRESQL_SINK -> PostgresqlConnectorConfig.parseSink(
                                input.put("url", "jdbc:postgresql://localhost/db"));
                        default -> JdbcSinkConfigParser.parse(input, IllegalArgumentException::new);
                    };
                    var sink = new JdbcSinkFactory.JdbcSinkFunction(config, DriverManager.getConnection(url), operator);
                    sink.open(null);
                    sink.invoke(record(1, mode), null);
                    if (mode.equals("UPDATE")) sink.invoke(record(2, "absent"), null);
                    sink.close();
                    try (var rows = statement.executeQuery("select name from orders order by tenant")) {
                        if (!mode.equals("DELETE")) {
                            assertTrue(rows.next());
                            assertEquals(mode, rows.getString(1));
                        }
                        assertTrue(rows.next());
                        assertEquals("keep", rows.getString(1));
                        assertFalse(rows.next());
                    }
                }
            }
        }
    }

    @Test
    void retriesOnlyAfterConfirmedRollbackAndNeverReplaysAnAmbiguousCommitOnClose() throws Exception {
        var config = JdbcSinkConfigParser.parse(base(), IllegalArgumentException::new);
        for (String fault : List.of("executeBatch", "commit", "rollback")) {
            try (var db = DriverManager.getConnection(config.url()); var sql = db.createStatement()) {
                sql.execute("create table orders(id int, name varchar, tenant int)");
                var writes = new AtomicInteger();
                Connection connection = wrap(Connection.class, DriverManager.getConnection(config.url()), (name, value) -> {
                    if (name.equals("prepareStatement")) {
                        PreparedStatement statement = (PreparedStatement) value;
                        return wrap(PreparedStatement.class, statement, (operation, result) -> {
                            if (operation.equals("executeBatch")) {
                                assertEquals(3, statement.getQueryTimeout());
                                if (writes.incrementAndGet() == 1 && !fault.equals("commit")) {
                                    throw new SQLTransientException("batch interrupted");
                                }
                            }
                            return result;
                        });
                    }
                    if (name.equals(fault)) throw new SQLTransientException("lost acknowledgement");
                    return value;
                });
                var sink = new JdbcSinkFactory.JdbcSinkFunction(config, connection);
                sink.open(null);
                sink.invoke(record(1, "first"), null);
                if (fault.equals("executeBatch")) {
                    sink.snapshotState(null);
                    assertEquals(2, writes.get());
                } else {
                    assertThrows(SQLException.class, () -> sink.snapshotState(null));
                    assertThrows(SQLException.class, () -> sink.snapshotState(null));
                }
                sink.close();
                assertTrue(connection.isClosed());
                assertEquals(fault.equals("executeBatch") ? 2 : 1, writes.get());
                try (var rows = sql.executeQuery("select count(*) from orders")) {
                    assertTrue(rows.next());
                    assertEquals(fault.equals("rollback") ? 0 : 1, rows.getInt(1));
                }
            }
        }
    }

    @Test
    void retriesFirstPageAndPropagatesSubsequentCursorFailureWithoutRestartingQuery() throws Exception {
        var source = JdbcSourceConfigParser.parse(base().put("url", "jdbc:stub:retry").put("pageSize", 1)
                .put("fetchSize", 8).put("query", "select x from system_range(1,5)"), IllegalArgumentException::new);
        var attempts = new AtomicInteger();
        Driver driver = stubDriver(source.url(), () -> {
            if (attempts.incrementAndGet() == 1) throw new SQLTransientException("unavailable");
            return wrap(Connection.class, DriverManager.getConnection("jdbc:h2:mem:source_retry"), (name, value) -> {
                if (!name.equals("prepareStatement")) return value;
                PreparedStatement statement = (PreparedStatement) value;
                return wrap(PreparedStatement.class, statement, (operation, result) -> {
                    if (!operation.equals("executeQuery")) return result;
                    assertEquals(3, statement.getQueryTimeout());
                    assertEquals(8, statement.getFetchSize());
                    AtomicInteger reads = new AtomicInteger();
                    return wrap(ResultSet.class, (ResultSet) result, (method, output) -> {
                        if (method.equals("next") && reads.incrementAndGet() == 3) throw new SQLTransientException();
                        return output;
                    });
                });
            });
        });
        DriverManager.registerDriver(driver);
        try (var fetcher = new JdbcRowFetcher(source)) {
            var split = JdbcSource.splitPlan(source).get(0);
            assertEquals(1, fetcher.fetch(split).rows().size());
            assertThrows(SQLTransientException.class, () -> fetcher.fetch(split));
            assertEquals(2, attempts.get());
        } finally {
            DriverManager.deregisterDriver(driver);
        }
    }

    @Test
    void enforcesPerConnectionDeadlineAndClosesLateConnections() throws Exception {
        var options = new JdbcOptions(100, 0, Map.of("ssl", "true"), 0, 0);
        var pg = JdbcConnections.properties("jdbc:postgresql://localhost/db", "user1", " password ", options, true);
        assertEquals("1", pg.getProperty("connectTimeout"));
        assertEquals("true", pg.getProperty("ssl"));
        assertEquals(" password ", pg.getProperty("password"));
        var mysql = JdbcConnections.properties("jdbc:mysql://localhost/db", "", "", options, true);
        assertEquals("100", mysql.getProperty("connectTimeout"));
        assertEquals("true", mysql.getProperty("useCursorFetch"));
        var closed = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        Driver driver = stubDriver("jdbc:stub:timeout", () -> {
            try {
                release.await(3, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                // Simulate a driver that still returns a connection after cancellation.
            }
            return wrap(Connection.class, DriverManager.getConnection("jdbc:h2:mem:late"), (name, result) -> {
                if (name.equals("close")) closed.countDown();
                return result;
            });
        });
        DriverManager.registerDriver(driver);
        try {
            assertThrows(SQLTimeoutException.class,
                    () -> JdbcConnections.open("jdbc:stub:timeout", "", "", options, false));
            release.countDown();
            assertTrue(closed.await(3, TimeUnit.SECONDS));
        } finally {
            release.countDown();
            DriverManager.deregisterDriver(driver);
        }
    }

    private static Driver stubDriver(String url, java.util.concurrent.Callable<Connection> connect) {
        return (Driver) Proxy.newProxyInstance(Driver.class.getClassLoader(), new Class<?>[] {Driver.class},
                (proxy, method, args) -> method.getName().equals("connect") && url.equals(args[0]) ? connect.call() : null);
    }

    @FunctionalInterface
    private interface AfterCall {
        Object apply(String name, Object value) throws SQLException;
    }

    private static <T> T wrap(Class<T> type, T delegate, AfterCall afterCall) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, (proxy, method, args) -> {
            try {
                return afterCall.apply(method.getName(), method.invoke(delegate, args));
            } catch (InvocationTargetException failure) {
                throw failure.getCause();
            }
        }));
    }
}

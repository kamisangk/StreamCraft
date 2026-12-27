package com.streamcraft.core.runtime;

import com.streamcraft.shared.jdbc.JdbcOptions;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransientException;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

final class JdbcConnections {
    private JdbcConnections() {
    }

    static Connection open(String url, String username, String password, JdbcOptions options, boolean source)
            throws SQLException, InterruptedException {
        Properties properties = properties(url, username, password, options, source);
        int timeout = options.connectionTimeoutMs();
        if (timeout == 0) {
            return DriverManager.getConnection(url, properties);
        }
        // DriverManager.setLoginTimeout is process-wide. Bound each connection separately, including generic drivers.
        CompletableFuture<Connection> result = new CompletableFuture<>();
        Thread connector = new Thread(() -> {
            try {
                Connection connection = DriverManager.getConnection(url, properties);
                if (!result.complete(connection)) {
                    connection.close();
                }
            } catch (Throwable failure) {
                result.completeExceptionally(failure);
            }
        }, "jdbc-connect");
        connector.setDaemon(true);
        connector.start();
        try {
            return result.get(timeout, TimeUnit.MILLISECONDS);
        } catch (ExecutionException failed) {
            Throwable cause = failed.getCause();
            if (cause instanceof SQLException sql) throw sql;
            if (cause instanceof Error error) throw error;
            throw new SQLException("JDBC connection failed.", cause);
        } catch (InterruptedException | TimeoutException failure) {
            // A driver can return after interruption, or complete just as get() times out.
            if (result.cancel(false)) {
                connector.interrupt();
            } else if (!result.isCompletedExceptionally()) {
                try {
                    result.join().close();
                } catch (SQLException closeFailure) {
                    failure.addSuppressed(closeFailure);
                }
            }
            if (failure instanceof InterruptedException interrupted) throw interrupted;
            throw new SQLTimeoutException("JDBC connection timed out after " + timeout + " ms.", failure);
        }
    }

    static Properties properties(String url, String username, String password, JdbcOptions options, boolean source) {
        Properties properties = new Properties();
        properties.putAll(options.connectionProperties());
        int timeout = options.connectionTimeoutMs();
        if (url.startsWith("jdbc:mysql:")) {
            if (source) properties.putIfAbsent("useCursorFetch", "true");
            if (timeout > 0) properties.putIfAbsent("connectTimeout", Integer.toString(timeout));
        } else if (url.startsWith("jdbc:postgresql:") && timeout > 0) {
            properties.putIfAbsent("connectTimeout", Long.toString((timeout + 999L) / 1000));
        }
        if (!username.isBlank()) properties.setProperty("user", username);
        if (!password.isEmpty()) properties.setProperty("password", password);
        return properties;
    }

    static boolean retry(SQLException failure, int retries, JdbcOptions options) throws InterruptedException {
        if (retries >= options.maxRetries() || Thread.currentThread().isInterrupted()) {
            return false;
        }
        String state = failure.getSQLState();
        if (!(failure instanceof SQLTransientException || failure instanceof SQLRecoverableException
                || state != null && (state.startsWith("08") || state.startsWith("40")))) {
            return false;
        }
        Thread.sleep(options.retryBackoffMillis());
        return true;
    }
}

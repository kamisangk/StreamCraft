package com.streamcraft.core.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.shared.jdbc.JdbcSourceConfig;
import java.lang.reflect.Proxy;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.core.io.InputStatus;
import org.junit.jupiter.api.Test;

class JdbcSourceRecoveryTest {

    private static SourceReaderContext context() {
        return (SourceReaderContext) Proxy.newProxyInstance(
                SourceReaderContext.class.getClassLoader(), new Class<?>[] {SourceReaderContext.class},
                (proxy, method, args) -> null);
    }

    @Test
    void wakesWaitingReaderOnAssignmentAndPropagatesWorkerFailure() throws Exception {
        var config = new JdbcSourceConfig("jdbc:h2:mem:missing", "org.h2.Driver", "", "",
                "select * from missing_table", "", JdbcSourceConfig.ReadMode.FULL,
                "", JdbcSourceConfig.CursorType.LONG, "", 1000, 10, 0, "", "");
        try (var reader = new JdbcSourceReader(context(), config)) {
            reader.start();
            var waiting = reader.isAvailable();
            assertFalse(waiting.isDone());
            assertEquals(InputStatus.NOTHING_AVAILABLE, reader.pollNext(null));
            reader.addSplits(JdbcSource.splitPlan(config));
            waiting.get(5, TimeUnit.SECONDS);
            var error = assertThrows(java.util.concurrent.ExecutionException.class, () -> reader.pollNext(null));
            assertTrue(error.getCause() instanceof java.sql.SQLException);
        }
    }

    @Test
    void mailboxAndCheckpointStayResponsiveWhileQueryIsBlocked() throws Exception {
        String url = "jdbc:h2:mem:blocked";
        var config = new JdbcSourceConfig(url, "org.h2.Driver", "", "",
                "select * from events for update", "", JdbcSourceConfig.ReadMode.FULL,
                "", JdbcSourceConfig.CursorType.LONG, "", 1000, 10, 0, "", "");
        try (var database = DriverManager.getConnection(url); var statement = database.createStatement();
                var reader = new JdbcSourceReader(context(), config)) {
            statement.execute("create table events(id bigint primary key)");
            statement.execute("insert into events values (1)");
            database.setAutoCommit(false);
            statement.execute("update events set id=2");
            reader.start();
            var splits = JdbcSource.splitPlan(config);
            reader.addSplits(splits);
            assertEquals(InputStatus.NOTHING_AVAILABLE, reader.pollNext(null));
            assertEquals(splits, reader.snapshotState(1));
            assertFalse(reader.isAvailable().isDone());
            database.commit();
            reader.isAvailable().get(5, TimeUnit.SECONDS);
            assertEquals(splits, reader.snapshotState(2));
        }
    }

    @Test
    void streamsLargeResultInBoundedPagesWithoutSkippingLookahead() throws Exception {
        var config = new JdbcSourceConfig("jdbc:h2:mem:pages", "org.h2.Driver", "", "",
                "select X as ID from SYSTEM_RANGE(1,10000) order by X", "", JdbcSourceConfig.ReadMode.FULL,
                "", JdbcSourceConfig.CursorType.LONG, "", 1000, 10, 0, "ID", "");
        var split = JdbcSource.splitPlan(config).get(0);
        try (var fetcher = new JdbcRowFetcher(config)) {
            long expected = 1;
            JdbcRowFetcher.Page page;
            do {
                page = fetcher.fetch(split);
                assertEquals(10, page.rows().size());
                for (var row : page.rows()) {
                    assertEquals(expected++, row.entity().fields().get("ID"));
                }
            } while (!page.finished());
            assertEquals(10001, expected);
        }
    }

    @Test
    void restoresFromLastCompleteGroupWithoutTieBreaker() throws Exception {
        checkRecovery("", "99", List.of(1L, 2L, 3L));
    }

    @Test
    void restoresFromIndividualRowWithTieBreaker() throws Exception {
        checkRecovery("ID", "100", List.of(2L, 3L));
    }

    private void checkRecovery(String idField, String expectedCursor, List<Long> expectedReplay) throws Exception {
        String url = "jdbc:h2:mem:recovery_" + idField;
        JdbcSourceConfig config = new JdbcSourceConfig(url, "org.h2.Driver", "", "",
                "select id, ts from events", "", JdbcSourceConfig.ReadMode.INCREMENTAL,
                "TS", JdbcSourceConfig.CursorType.LONG, "", 1000, 2, 1, idField, "");
        List<Long> ids = new ArrayList<>();
        @SuppressWarnings("unchecked")
        ReaderOutput<DataEntity> output = (ReaderOutput<DataEntity>) Proxy.newProxyInstance(
                ReaderOutput.class.getClassLoader(), new Class<?>[] {ReaderOutput.class}, (proxy, method, args) -> {
                    if (method.getName().equals("collect")) {
                        ids.add((Long) ((DataEntity) args[0]).fields().get("ID"));
                    }
                    return null;
                });
        try (var database = DriverManager.getConnection(url); var statement = database.createStatement()) {
            statement.execute("create table events (id bigint primary key, ts bigint)");
            statement.execute("insert into events values (0,99), (1,100), (2,100), (3,101)");
            List<JdbcSourceSplit> checkpoint;
            try (var reader = new JdbcSourceReader(context(), config)) {
                reader.start();
                reader.addSplits(JdbcSource.splitPlan(config));
                reader.isAvailable().get(5, TimeUnit.SECONDS);
                reader.pollNext(output);
                reader.isAvailable().get(5, TimeUnit.SECONDS);
                reader.pollNext(output);
                checkpoint = reader.snapshotState(1);
                assertEquals(expectedCursor, checkpoint.get(0).state().cursorValue());
                reader.isAvailable().get(5, TimeUnit.SECONDS);
                reader.pollNext(output);
                assertEquals("100", reader.snapshotState(2).get(0).state().cursorValue());
            }
            ids.clear();
            try (var restored = new JdbcSourceReader(context(), config)) {
                restored.start();
                restored.addSplits(checkpoint);
                for (int i = 0; i < expectedReplay.size(); i++) {
                    restored.isAvailable().get(5, TimeUnit.SECONDS);
                    restored.pollNext(output);
                }
                assertEquals(InputStatus.END_OF_INPUT, restored.pollNext(output));
                assertEquals(expectedReplay, ids.stream().sorted().toList());
            }
        }
    }
}

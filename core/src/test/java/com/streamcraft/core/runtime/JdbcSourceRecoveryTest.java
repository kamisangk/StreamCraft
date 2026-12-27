package com.streamcraft.core.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.shared.jdbc.JdbcSourceConfig;
import java.lang.reflect.Proxy;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.core.io.InputStatus;
import org.junit.jupiter.api.Test;

class JdbcSourceRecoveryTest {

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
        SourceReaderContext context = (SourceReaderContext) Proxy.newProxyInstance(
                SourceReaderContext.class.getClassLoader(), new Class<?>[] {SourceReaderContext.class},
                (proxy, method, args) -> null);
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
            try (var reader = new JdbcSourceReader(context, config)) {
                reader.start();
                reader.addSplits(JdbcSource.splitPlan(config));
                reader.pollNext(output);
                reader.pollNext(output);
                checkpoint = reader.snapshotState(1);
                assertEquals(expectedCursor, checkpoint.get(0).state().cursorValue());
                reader.pollNext(output);
                assertEquals("100", reader.snapshotState(2).get(0).state().cursorValue());
            }
            ids.clear();
            try (var restored = new JdbcSourceReader(context, config)) {
                restored.start();
                restored.addSplits(checkpoint);
                for (int i = 0; i < expectedReplay.size(); i++) {
                    restored.pollNext(output);
                }
                assertEquals(InputStatus.END_OF_INPUT, restored.pollNext(output));
                assertEquals(expectedReplay, ids.stream().sorted().toList());
            }
        }
    }
}

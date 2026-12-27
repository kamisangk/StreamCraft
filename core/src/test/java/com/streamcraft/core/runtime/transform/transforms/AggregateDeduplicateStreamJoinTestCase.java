package com.streamcraft.core.runtime.transform.transforms;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.model.PipelineNodeType;
import com.streamcraft.core.model.PipelineOperator;
import com.streamcraft.core.runtime.transform.TransformOutputs;
import com.streamcraft.shared.aggregation.AggregateConfigParser;
import com.streamcraft.shared.deduplication.DeduplicateConfig.LateDataStrategy;
import com.streamcraft.shared.deduplication.DeduplicateConfigParser;
import com.streamcraft.shared.streamjoin.StreamJoinConfigParser;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.legacy.SinkFunction;
import org.apache.flink.streaming.api.functions.source.legacy.SourceFunction;
import org.junit.jupiter.api.Test;

class AggregateDeduplicateStreamJoinTestCase {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final List<DataEntity> RESULTS = new CopyOnWriteArrayList<>();
    private static volatile CountDownLatch firstWindow;
    private static final String AGGREGATE = """
            {"timeMode":"EVENT_TIME","windowSize":1000,"timeUnit":"MILLISECONDS","watermarkDelay":0,
             "outputMode":"FLAT","aggregations":[{"function":"COUNT","outputField":"n"},
             {"function":"COLLECT_LIST","field":"v","outputField":"items"},
             {"function":"COLLECT_SET","field":"v","outputField":"unique"}]}
            """;
    private static final String DEDUPLICATE = """
            {"timeMode":"EVENT_TIME","eventTimeField":"ts","keyFields":["key"],"windowSeconds":1,
             "watermarkDelaySeconds":0,"lateDataStrategy":"DISCARD"}
            """;
    private static final String JOIN = """
            {"leftKeyField":"key","rightKeyField":"key","targetField":"right","timeMode":"EVENT_TIME",
             "windowBefore":10,"windowAfter":10}
            """;

    @Test
    void collectionLimitsApplyDuringAddAndMergeWithoutLimitingCount() throws Exception {
        var config = AggregateRuntimeConfig.from(AggregateConfigParser.parse(
                config(AGGREGATE).put("maxCollectSize", 2), IllegalArgumentException::new));
        var fn = new AggregateMetricSupport.MetricsAggregateFunction(config);
        var first = fn.add(row(0, "a"), fn.createAccumulator());
        var second = fn.createAccumulator();
        for (String value : List.of("a", "b", "c")) {
            fn.add(row(0, value), second);
        }
        assertEquals(List.of("a", "b"), second.metrics(config.aggregations()).get("items"));
        assertEquals(Map.of("n", 4L, "items", List.of("a", "a"), "unique", List.of("a", "b")),
                fn.merge(first, second).metrics(config.aggregations()));
    }

    @Test
    void eventWindowRefiresWithinAllowedSecondsEvenWhenWindowUnitIsMillis() throws Exception {
        var env = environment();
        var node = node(PipelineOperator.AGGREGATE, config(AGGREGATE).put("allowedLateness", 2));
        execute(env, new AggregateTransformFactory().apply(env.addSource(new LateSource()), node));
        assertEquals(List.of(1L, 2L), RESULTS.stream().map(DataEntity::fields)
                .filter(fields -> Long.valueOf(0).equals(fields.get("windowStart")))
                .map(fields -> fields.get("n")).toList());
    }

    @Test
    void onLateDataOverridesLegacySettingAndFailsAfterWindowCloses() throws Exception {
        var config = config(DEDUPLICATE).put("idleTimeoutSeconds", 2);
        assertEquals(LateDataStrategy.DISCARD,
                DeduplicateConfigParser.parse(config, IllegalArgumentException::new).lateDataStrategy());
        var env = environment();
        var node = node(PipelineOperator.DEDUPLICATE, config.put("onLateData", "FAIL"));
        var output = new DeduplicateTransformFactory().apply(env.addSource(new LateSource()), node);
        assertFailure(env, output, "DEDUPLICATE onLateData=FAIL");
    }

    @Test
    void joinLimitCountsBothInputsForSameKey() throws Exception {
        var env = environment();
        var node = node(PipelineOperator.STREAM_JOIN,
                config(JOIN).put("idleTimeoutSeconds", 2).put("maxRecordsPerKey", 1));
        var output = new StreamJoinTransformFactory().apply(Map.of(
                "left", env.fromData(row(0, "a")), "right", env.fromData(row(0, "b"))), node);
        assertFailure(env, output, "maxRecordsPerKey=1");
        assertTrue(RESULTS.isEmpty());
    }

    @Test
    void joinDropsClosedWindowsOnBothSidesBeforeReservingCapacity() throws Exception {
        var env = environment();
        var config = config(JOIN).put("timeUnit", "MILLISECONDS").put("watermarkDelay", 0)
                .put("windowBefore", 200).put("windowAfter", 100).put("lateDataStrategy", "DROP")
                .put("maxRecordsPerKey", 2);
        var output = new StreamJoinTransformFactory().apply(Map.of(
                "left", env.addSource(new JoinSource(true)), "right", env.addSource(new JoinSource(false))),
                node(PipelineOperator.STREAM_JOIN, config));
        execute(env, output);
        assertEquals(List.of("clock-left", "left", "marker", "open-left"), RESULTS.stream()
                .map(row -> row.fields().get("v").toString()).sorted().toList());
        assertEquals(List.of("open-right", "right"), RESULTS.stream()
                .map(row -> row.fields().get("right")).filter(Map.class::isInstance)
                .map(right -> ((Map<?, ?>) right).get("v").toString()).sorted().toList());
    }

    private static final class JoinSource implements SourceFunction<DataEntity> {
        private final boolean left;

        private JoinSource(boolean left) {
            this.left = left;
        }

        @Override
        public void run(SourceContext<DataEntity> ctx) throws Exception {
            if (left) {
                ctx.collect(row(900, "marker").withField("key", "marker"));
            }
            ctx.collect(row(1000, left ? "left" : "right").withField("key", left ? "a" : "b"));
            String clock = left ? "clock-left" : "clock-right";
            ctx.collect(row(1001, clock).withField("key", clock));
            // The unmatched marker is emitted only after both input watermarks reach 1000.
            if (!firstWindow.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Join did not advance");
            }
            if (left) {
                ctx.collect(row(900, "late-keyless").withoutField("key"));
            }
            String key = left ? "b" : "a";
            long closed = left ? 900 : 800;
            ctx.collect(row(closed, "late").withField("key", key));
            ctx.collect(row(closed + 1, left ? "open-left" : "open-right").withField("key", key));
        }

        @Override
        public void cancel() {
            firstWindow.countDown();
        }
    }

    @Test
    void timeOptionsMustFitInMilliseconds() throws Exception {
        long maxHours = Long.MAX_VALUE / 3_600_000L;
        var join = config(JOIN).put("timeUnit", "HOURS").put("windowBefore", maxHours);
        var aggregate = config(AGGREGATE).put("timeUnit", "HOURS").put("windowSize", maxHours);
        assertEquals(maxHours, StreamJoinConfigParser.parse(join, IllegalArgumentException::new).windowBefore());
        assertEquals(maxHours, AggregateConfigParser.parse(aggregate, IllegalArgumentException::new).windowSize());
        for (String field : List.of("windowBefore", "windowAfter", "watermarkDelay")) {
            assertThrows(IllegalArgumentException.class, () -> StreamJoinConfigParser.parse(
                    join.deepCopy().put(field, maxHours + 1), IllegalArgumentException::new));
        }
        for (String field : List.of("windowSize", "watermarkDelay")) {
            assertThrows(IllegalArgumentException.class, () -> AggregateConfigParser.parse(
                    aggregate.deepCopy().put(field, maxHours + 1), IllegalArgumentException::new));
        }
        long overflowSeconds = Long.MAX_VALUE / 1000 + 1;
        for (String field : List.of("ttlSeconds", "windowSeconds", "watermarkDelaySeconds")) {
            var dedup = config(DEDUPLICATE).put(field, overflowSeconds);
            if (field.equals("ttlSeconds")) {
                dedup.put("timeMode", "PROCESSING_TIME");
            }
            assertThrows(IllegalArgumentException.class, () -> DeduplicateConfigParser.parse(
                    dedup, IllegalArgumentException::new));
        }
    }

    @Test
    void aggregateSecondsCannotWrapIntoAnUnrelatedEventWindow() throws Exception {
        var aggregate = config(AGGREGATE).put("eventTimeField", "ts").put("eventTimeUnit", "SECONDS");
        var runtime = AggregateRuntimeConfig.from(AggregateConfigParser.parse(aggregate, IllegalArgumentException::new));
        var assigner = AggregateTimeSupport.watermarkStrategy(runtime).createTimestampAssigner(null);
        assertEquals(-2000L, assigner.extractTimestamp(row(-2, "valid"), 0));
        assertThrows(ArithmeticException.class, () -> assigner.extractTimestamp(row(Long.MAX_VALUE, "overflow"), 0));
    }

    @Test
    void joinWindowBoundsDoNotWrapAtEitherEndOfTheTimestampRange() throws Exception {
        var env = environment();
        var node = node(PipelineOperator.STREAM_JOIN, config(JOIN).put("timeUnit", "MILLISECONDS"));
        var early = row(Long.MIN_VALUE + 5, "early").withField("key", "early");
        var late = row(Long.MAX_VALUE - 5, "late").withField("key", "late");
        execute(env, new StreamJoinTransformFactory().apply(Map.of(
                "left", env.fromData(early, late), "right", env.fromData(early, late)), node));
        assertEquals(2, RESULTS.size());
        assertTrue(RESULTS.stream().allMatch(record -> record.fields().containsKey("right")));
    }

    @Test
    void parsersRejectInvalidLimitsAndPolicies() throws Exception {
        var aggregate = config(AGGREGATE);
        var dedup = config(DEDUPLICATE);
        var join = config(JOIN);
        for (String field : List.of("allowedLateness", "maxCollectSize")) {
            assertThrows(IllegalArgumentException.class, () -> AggregateConfigParser.parse(
                    aggregate.deepCopy().put(field, -1), IllegalArgumentException::new));
        }
        for (String field : List.of("idleTimeoutSeconds", "maxRecordsPerKey")) {
            assertThrows(IllegalArgumentException.class, () -> StreamJoinConfigParser.parse(
                    join.deepCopy().put(field, -1), IllegalArgumentException::new));
        }
        assertThrows(IllegalArgumentException.class, () -> DeduplicateConfigParser.parse(
                dedup.deepCopy().put("idleTimeoutSeconds", -1), IllegalArgumentException::new));
        assertThrows(IllegalArgumentException.class, () -> StreamJoinConfigParser.parse(
                join.put("lateDataStrategy", "unknown"), IllegalArgumentException::new));
        assertThrows(IllegalArgumentException.class, () -> DeduplicateConfigParser.parse(
                dedup.put("onLateData", "unknown"), IllegalArgumentException::new));
    }

    private static ObjectNode config(String json) throws Exception {
        return (ObjectNode) JSON.readTree(json);
    }

    private static DataEntity row(long ts, String value) {
        return new DataEntity(value, ts, Map.of("key", "k", "v", value, "ts", ts), Map.of());
    }

    private static PipelineNode node(PipelineOperator operator, ObjectNode config) {
        return new PipelineNode("test", operator.name(), PipelineNodeType.TRANSFORM, operator, config);
    }

    private static StreamExecutionEnvironment environment() {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.getConfig().setAutoWatermarkInterval(5);
        RESULTS.clear();
        firstWindow = new CountDownLatch(1);
        return env;
    }

    private static void execute(StreamExecutionEnvironment env, TransformOutputs output) throws Exception {
        output.streamsByPort().get("records").addSink(new SinkFunction<>() {
            @Override
            public void invoke(DataEntity value, Context context) {
                RESULTS.add(value);
                firstWindow.countDown();
            }
        });
        env.execute();
    }

    private static void assertFailure(StreamExecutionEnvironment env, TransformOutputs output, String expected) {
        Throwable cause = assertThrows(Exception.class, () -> execute(env, output));
        while (cause.getCause() != null) {
            cause = cause.getCause();
        }
        assertTrue(cause.getMessage().contains(expected), cause.toString());
    }

    private static final class LateSource implements SourceFunction<DataEntity> {
        @Override
        public void run(SourceContext<DataEntity> ctx) throws Exception {
            ctx.collect(row(0, "first"));
            ctx.collect(row(2000, "next"));
            if (!firstWindow.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("First window did not fire");
            }
            ctx.collect(row(500, "late"));
        }

        @Override
        public void cancel() {
            firstWindow.countDown();
        }
    }
}

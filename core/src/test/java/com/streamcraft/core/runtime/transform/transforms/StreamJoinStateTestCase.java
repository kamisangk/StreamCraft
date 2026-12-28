package com.streamcraft.core.runtime.transform.transforms;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.model.PipelineNodeType;
import com.streamcraft.core.model.PipelineOperator;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.common.functions.util.ListCollector;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.streaming.api.TimeDomain;
import org.apache.flink.streaming.api.TimerService;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.streaming.api.operators.co.KeyedCoProcessOperator;
import org.apache.flink.streaming.api.transformations.TwoInputTransformation;
import org.apache.flink.util.OutputTag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class StreamJoinStateTestCase {

    @ParameterizedTest
    @ValueSource(strings = {"LEFT", "INNER"})
    void probesHotKeyOnceAndOnlyWritesNewLeftMatches(String joinType) throws Exception {
        var left = new CountingListState();
        var fn = openJoin(joinType, left);
        var timers = new EventTimers();
        var context = fn.new OnTimerContext() {
            @Override public TimeDomain timeDomain() { return TimeDomain.EVENT_TIME; }
            @Override public String getCurrentKey() { return "hot"; }
            @Override public Long timestamp() { return timers.currentWatermark(); }
            @Override public TimerService timerService() { return timers; }
            @Override public <X> void output(OutputTag<X> tag, X value) { throw new AssertionError(tag); }
        };
        var results = new ArrayList<DataEntity>();
        var out = new ListCollector<>(results);
        int size = 10_000;
        for (int i = 0; i < size; i++) {
            fn.processElement1(row(i), context, out);
        }
        left.resetCounts();

        int expectedWrites = joinType.equals("LEFT") ? 1 : 0;
        var matched = IntStream.rangeClosed(900, 8100).boxed().toList();
        for (int probe = 1; probe <= 2; probe++) {
            fn.processElement2(row(4500), context, out);
            assertEquals(matched, results.stream().map(r -> r.fields().get("second")).toList());
            assertEquals(expectedWrites, left.writes);
            assertEquals(probe, left.reads);
            assertEquals(probe * size, left.visits);
            results.clear();
        }
        fn.processElement2(row(20_000), context, out);
        assertEquals(0, results.size());
        assertEquals(expectedWrites, left.writes);
        assertEquals(3, left.reads);
        assertEquals(3 * size, left.visits);

        timers.watermark = Long.MAX_VALUE;
        fn.onTimer(timers.watermark, context, out);
        var unmatched = IntStream.range(0, size).filter(i -> i < 900 || i > 8100).boxed().toList();
        assertEquals(joinType.equals("LEFT") ? unmatched : List.of(),
                results.stream().map(r -> r.fields().get("second")).toList());
    }

    private static DataEntity row(int second) {
        return new DataEntity("row-" + second, second * 1000L, Map.of("key", "hot", "second", second), Map.of());
    }

    @SuppressWarnings("unchecked")
    private static KeyedCoProcessFunction<String, DataEntity, DataEntity, DataEntity> openJoin(
            String joinType, CountingListState left) throws Exception {
        var config = new ObjectMapper().createObjectNode()
                .put("leftKeyField", "key").put("rightKeyField", "key").put("targetField", "right")
                .put("joinType", joinType).put("timeMode", "EVENT_TIME").put("timeUnit", "SECONDS")
                .put("windowBefore", 3600).put("windowAfter", 3600);
        var node = new PipelineNode("join", "join", PipelineNodeType.TRANSFORM, PipelineOperator.STREAM_JOIN, config);
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        var stream = new StreamJoinTransformFactory().apply(Map.of(
                "left", env.fromData(row(0)), "right", env.fromData(row(0))), node).streamsByPort().get("records");
        var transform = (TwoInputTransformation<DataEntity, DataEntity, DataEntity>) stream.getTransformation();
        var fn = ((KeyedCoProcessOperator<String, DataEntity, DataEntity, DataEntity>) transform.getOperator())
                .getUserFunction();
        var right = new CountingListState();
        fn.setRuntimeContext((RuntimeContext) Proxy.newProxyInstance(RuntimeContext.class.getClassLoader(),
                new Class<?>[]{RuntimeContext.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "getListState" -> switch (((ListStateDescriptor<?>) args[0]).getName()) {
                        case "stream-join-left" -> left;
                        case "stream-join-right" -> right;
                        default -> throw new AssertionError(args[0]);
                    };
                    case "getState" -> new LongState();
                    default -> throw new AssertionError(method);
                }));
        fn.open(null);
        return fn;
    }

    private static final class CountingListState implements ListState<Object> {
        private List<Object> rows = new ArrayList<>();
        private int reads;
        private int visits;
        private int writes;

        void resetCounts() {
            reads = 0;
            visits = 0;
            writes = 0;
        }

        @Override
        public Iterable<Object> get() {
            reads++;
            return () -> rows.stream().peek(row -> visits++).iterator();
        }

        @Override
        public void update(List<Object> values) {
            writes++;
            rows = new ArrayList<>(values);
        }

        @Override public void add(Object value) { rows.add(value); }
        @Override public void addAll(List<Object> values) { rows.addAll(values); }
        @Override public void clear() { rows.clear(); }
    }

    private static final class LongState implements ValueState<Long> {
        private Long value;
        @Override public Long value() { return value; }
        @Override public void update(Long value) { this.value = value; }
        @Override public void clear() { value = null; }
    }

    private static final class EventTimers implements TimerService {
        private long watermark = Long.MIN_VALUE;
        @Override public long currentWatermark() { return watermark; }
        @Override public void registerEventTimeTimer(long time) {}
        @Override public void deleteEventTimeTimer(long time) {}
        @Override public long currentProcessingTime() { throw new AssertionError(); }
        @Override public void registerProcessingTimeTimer(long time) { throw new AssertionError(); }
        @Override public void deleteProcessingTimeTimer(long time) { throw new AssertionError(); }
    }
}

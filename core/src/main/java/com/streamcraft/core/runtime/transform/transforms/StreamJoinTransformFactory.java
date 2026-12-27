package com.streamcraft.core.runtime.transform.transforms;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.runtime.transform.TransformFactory;
import com.streamcraft.core.runtime.transform.TransformOutputs;
import com.streamcraft.shared.fields.FieldPathSupport;
import com.streamcraft.shared.port.RuntimePortContract;
import com.streamcraft.shared.streamjoin.StreamJoinConfig;
import com.streamcraft.shared.streamjoin.StreamJoinConfig.JoinType;
import com.streamcraft.shared.streamjoin.StreamJoinConfig.MissingStrategy;
import com.streamcraft.shared.streamjoin.StreamJoinConfig.TimeMode;
import com.streamcraft.shared.streamjoin.StreamJoinConfig.TimeUnit;
import com.streamcraft.shared.streamjoin.StreamJoinConfigParser;
import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.TimerService;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

public class StreamJoinTransformFactory implements TransformFactory {

    @Override
    public TransformOutputs apply(DataStream<DataEntity> input, PipelineNode node) {
        throw new IllegalArgumentException("STREAM_JOIN requires left and right input ports.");
    }

    @Override
    public TransformOutputs apply(Map<String, DataStream<DataEntity>> inputsByPort, PipelineNode node) {
        StreamJoinRuntimeConfig config = StreamJoinRuntimeConfig.from(
                StreamJoinConfigParser.parse(node.config(), IllegalArgumentException::new));
        DataStream<DataEntity> left = TransformFactory.requireInput(
                inputsByPort, RuntimePortContract.LEFT_PORT);
        DataStream<DataEntity> right = TransformFactory.requireInput(
                inputsByPort, RuntimePortContract.RIGHT_PORT);

        if (config.timeMode() == TimeMode.EVENT_TIME) {
            WatermarkStrategy<DataEntity> watermarkStrategy = WatermarkStrategy
                    .<DataEntity>forBoundedOutOfOrderness(Duration.ofMillis(config.watermarkDelayMillis()))
                    .withTimestampAssigner((SerializableTimestampAssigner<DataEntity>)
                            (element, recordTimestamp) -> element.timestamp());
            if (config.idleTimeoutSeconds() > 0) {
                watermarkStrategy = watermarkStrategy.withIdleness(Duration.ofSeconds(config.idleTimeoutSeconds()));
            }
            left = left.assignTimestampsAndWatermarks(watermarkStrategy);
            right = right.assignTimestampsAndWatermarks(watermarkStrategy);
        }

        KeyedStream<DataEntity, String> keyedLeft = left.keyBy(new JoinKeySelector(config.leftKeyField()));
        KeyedStream<DataEntity, String> keyedRight = right.keyBy(new JoinKeySelector(config.rightKeyField()));

        DataStream<DataEntity> joined = keyedLeft
                .connect(keyedRight)
                .process(new StreamJoinFunction(node.id(), config))
                .name("stream-join-" + node.id());
        return TransformOutputs.single(joined);
    }

    private static long toMillis(long value, TimeUnit unit) {
        return switch (unit) {
            case MILLISECONDS -> value;
            case SECONDS -> value * 1000L;
            case MINUTES -> value * 60_000L;
            case HOURS -> value * 3_600_000L;
        };
    }

    private record StreamJoinRuntimeConfig(
            String leftKeyField,
            String rightKeyField,
            String targetField,
            JoinType joinType,
            MissingStrategy missingStrategy,
            boolean overwriteTargetField,
            TimeMode timeMode,
            long windowBeforeMillis,
            long windowAfterMillis,
            long watermarkDelayMillis,
            long idleTimeoutSeconds,
            long maxRecordsPerKey) implements Serializable {

        private static final long serialVersionUID = 1L;

        private static StreamJoinRuntimeConfig from(StreamJoinConfig config) {
            return new StreamJoinRuntimeConfig(
                    config.leftKeyField(),
                    config.rightKeyField(),
                    config.targetField(),
                    config.joinType(),
                    config.missingStrategy(),
                    config.overwriteTargetField(),
                    config.timeMode(),
                    toMillis(config.windowBefore(), config.timeUnit()),
                    toMillis(config.windowAfter(), config.timeUnit()),
                    toMillis(config.watermarkDelay(), config.timeUnit()),
                    config.idleTimeoutSeconds(),
                    config.maxRecordsPerKey());
        }
    }

    private static final class JoinKeySelector implements KeySelector<DataEntity, String> {

        private static final long serialVersionUID = 1L;
        private final String fieldPath;

        private JoinKeySelector(String fieldPath) {
            this.fieldPath = fieldPath;
        }

        @Override
        public String getKey(DataEntity entity) {
            FieldPathSupport.Lookup lookup = FieldPathSupport.lookup(entity.fields(), fieldPath);
            return lookup.found() && lookup.value() != null ? String.valueOf(lookup.value()) : "";
        }
    }

    private static final class StreamJoinFunction extends KeyedCoProcessFunction<String, DataEntity, DataEntity, DataEntity> {

        private static final long serialVersionUID = 1L;

        private final String nodeId;
        private final StreamJoinRuntimeConfig config;

        private transient ListState<BufferedJoinRecord> leftState;
        private transient ListState<BufferedJoinRecord> rightState;
        private transient ValueState<Long> leftExpiry;
        private transient ValueState<Long> rightExpiry;
        private transient ValueState<Long> bufferedCount;

        private StreamJoinFunction(String nodeId, StreamJoinRuntimeConfig config) {
            this.nodeId = nodeId;
            this.config = config;
        }

        @Override
        public void open(OpenContext openContext) {
            leftState = getRuntimeContext().getListState(new ListStateDescriptor<>(
                    "stream-join-left",
                    TypeInformation.of(new TypeHint<BufferedJoinRecord>() {
                    })));
            rightState = getRuntimeContext().getListState(new ListStateDescriptor<>(
                    "stream-join-right",
                    TypeInformation.of(new TypeHint<BufferedJoinRecord>() {
                    })));
            leftExpiry = getRuntimeContext().getState(new ValueStateDescriptor<>("stream-join-left-expiry", Long.class));
            rightExpiry = getRuntimeContext().getState(new ValueStateDescriptor<>("stream-join-right-expiry", Long.class));
            if (config.maxRecordsPerKey() > 0) {
                bufferedCount = getRuntimeContext().getState(new ValueStateDescriptor<>("stream-join-count", Long.class));
            }
        }

        @Override
        public void processElement1(DataEntity left, Context context, Collector<DataEntity> out) throws Exception {
            long referenceTime = referenceTime(left, context);
            long expiry = referenceTime + config.windowAfterMillis();
            if (windowClosed(expiry, context)) {
                return;
            }
            String joinKey = key(left, config.leftKeyField());
            if (joinKey.isBlank()) {
                emitUnmatchedImmediately(left, out);
                return;
            }

            reserveRecord(joinKey);
            BufferedJoinRecord currentLeft = BufferedJoinRecord.left(left, referenceTime, expiry);
            boolean matched = false;
            for (BufferedJoinRecord rightRecord : rightState.get()) {
                if (!matches(currentLeft.timestamp(), rightRecord.timestamp())) {
                    continue;
                }
                matched = true;
                out.collect(join(left, rightRecord.entity()));
            }
            append(leftState, leftExpiry, currentLeft.withMatched(matched), context.timerService());
        }

        @Override
        public void processElement2(DataEntity right, Context context, Collector<DataEntity> out) throws Exception {
            long referenceTime = referenceTime(right, context);
            long expiry = referenceTime + config.windowBeforeMillis();
            if (windowClosed(expiry, context)) {
                return;
            }
            String joinKey = key(right, config.rightKeyField());
            if (joinKey.isBlank()) {
                return;
            }

            reserveRecord(joinKey);
            boolean markMatches = false;
            for (BufferedJoinRecord leftRecord : leftState.get()) {
                if (matches(leftRecord.timestamp(), referenceTime)) {
                    out.collect(join(leftRecord.entity(), right));
                    markMatches |= config.joinType() == JoinType.LEFT && !leftRecord.matched();
                }
            }
            if (markMatches) {
                // Only LEFT joins need a persisted match flag, and only on the first match.
                List<BufferedJoinRecord> updated = new ArrayList<>();
                for (BufferedJoinRecord record : leftState.get()) {
                    updated.add(!record.matched() && matches(record.timestamp(), referenceTime)
                            ? record.withMatched(true) : record);
                }
                leftState.update(updated);
            }
            append(rightState, rightExpiry, BufferedJoinRecord.right(right, referenceTime, expiry), context.timerService());
        }

        private void reserveRecord(String joinKey) throws Exception {
            if (bufferedCount == null) {
                return;
            }
            Long indexed = bufferedCount.value();
            long count = 0;
            if (indexed != null) {
                count = indexed;
            } else {
                // A restored checkpoint can contain records from before the limit was enabled.
                for (BufferedJoinRecord ignored : leftState.get()) {
                    count++;
                }
                for (BufferedJoinRecord ignored : rightState.get()) {
                    count++;
                }
            }
            if (count >= config.maxRecordsPerKey()) {
                throw new IllegalStateException("STREAM_JOIN %s exceeded maxRecordsPerKey=%d for key '%s' (left + right)"
                        .formatted(nodeId, config.maxRecordsPerKey(), joinKey));
            }
            bufferedCount.update(count + 1);
        }

        private void append(ListState<BufferedJoinRecord> state, ValueState<Long> nextExpiry,
                BufferedJoinRecord record, TimerService timers) throws Exception {
            long deadline = record.expireAt();
            Long earliest = nextExpiry.value();
            if (earliest == null) {
                // Checkpoints created before the expiry index can already contain records and timers.
                for (BufferedJoinRecord existing : state.get()) {
                    deadline = Math.min(deadline, existing.expireAt());
                }
            }
            state.add(record);
            if (earliest == null || deadline < earliest) {
                scheduleExpiry(timers, nextExpiry, deadline);
            }
        }

        @Override
        public void onTimer(long timestamp, OnTimerContext context, Collector<DataEntity> out) throws Exception {
            TimerService timers = context.timerService();
            long cutoff = config.timeMode() == TimeMode.EVENT_TIME
                    ? timers.currentWatermark() : timers.currentProcessingTime();
            expire(leftState, leftExpiry, cutoff, context, out);
            expire(rightState, rightExpiry, cutoff, context, out);
        }

        private void expire(ListState<BufferedJoinRecord> state, ValueState<Long> nextExpiry, long timestamp,
                OnTimerContext context, Collector<DataEntity> out) throws Exception {
            Long earliest = nextExpiry.value();
            if (earliest != null && earliest > timestamp) {
                return;
            }
            List<BufferedJoinRecord> retained = new ArrayList<>();
            Long next = null;
            long expired = 0;
            for (BufferedJoinRecord record : state.get()) {
                if (record.expireAt() > timestamp) {
                    retained.add(record);
                    if (next == null || record.expireAt() < next) {
                        next = record.expireAt();
                    }
                } else {
                    expired++;
                    if (config.joinType() == JoinType.LEFT && !record.matched()) {
                        out.collect(unmatched(record.entity()));
                    }
                }
            }
            if (expired > 0) {
                state.update(retained);
                Long count = bufferedCount == null ? null : bufferedCount.value();
                if (count != null) {
                    if (count == expired) {
                        bufferedCount.clear();
                    } else {
                        bufferedCount.update(count - expired);
                    }
                }
            }
            nextExpiry.clear();
            if (next != null) {
                scheduleExpiry(context.timerService(), nextExpiry, next);
            }
        }

        private boolean windowClosed(long expiry, Context context) {
            return config.timeMode() == TimeMode.EVENT_TIME && expiry <= context.timerService().currentWatermark();
        }

        private long referenceTime(DataEntity entity, Context context) {
            return config.timeMode() == TimeMode.EVENT_TIME
                    ? entity.timestamp()
                    : context.timerService().currentProcessingTime();
        }

        private String key(DataEntity entity, String fieldPath) {
            FieldPathSupport.Lookup lookup = FieldPathSupport.lookup(entity.fields(), fieldPath);
            return lookup.found() && lookup.value() != null ? String.valueOf(lookup.value()) : "";
        }

        private void scheduleExpiry(TimerService timers, ValueState<Long> nextExpiry, long timestamp) throws Exception {
            nextExpiry.update(timestamp);
            // Timers are shared by both sides of a key. An earlier insertion must not delete the other side's timer.
            if (config.timeMode() == TimeMode.EVENT_TIME) {
                timers.registerEventTimeTimer(timestamp);
            } else {
                timers.registerProcessingTimeTimer(timestamp);
            }
        }

        private boolean matches(long leftTimestamp, long rightTimestamp) {
            long lowerBound = leftTimestamp - config.windowBeforeMillis();
            long upperBound = leftTimestamp + config.windowAfterMillis();
            return rightTimestamp >= lowerBound && rightTimestamp <= upperBound;
        }

        private DataEntity join(DataEntity left, DataEntity right) {
            if (!config.overwriteTargetField() && FieldPathSupport.lookup(left.fields(), config.targetField()).found()) {
                return withHeaders(new DataEntity(
                        "stream-join:%s:%s:%s".formatted(nodeId, left.id(), right.id()),
                        Math.max(left.timestamp(), right.timestamp()),
                        left.fields(),
                        left.headers()));
            }

            Map<String, Object> joinedFields = new LinkedHashMap<>(left.fields());
            DataEntity base = new DataEntity(
                    "stream-join:%s:%s:%s".formatted(nodeId, left.id(), right.id()),
                    Math.max(left.timestamp(), right.timestamp()),
                    joinedFields,
                    left.headers());
            return withHeaders(base.withField(config.targetField(), new LinkedHashMap<>(right.fields())));
        }

        private DataEntity unmatched(DataEntity entity) {
            if (config.missingStrategy() == MissingStrategy.KEEP_ORIGINAL) {
                return withHeaders(entity);
            }
            if (!config.overwriteTargetField() && FieldPathSupport.lookup(entity.fields(), config.targetField()).found()) {
                return withHeaders(entity);
            }
            return withHeaders(entity.withField(config.targetField(), null));
        }

        private void emitUnmatchedImmediately(DataEntity entity, Collector<DataEntity> out) {
            if (config.joinType() == JoinType.LEFT) {
                out.collect(unmatched(entity));
            }
        }

        private DataEntity withHeaders(DataEntity entity) {
            Map<String, String> headers = new LinkedHashMap<>(entity.headers());
            headers.put("operator", "STREAM_JOIN");
            headers.put("nodeId", nodeId);
            headers.put("joinType", config.joinType().name());
            return new DataEntity(entity.id(), entity.timestamp(), entity.fields(), headers);
        }

    }

    private record BufferedJoinRecord(
            DataEntity entity,
            long timestamp,
            long expireAt,
            boolean matched) implements Serializable {

        private static final long serialVersionUID = 1L;

        private static BufferedJoinRecord left(DataEntity entity, long timestamp, long expireAt) {
            return new BufferedJoinRecord(entity, timestamp, expireAt, false);
        }

        private static BufferedJoinRecord right(DataEntity entity, long timestamp, long expireAt) {
            return new BufferedJoinRecord(entity, timestamp, expireAt, true);
        }

        private BufferedJoinRecord withMatched(boolean matched) {
            return new BufferedJoinRecord(entity, timestamp, expireAt, matched);
        }
    }
}

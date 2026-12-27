package com.streamcraft.core.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.function.BiConsumer;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

class KafkaSourceOptionsTestCase {

    @Test
    void preservesDefaultConsumerSettings() throws Exception {
        KafkaSourceConfig config = KafkaSourceConfig.from(new ObjectMapper().readTree("""
                {"bootstrapServers":"broker:9092","topics":["orders"],"groupId":"workers","consumeMode":"earliest"}
                """));
        assertEquals(30_000, config.options().partitionDiscoveryIntervalMs());
        var properties = new KafkaSourceFetcher(config).consumerProperties();
        assertEquals("read_uncommitted", properties.getProperty("isolation.level"));
        assertEquals("500", properties.getProperty("max.poll.records"));
        assertEquals("52428800", properties.getProperty("fetch.max.bytes"));
    }

    @Test
    void appliesConsumerSettingsWithoutResettingExplicitTimestampOffsets() throws Exception {
        KafkaSourceConfig config = KafkaSourceConfig.from(new ObjectMapper().readTree("""
                {"bootstrapServers":"broker:9092","topics":["orders"],"groupId":"workers",
                 "consumeMode":"timestamp","startupTimestampMillis":1715000000123,
                 "isolationLevel":"READ_COMMITTED","maxPollRecords":2000,"fetchMaxBytes":1048576}
                """));
        assertEquals(1715000000123L, config.options().startupTimestampMillis());
        var properties = new KafkaSourceFetcher(config).consumerProperties();
        assertEquals("none", properties.getProperty("auto.offset.reset"));
        assertEquals("false", properties.getProperty("enable.auto.commit"));
        assertEquals("read_committed", properties.getProperty("isolation.level"));
        assertEquals("2000", properties.getProperty("max.poll.records"));
        assertEquals("1048576", properties.getProperty("fetch.max.bytes"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void timestampDiscoveryKeepsRestoredProgressAndInitializesOnlyNewSplits() throws Exception {
        KafkaSourceConfig config = KafkaSourceConfig.from(new ObjectMapper().readTree("""
                {"bootstrapServers":"broker:9092","topics":["orders"],"groupId":"workers",
                 "consumeMode":"timestamp","startupTimestampMillis":0,"partitionDiscoveryIntervalMs":4500}
                """));
        KafkaPartitionSplit restored = new KafkaPartitionSplit("orders", 0, 16);
        KafkaPartitionSplit added = new KafkaPartitionSplit("orders", 2, 5);
        KafkaMetadataClient metadata = new KafkaMetadataClient() {
            @Override
            public List<KafkaPartitionSplit> discover(KafkaSourceConfig source) {
                return List.of(new KafkaPartitionSplit("orders", 0, 100), new KafkaPartitionSplit("orders", 1, 10), added);
            }

            @Override
            public void close() {}
        };
        var context = (SplitEnumeratorContext<KafkaPartitionSplit>) Proxy.newProxyInstance(
                SplitEnumeratorContext.class.getClassLoader(), new Class<?>[]{SplitEnumeratorContext.class},
                (proxy, method, args) -> {
                    if ("registeredReaders".equals(method.getName())) {
                        return Map.of();
                    }
                    assertEquals("callAsync", method.getName());
                    assertEquals(4500L, args[3]);
                    var discover = (Callable<List<KafkaPartitionSplit>>) args[0];
                    var callback = (BiConsumer<List<KafkaPartitionSplit>, Throwable>) args[1];
                    callback.accept(discover.call(), null);
                    return null;
                });
        var state = new KafkaEnumeratorState(List.of(restored), Set.of(restored.splitId(), "orders-1"));
        try (var enumerator = new KafkaSplitEnumerator(context, config, metadata, state)) {
            enumerator.start();
            assertEquals(List.of(restored, added), enumerator.snapshotState(1).pendingSplits());
        }
    }

    @Test
    void timestampLookupFallsBackToTheStableEndOnlyForPartitionsWithoutAMatch() throws Exception {
        KafkaSourceConfig config = KafkaSourceConfig.from(new ObjectMapper().readTree("""
                {"bootstrapServers":"broker:9092","topics":["orders"],"groupId":"workers",
                 "consumeMode":"timestamp","startupTimestampMillis":1715000000123,"isolationLevel":"READ_COMMITTED"}
                """));
        var first = new TopicPartition("orders", 0);
        var second = new TopicPartition("orders", 1);
        List<OffsetSpec> lookups = new ArrayList<>();
        Admin admin = (Admin) Proxy.newProxyInstance(Admin.class.getClassLoader(), new Class<?>[]{Admin.class},
                (proxy, method, args) -> {
                    assertEquals("listOffsets", method.getName());
                    assertEquals(IsolationLevel.READ_COMMITTED, ((ListOffsetsOptions) args[1]).isolationLevel());
                    var requests = (Map<?, ?>) args[0];
                    OffsetSpec spec = (OffsetSpec) requests.get(first);
                    assertEquals(spec, requests.get(second));
                    lookups.add(spec);
                    boolean end = spec instanceof OffsetSpec.LatestSpec;
                    return new ListOffsetsResult(Map.of(first, offset(end ? 22 : 14), second, offset(end ? 9 : -1)));
                });

        assertEquals(Map.of(first, 14L, second, 9L),
                KafkaAdminMetadataClient.resolveStartOffsets(admin, config, List.of(first, second)));
        assertEquals(2, lookups.size());
        assertInstanceOf(OffsetSpec.LatestSpec.class, lookups.get(0));
        assertInstanceOf(OffsetSpec.TimestampSpec.class, lookups.get(1));
    }

    private KafkaFuture<ListOffsetsResultInfo> offset(long offset) {
        return KafkaFuture.completedFuture(new ListOffsetsResultInfo(offset, -1, Optional.empty()));
    }
}

package com.streamcraft.core.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.shared.mysqlcdc.MysqlCdcSourceConfig.OutputMode;
import io.debezium.data.Envelope;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.flink.api.common.functions.util.ListCollector;
import org.apache.flink.cdc.connectors.shaded.org.apache.kafka.connect.data.Schema;
import org.apache.flink.cdc.connectors.shaded.org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.flink.cdc.connectors.shaded.org.apache.kafka.connect.data.Struct;
import org.apache.flink.cdc.connectors.shaded.org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;

class MysqlCdcDeserializationSchemaTestCase {
    @Test
    void decodesSnapshotAndBinlogRowImagesAndSkipsTombstones() throws Exception {
        Schema row = SchemaBuilder.struct().optional().field("status", Schema.STRING_SCHEMA).build();
        Schema key = SchemaBuilder.struct().field("id", Schema.INT64_SCHEMA).build();
        Schema metadata = SchemaBuilder.struct().field("db", Schema.STRING_SCHEMA)
                .field("table", Schema.STRING_SCHEMA).field("ts_ms", Schema.INT64_SCHEMA).build();
        Envelope envelope = Envelope.defineSchema().withName("sales.orders.Envelope")
                .withRecord(row).withSource(metadata).build();
        Struct source = new Struct(metadata).put("db", "sales").put("table", "orders").put("ts_ms", 5000L);
        Struct snapshot = new Struct(metadata).put("db", "sales").put("table", "orders").put("ts_ms", 0L);
        Struct before = new Struct(row).put("status", "new");
        Struct after = new Struct(row).put("status", "paid");
        Instant captured = Instant.ofEpochMilli(6000L);
        var deserializer = new MysqlCdcDeserializationSchema();
        List<DataEntity> output = new ArrayList<>();
        var collector = new ListCollector<>(output);
        var rows = new MysqlCdcDeserializationSchema(Set.of("u", "d"), OutputMode.ROW, true);
        List<DataEntity> images = new ArrayList<>();
        for (Struct change : List.of(envelope.read(before, snapshot, captured),
                envelope.create(before, source, captured), envelope.update(before, after, source, captured),
                envelope.delete(after, source, captured), envelope.truncate(source, captured))) {
            var record = new SourceRecord(Map.of(), Map.of(), "sales.orders", key, new Struct(key).put("id", 7L),
                    envelope.schema(), change);
            deserializer.deserialize(record, collector);
            rows.deserialize(record, new ListCollector<>(images));
        }
        deserializer.deserialize(new SourceRecord(Map.of(), Map.of(), "sales.orders", null, null), collector);

        assertEquals(List.of("r", "c", "u", "d"), output.stream().map(e -> e.fields().get("op")).toList());
        assertEquals(6000L, output.get(0).timestamp());
        assertNull(output.get(1).fields().get("before"));
        assertEquals("{\"id\":7}", output.get(2).id());
        assertEquals(5000L, output.get(2).timestamp());
        assertEquals(Map.of("before", Map.of("status", "new"), "after", Map.of("status", "paid"),
                "op", "u", "database", "sales", "table", "orders", "ts_ms", 5000L), output.get(2).fields());
        assertEquals(Map.of("status", "paid"), output.get(3).fields().get("before"));
        assertNull(output.get(3).fields().get("after"));
        assertEquals(List.of("u", "d"), images.stream().map(e -> e.headers().get("op")).toList());
        assertEquals(Map.of("status", "paid"), images.get(0).fields());
        assertEquals(images.get(0).fields(), images.get(1).fields());

        Schema schema = SchemaBuilder.struct().field("source", metadata).field("historyRecord", Schema.STRING_SCHEMA).build();
        Struct ddl = new Struct(schema).put("source", source).put("historyRecord",
                "{\"databaseName\":\"sales\",\"ddl\":\"ALTER TABLE orders ADD cost INT\"}");
        var change = new SourceRecord(Map.of(), Map.of(), "sales", schema, ddl);
        deserializer.deserialize(change, collector);
        assertEquals(4, output.size());
        rows.deserialize(change, new ListCollector<>(images));
        assertEquals(Map.of("op", "ddl", "table", "orders", "database", "sales", "ts_ms", 5000L,
                "ddl", "ALTER TABLE orders ADD cost INT"), images.get(2).fields());
    }
}

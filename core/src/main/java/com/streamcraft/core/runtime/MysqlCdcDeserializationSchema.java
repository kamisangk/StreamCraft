package com.streamcraft.core.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.core.model.DataEntity;
import java.nio.ByteBuffer;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.cdc.connectors.shaded.org.apache.kafka.connect.data.Field;
import org.apache.flink.cdc.connectors.shaded.org.apache.kafka.connect.data.Struct;
import org.apache.flink.cdc.connectors.shaded.org.apache.kafka.connect.source.SourceRecord;
import org.apache.flink.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.flink.util.Collector;

final class MysqlCdcDeserializationSchema implements DebeziumDeserializationSchema<DataEntity> {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Set<String> ROW_OPERATIONS = Set.of("r", "c", "u", "d");

    @Override
    public void deserialize(SourceRecord record, Collector<DataEntity> out) throws Exception {
        if (!(record.value() instanceof Struct envelope) || envelope.schema().field("op") == null) {
            return;
        }
        String op = envelope.getString("op");
        if (op == null || !ROW_OPERATIONS.contains(op)) {
            return;
        }
        Struct source = envelope.getStruct("source");
        long timestamp = eventTime(source, envelope);
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("before", value(envelope.get("before")));
        fields.put("after", value(envelope.get("after")));
        fields.put("op", op);
        fields.put("database", source.getString("db"));
        fields.put("table", source.getString("table"));
        fields.put("ts_ms", timestamp);
        String id = record.key() == null ? UUID.randomUUID().toString() : MAPPER.writeValueAsString(value(record.key()));
        out.collect(new DataEntity(id, timestamp, fields, Map.of()));
    }

    private static long eventTime(Struct source, Struct envelope) {
        Long timestamp = source.getInt64("ts_ms");
        // Incremental snapshot records can have a zero source timestamp.
        if (timestamp == null || timestamp == 0) {
            timestamp = envelope.getInt64("ts_ms");
        }
        return timestamp == null ? System.currentTimeMillis() : timestamp;
    }

    private static Object value(Object raw) {
        if (raw instanceof Struct struct) {
            Map<String, Object> row = new LinkedHashMap<>();
            for (Field field : struct.schema().fields()) {
                row.put(field.name(), value(struct.getWithoutDefault(field.name())));
            }
            return row;
        }
        if (raw instanceof ByteBuffer buffer) {
            byte[] bytes = new byte[buffer.remaining()];
            buffer.duplicate().get(bytes);
            return bytes;
        }
        return raw;
    }

    @Override
    public TypeInformation<DataEntity> getProducedType() {
        return TypeInformation.of(DataEntity.class);
    }
}

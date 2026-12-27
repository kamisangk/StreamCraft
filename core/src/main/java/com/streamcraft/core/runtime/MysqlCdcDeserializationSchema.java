package com.streamcraft.core.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.shared.mysqlcdc.MysqlCdcSourceConfig;
import com.streamcraft.shared.mysqlcdc.MysqlCdcSourceConfig.OutputMode;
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
    private final Set<String> operations;
    private final OutputMode outputMode;
    private final boolean includeSchemaChanges;

    MysqlCdcDeserializationSchema() {
        this(MysqlCdcSourceConfig.ROW_OPERATIONS, OutputMode.ENVELOPE, false);
    }

    MysqlCdcDeserializationSchema(Set<String> operations, OutputMode outputMode, boolean includeSchemaChanges) {
        this.operations = operations;
        this.outputMode = outputMode;
        this.includeSchemaChanges = includeSchemaChanges;
    }

    @Override
    public void deserialize(SourceRecord record, Collector<DataEntity> out) throws Exception {
        if (!(record.value() instanceof Struct envelope)) {
            return;
        }
        if (envelope.schema().field("op") == null) {
            if (includeSchemaChanges && envelope.schema().field("historyRecord") != null) {
                Struct source = envelope.getStruct("source");
                long timestamp = eventTime(source, envelope);
                var history = MAPPER.readTree(envelope.getString("historyRecord"));
                Map<String, Object> fields = new LinkedHashMap<>();
                fields.put("op", "ddl");
                fields.put("database", history.path("databaseName").asText(source.getString("db")));
                fields.put("table", source.getString("table"));
                fields.put("ddl", history.path("ddl").asText());
                fields.put("ts_ms", timestamp);
                out.collect(new DataEntity(UUID.randomUUID().toString(), timestamp, fields, Map.of()));
            }
            return;
        }
        String op = envelope.getString("op");
        if (op == null || !operations.contains(op)) {
            return;
        }
        Struct source = envelope.getStruct("source");
        long timestamp = eventTime(source, envelope);
        String id = record.key() == null ? UUID.randomUUID().toString() : MAPPER.writeValueAsString(value(record.key()));
        if (outputMode == OutputMode.ROW) {
            Struct image = envelope.getStruct("d".equals(op) ? "before" : "after");
            if (image != null) {
                out.collect(new DataEntity(id, timestamp, row(image), Map.of("op", op)));
            }
            return;
        }
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("before", value(envelope.get("before")));
        fields.put("after", value(envelope.get("after")));
        fields.put("op", op);
        fields.put("database", source.getString("db"));
        fields.put("table", source.getString("table"));
        fields.put("ts_ms", timestamp);
        out.collect(new DataEntity(id, timestamp, fields, Map.of()));
    }

    private static long eventTime(Struct source, Struct envelope) {
        Long timestamp = source.getInt64("ts_ms");
        // Incremental snapshot records can have a zero source timestamp.
        if ((timestamp == null || timestamp == 0) && envelope.schema().field("ts_ms") != null) {
            timestamp = envelope.getInt64("ts_ms");
        }
        return timestamp == null ? System.currentTimeMillis() : timestamp;
    }

    private static Map<String, Object> row(Struct struct) {
        Map<String, Object> row = new LinkedHashMap<>();
        for (Field field : struct.schema().fields()) {
            row.put(field.name(), value(struct.getWithoutDefault(field.name())));
        }
        return row;
    }

    private static Object value(Object raw) {
        if (raw instanceof Struct struct) {
            return row(struct);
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

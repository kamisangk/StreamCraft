package com.streamcraft.core.model;

import com.streamcraft.shared.fields.FieldPathSupport;
import java.io.Serializable;
import java.util.LinkedHashMap;
import java.util.Map;

public record DataEntity(
        String id,
        long timestamp,
        Map<String, Object> fields,
        Map<String, String> headers) implements Serializable {

    public DataEntity {
        fields = fields == null ? new LinkedHashMap<>() : new LinkedHashMap<>(fields);
        headers = headers == null ? new LinkedHashMap<>() : new LinkedHashMap<>(headers);
    }

    public DataEntity withField(String key, Object value) {
        DataEntity result = new DataEntity(id, timestamp, fields, headers);
        putNestedValue(result.fields, key, value);
        return result;
    }

    public DataEntity withoutField(String key) {
        DataEntity result = new DataEntity(id, timestamp, fields, headers);
        removeNestedValue(result.fields, key);
        return result;
    }

    public FieldEditor editFields() {
        return new FieldEditor(this, false);
    }

    public FieldEditor projectFields() {
        return new FieldEditor(new DataEntity(id, timestamp, null, headers), true);
    }

    /** Copy the record once on the first write. Nested paths still copy only their modified branches. */
    public static final class FieldEditor {
        private DataEntity current;
        private boolean writable;

        private FieldEditor(DataEntity current, boolean writable) {
            this.current = current;
            this.writable = writable;
        }

        public FieldPathSupport.Lookup lookup(String key) {
            return FieldPathSupport.lookup(current.fields, key);
        }

        public boolean wouldOverwrite(String key) {
            return FieldPathSupport.wouldOverwrite(current.fields, key);
        }

        public void put(String key, Object value) {
            putNestedValue(writableFields(), key, value);
        }

        public void remove(String key) {
            removeNestedValue(writableFields(), key);
        }

        public DataEntity build() {
            writable = false;
            return current;
        }

        private Map<String, Object> writableFields() {
            if (!writable) {
                current = new DataEntity(current.id, current.timestamp, current.fields, current.headers);
                writable = true;
            }
            return current.fields;
        }
    }

    @SuppressWarnings("unchecked")
    private static void putNestedValue(Map<String, Object> fields, String key, Object value) {
        if (fields.containsKey(key) || !FieldPathSupport.isNestedPath(key)) {
            fields.put(key, value);
            return;
        }

        String[] path = key.split("\\.");
        Map<String, Object> current = fields;
        for (int index = 0; index < path.length - 1; index++) {
            String segment = path[index];
            Object existing = current.get(segment);
            Map<String, Object> child = existing instanceof Map<?, ?> existingMap
                    ? new LinkedHashMap<>((Map<String, Object>) existingMap) : new LinkedHashMap<>();
            current.put(segment, child);
            current = child;
        }
        current.put(path[path.length - 1], value);
    }

    private static void removeNestedValue(Map<String, Object> fields, String key) {
        if (key == null || key.isBlank()) {
            return;
        }
        if (fields.containsKey(key) || !FieldPathSupport.isNestedPath(key)) {
            fields.remove(key);
            return;
        }

        String[] path = key.split("\\.");
        removeNestedValue(fields, path, 0);
    }

    @SuppressWarnings("unchecked")
    private static boolean removeNestedValue(Map<String, Object> current, String[] path, int index) {
        if (current == null || index >= path.length) {
            return false;
        }

        String segment = path[index];
        if (segment == null || segment.isBlank()) {
            return false;
        }

        if (index == path.length - 1) {
            current.remove(segment);
            return current.isEmpty();
        }

        Object next = current.get(segment);
        if (!(next instanceof Map<?, ?> nextMap)) {
            return false;
        }

        Map<String, Object> mutableChild = new LinkedHashMap<>((Map<String, Object>) nextMap);
        boolean shouldRemoveChild = removeNestedValue(mutableChild, path, index + 1);
        if (shouldRemoveChild) {
            current.remove(segment);
        } else {
            current.put(segment, mutableChild);
        }
        return current.isEmpty();
    }
}

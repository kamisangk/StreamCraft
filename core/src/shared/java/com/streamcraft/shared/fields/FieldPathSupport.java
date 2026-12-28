package com.streamcraft.shared.fields;

import java.io.Serializable;
import java.util.LinkedHashMap;
import java.util.Map;

public final class FieldPathSupport {

    private FieldPathSupport() {
    }

    /** A name with an empty segment can only address a literal key. */
    public static boolean isNestedPath(String path) {
        return path != null && path.contains(".")
                && !path.startsWith(".") && !path.endsWith(".") && !path.contains("..");
    }

    public static Object get(Map<String, Object> fields, String path) {
        return lookup(fields, path).value();
    }

    public static Lookup lookup(Map<String, Object> fields, String path) {
        return lookup(fields, path, null);
    }

    public static CompiledPath compile(String path) {
        return new CompiledPath(path, isNestedPath(path));
    }

    /** Elasticsearch Source also permits empty keys when traversing a document. */
    public static CompiledPath compileWithEmptySegments(String path) {
        return new CompiledPath(path, path != null && path.contains("."));
    }

    public static final class CompiledPath implements Serializable {
        private static final long serialVersionUID = 1L;

        private final String path;
        private final String[] segments;

        private CompiledPath(String path, boolean nested) {
            this.path = path;
            this.segments = nested ? path.split("\\.", -1) : new String[0];
        }

        public String path() {
            return path;
        }

        public Object get(Map<String, Object> fields) {
            return lookup(fields).value();
        }

        public Lookup lookup(Map<String, Object> fields) {
            return FieldPathSupport.lookup(fields, path, segments);
        }

        public boolean wouldOverwrite(Map<String, Object> fields) {
            return FieldPathSupport.wouldOverwrite(fields, path, segments);
        }

        public void putCopyOnWrite(Map<String, Object> fields, Object value) {
            FieldPathSupport.putCopyOnWrite(fields, path, segments, value);
        }
    }

    /** The caller owns the root map. Copy only the nested maps on the modified path. */
    public static void putCopyOnWrite(Map<String, Object> fields, String path, Object value) {
        putCopyOnWrite(fields, path, null, value);
    }

    @SuppressWarnings("unchecked")
    private static void putCopyOnWrite(Map<String, Object> fields, String path, String[] segments, Object value) {
        if (fields.containsKey(path) || (segments == null ? !isNestedPath(path) : segments.length == 0)) {
            fields.put(path, value);
            return;
        }
        if (segments == null) segments = path.split("\\.", -1);
        Map<String, Object> current = fields;
        for (int i = 0; i < segments.length - 1; i++) {
            Object existing = current.get(segments[i]);
            Map<String, Object> child = existing instanceof Map<?, ?> map
                    ? new LinkedHashMap<>((Map<String, Object>) map) : new LinkedHashMap<>();
            current.put(segments[i], child);
            current = child;
        }
        current.put(segments[segments.length - 1], value);
    }

    private static Lookup lookup(Map<String, Object> fields, String path, String[] segments) {
        if (fields == null || path == null || path.isBlank()) {
            return Lookup.notFound();
        }
        Object current = fields.get(path);
        if (current != null || fields.containsKey(path)) {
            return Lookup.found(current);
        }
        if (segments == null && isNestedPath(path)) {
            segments = path.split("\\.", -1);
        }
        if (segments == null || segments.length == 0) {
            return Lookup.notFound();
        }
        current = fields;
        for (String segment : segments) {
            if (!(current instanceof Map<?, ?> parent)) {
                return Lookup.notFound();
            }
            current = parent.get(segment);
            if (current == null && !parent.containsKey(segment)) {
                return Lookup.notFound();
            }
        }
        return Lookup.found(current);
    }

    /** A nested write also replaces any non-object parent along its path. */
    public static boolean wouldOverwrite(Map<String, Object> fields, String path) {
        return wouldOverwrite(fields, path, null);
    }

    private static boolean wouldOverwrite(Map<String, Object> fields, String path, String[] segments) {
        if (fields.containsKey(path)) return true;
        if (segments == null && isNestedPath(path)) segments = path.split("\\.", -1);
        if (segments == null || segments.length == 0) return false;
        Object current = fields;
        for (String key : segments) {
            if (!(current instanceof Map<?, ?> parent)) return true;
            if (!parent.containsKey(key)) return false;
            current = parent.get(key);
        }
        return true;
    }

    public static Map<String, Object> withField(Map<String, Object> fields, String path, Object value) {
        Map<String, Object> copy = deepCopy(fields);
        if (path == null || path.isBlank()) {
            return copy;
        }
        if (copy.containsKey(path) || !isNestedPath(path)) {
            copy.put(path, value);
            return copy;
        }

        String[] segments = path.split("\\.");
        Map<String, Object> current = copy;
        for (int index = 0; index < segments.length - 1; index++) {
            String segment = segments[index];
            Object next = current.get(segment);
            if (!(next instanceof Map<?, ?> nextMap)) {
                Map<String, Object> replacement = new LinkedHashMap<>();
                current.put(segment, replacement);
                current = replacement;
                continue;
            }

            @SuppressWarnings("unchecked")
            Map<String, Object> typedMap = (Map<String, Object>) nextMap;
            current = typedMap;
        }
        current.put(segments[segments.length - 1], value);
        return copy;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> deepCopy(Map<String, Object> source) {
        Map<String, Object> copy = new LinkedHashMap<>();
        if (source == null) {
            return copy;
        }
        for (Map.Entry<String, Object> entry : source.entrySet()) {
            Object value = entry.getValue();
            if (value instanceof Map<?, ?> nestedMap) {
                copy.put(entry.getKey(), deepCopy((Map<String, Object>) nestedMap));
                continue;
            }
            copy.put(entry.getKey(), value);
        }
        return copy;
    }

    public record Lookup(boolean found, Object value) {

        public static Lookup found(Object value) {
            return new Lookup(true, value);
        }

        public static Lookup notFound() {
            return new Lookup(false, null);
        }
    }
}

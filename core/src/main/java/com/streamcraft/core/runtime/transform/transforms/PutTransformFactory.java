package com.streamcraft.core.runtime.transform.transforms;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.runtime.transform.TransformFactory;
import com.streamcraft.core.runtime.transform.TransformOutputs;
import com.streamcraft.shared.fields.FieldPathSupport;
import com.streamcraft.shared.fields.FieldPathSupport.CompiledPath;
import com.streamcraft.shared.transforms.PutConfig;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;

public class PutTransformFactory implements TransformFactory {

    private static final Pattern REFERENCE_PATTERN = Pattern.compile("\\$\\{([^{}]+)}");

    @Override
    public TransformOutputs apply(DataStream<DataEntity> input, PipelineNode node) {
        var function = new PutFunction(PutConfig.parse(node.config()));
        return TransformOutputs.single(input.map(function).name(node.name()));
    }

    static DataEntity put(DataEntity entity, PutConfig config) {
        return new PutFunction(config).map(entity);
    }

    static Object resolveValue(DataEntity entity, String value) {
        return compileTemplate(value).resolve(entity.fields());
    }

    static final class PutFunction implements MapFunction<DataEntity, DataEntity> {
        private static final long serialVersionUID = 1L;

        private final CompiledPath target;
        private final boolean overwrite;
        private final Value value;

        PutFunction(PutConfig config) {
            target = FieldPathSupport.compile(config.field());
            overwrite = config.overwrite();
            // Match PutConfig.parse: even malformed placeholders defer conversion until a write.
            if (config.value() != null && config.value().contains("${")) {
                Value template = compileTemplate(config.value());
                value = fields -> config.convert(template.resolve(fields));
            } else {
                Object literal = config.convert(config.value());
                value = fields -> copyLiteral(literal);
            }
        }

        @Override
        public DataEntity map(DataEntity entity) {
            if (!overwrite && target.wouldOverwrite(entity.fields())) return entity;
            Object resolved = value.resolve(entity.fields());
            var result = new DataEntity(entity.id(), entity.timestamp(), entity.fields(), entity.headers());
            target.putCopyOnWrite(result.fields(), resolved);
            return result;
        }
    }

    private interface Value extends Serializable {
        Object resolve(Map<String, Object> fields);
    }

    private record Reference(int start, int end, CompiledPath path) implements Serializable {}

    private static Value compileTemplate(String text) {
        if (text == null) return fields -> null;
        Matcher matcher = REFERENCE_PATTERN.matcher(text);
        if (matcher.matches()) {
            return FieldPathSupport.compile(matcher.group(1))::get;
        }
        List<Reference> references = new ArrayList<>();
        while (matcher.find()) {
            references.add(new Reference(matcher.start(), matcher.end(), FieldPathSupport.compile(matcher.group(1))));
        }
        if (references.isEmpty()) return fields -> text;
        return fields -> {
            StringBuilder result = new StringBuilder(text.length());
            int cursor = 0;
            for (Reference reference : references) {
                result.append(text, cursor, reference.start()).append(reference.path().get(fields));
                cursor = reference.end();
            }
            return result.append(text, cursor, text.length()).toString();
        };
    }

    private static Object copyLiteral(Object value) {
        if (value instanceof Map<?, ?> map) {
            var copy = new LinkedHashMap<>();
            map.forEach((key, child) -> copy.put(key, copyLiteral(child)));
            return copy;
        }
        if (value instanceof List<?> list) {
            var copy = new ArrayList<>(list.size());
            for (Object child : list) copy.add(copyLiteral(child));
            return copy;
        }
        return value;
    }
}

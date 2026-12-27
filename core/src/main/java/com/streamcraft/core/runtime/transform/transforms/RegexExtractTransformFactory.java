package com.streamcraft.core.runtime.transform.transforms;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.runtime.transform.TransformFactory;
import com.streamcraft.core.runtime.transform.TransformOutputs;
import com.streamcraft.shared.fields.FieldPathSupport;
import com.streamcraft.shared.transforms.RegexExtractConfig;
import com.streamcraft.shared.transforms.TextFallbackPolicy;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Matcher;
import org.apache.flink.streaming.api.datastream.DataStream;

public class RegexExtractTransformFactory implements TransformFactory {

    @Override
    public TransformOutputs apply(DataStream<DataEntity> input, PipelineNode node) {
        RegexExtractConfig config = RegexExtractConfig.parse(node.config());
        return TransformOutputs.single(input.map(entity -> transform(entity, config)).name(node.name()));
    }

    static DataEntity transform(DataEntity entity, RegexExtractConfig config) {
        Object value = FieldPathSupport.lookup(entity.fields(), config.sourceField()).value();
        Matcher matcher = value == null ? null : config.pattern().matcher(String.valueOf(value));
        boolean matched = matcher != null && matcher.find();
        if (!matched) {
            if (config.onMismatch() == TextFallbackPolicy.SKIP) {
                return entity;
            }
            if (config.onMismatch() == TextFallbackPolicy.FAIL) {
                throw new IllegalArgumentException("REGEX_EXTRACT pattern did not match field " + config.sourceField());
            }
        }
        String fallback = config.onMismatch() == TextFallbackPolicy.DEFAULT ? config.defaultValue() : null;
        DataEntity result = entity;
        for (RegexExtractConfig.Mapping mapping : config.mappings()) {
            String extracted = matched ? matcher.group(mapping.group()) : fallback;
            result = TextTransformFields.write(result, mapping.targetField(), extracted);
        }
        return result;
    }
}

final class TextTransformFields {

    private TextTransformFields() {
    }

    static DataEntity write(DataEntity entity, String path, Object value) {
        // Match FieldPathSupport.lookup's precedence when a flat dotted key already exists.
        if (path.contains(".") && entity.fields().containsKey(path)) {
            Map<String, Object> fields = new LinkedHashMap<>(entity.fields());
            fields.put(path, value);
            return new DataEntity(entity.id(), entity.timestamp(), fields, entity.headers());
        }
        return entity.withField(path, value);
    }
}

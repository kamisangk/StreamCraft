package com.streamcraft.core.runtime.transform.transforms;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.runtime.transform.TransformFactory;
import com.streamcraft.core.runtime.transform.TransformOutputs;
import com.streamcraft.shared.fields.FieldPathSupport;
import com.streamcraft.shared.transforms.RegexExtractConfig;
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
        if (value == null) {
            return entity;
        }
        Matcher matcher = config.pattern().matcher(String.valueOf(value));
        if (!matcher.find()) {
            return entity;
        }
        DataEntity result = entity;
        for (RegexExtractConfig.Mapping mapping : config.mappings()) {
            result = TextTransformFields.write(result, mapping.targetField(), matcher.group(mapping.group()));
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

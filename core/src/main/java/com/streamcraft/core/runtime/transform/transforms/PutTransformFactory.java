package com.streamcraft.core.runtime.transform.transforms;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.runtime.transform.TransformFactory;
import com.streamcraft.core.runtime.transform.TransformOutputs;
import com.streamcraft.shared.fields.FieldPathSupport;
import com.streamcraft.shared.transforms.PutConfig;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.flink.streaming.api.datastream.DataStream;

public class PutTransformFactory implements TransformFactory {

    private static final Pattern REFERENCE_PATTERN = Pattern.compile("\\$\\{([^{}]+)}");

    @Override
    public TransformOutputs apply(DataStream<DataEntity> input, PipelineNode node) {
        PutConfig config = PutConfig.parse(node.config());
        return TransformOutputs.single(input.map(entity -> put(entity, config)).name(node.name()));
    }

    static DataEntity put(DataEntity entity, PutConfig config) {
        if (!config.overwrite() && FieldPathSupport.wouldOverwrite(entity.fields(), config.field())) return entity;
        return entity.withField(config.field(), config.convert(resolveValue(entity, config.value())));
    }

    static Object resolveValue(DataEntity entity, String value) {
        if (value == null) {
            return null;
        }

        Matcher matcher = REFERENCE_PATTERN.matcher(value);
        if (!matcher.find()) {
            return value;
        }

        matcher.reset();
        if (matcher.matches()) {
            return referenceValue(entity, matcher.group(1));
        }

        StringBuilder resolved = new StringBuilder();
        int cursor = 0;
        while (matcher.find()) {
            resolved.append(value, cursor, matcher.start());
            resolved.append(Objects.toString(referenceValue(entity, matcher.group(1)), "null"));
            cursor = matcher.end();
        }
        resolved.append(value.substring(cursor));
        return resolved.toString();
    }

    private static Object referenceValue(DataEntity entity, String path) {
        return FieldPathSupport.lookup(entity.fields(), path).value();
    }
}

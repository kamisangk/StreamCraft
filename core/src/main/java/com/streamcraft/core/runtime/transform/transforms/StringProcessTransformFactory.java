package com.streamcraft.core.runtime.transform.transforms;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.runtime.transform.TransformFactory;
import com.streamcraft.core.runtime.transform.TransformOutputs;
import com.streamcraft.shared.fields.FieldPathSupport;
import com.streamcraft.shared.transforms.StringProcessConfig;
import java.util.Locale;
import java.util.StringJoiner;
import org.apache.flink.streaming.api.datastream.DataStream;

public class StringProcessTransformFactory implements TransformFactory {

    @Override
    public TransformOutputs apply(DataStream<DataEntity> input, PipelineNode node) {
        StringProcessConfig config = StringProcessConfig.parse(node.config());
        return TransformOutputs.single(input.map(entity -> transform(entity, config)).name(node.name()));
    }

    static DataEntity transform(DataEntity entity, StringProcessConfig config) {
        Object value = FieldPathSupport.lookup(entity.fields(), config.sourceField()).value();
        if (value == null) {
            return switch (config.onNull()) {
                case SKIP -> entity;
                case SET_NULL -> TextTransformFields.write(entity, config.targetField(), null);
                case DEFAULT -> TextTransformFields.write(entity, config.targetField(), config.defaultValue());
                case FAIL -> throw new IllegalArgumentException(
                        "STRING_PROCESS missing or null source field " + config.sourceField());
            };
        }
        String text = String.valueOf(value);
        String result = switch (config.operation()) {
            case TRIM -> text.strip();
            case UPPER -> text.toUpperCase(Locale.ROOT);
            case LOWER -> text.toLowerCase(Locale.ROOT);
            case SUBSTRING -> substring(text, config.start(), config.length());
            case LPAD -> padding(text, config) + text;
            case RPAD -> text + padding(text, config);
            case CONCAT -> concat(entity, text, config);
        };
        return TextTransformFields.write(entity, config.targetField(), result);
    }

    private static String substring(String text, int start, int length) {
        int size = text.codePointCount(0, text.length());
        if (start >= size) {
            return "";
        }
        int begin = text.offsetByCodePoints(0, start);
        int end = text.offsetByCodePoints(begin, Math.min(size - start, length));
        return text.substring(begin, end);
    }

    private static String padding(String text, StringProcessConfig config) {
        int count = config.length() - text.codePointCount(0, text.length());
        if (count <= 0) {
            return "";
        }
        String pad = config.pad();
        int size = pad.codePointCount(0, pad.length());
        return pad.repeat(count / size) + pad.substring(0, pad.offsetByCodePoints(0, count % size));
    }

    private static String concat(DataEntity entity, String text, StringProcessConfig config) {
        StringJoiner parts = new StringJoiner(config.separator()).add(text);
        for (String field : config.fields()) {
            Object part = FieldPathSupport.lookup(entity.fields(), field).value();
            if (part != null) {
                parts.add(String.valueOf(part));
            }
        }
        return parts.toString();
    }
}

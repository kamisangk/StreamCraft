package com.streamcraft.core.runtime.transform.transforms;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.runtime.transform.TransformFactory;
import com.streamcraft.core.runtime.transform.TransformOutputs;
import com.streamcraft.shared.fields.FieldPathSupport;
import com.streamcraft.shared.transforms.RegexReplaceConfig;
import java.util.regex.Matcher;
import org.apache.flink.streaming.api.datastream.DataStream;

public class RegexReplaceTransformFactory implements TransformFactory {

    @Override
    public TransformOutputs apply(DataStream<DataEntity> input, PipelineNode node) {
        RegexReplaceConfig config = RegexReplaceConfig.parse(node.config());
        return TransformOutputs.single(input.map(entity -> transform(entity, config)).name(node.name()));
    }

    static DataEntity transform(DataEntity entity, RegexReplaceConfig config) {
        Object value = FieldPathSupport.lookup(entity.fields(), config.sourceField()).value();
        if (value == null) {
            return entity;
        }
        Matcher matcher = config.pattern().matcher(String.valueOf(value));
        String result = config.replaceAll()
                ? matcher.replaceAll(config.replacement())
                : matcher.replaceFirst(config.replacement());
        return TextTransformFields.write(entity, config.targetField(), result);
    }
}

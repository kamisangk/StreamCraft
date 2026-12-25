package com.streamcraft.core.runtime.transform.transforms;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.runtime.transform.TransformFactory;
import com.streamcraft.core.runtime.transform.TransformOutputs;
import com.streamcraft.shared.fields.FieldPathSupport;
import com.streamcraft.shared.transforms.SplitConfig;
import java.util.ArrayList;
import java.util.Arrays;
import org.apache.flink.streaming.api.datastream.DataStream;

public class SplitTransformFactory implements TransformFactory {

    @Override
    public TransformOutputs apply(DataStream<DataEntity> input, PipelineNode node) {
        SplitConfig config = SplitConfig.parse(node.config());
        return TransformOutputs.single(input.map(entity -> transform(entity, config)).name(node.name()));
    }

    static DataEntity transform(DataEntity entity, SplitConfig config) {
        Object value = FieldPathSupport.lookup(entity.fields(), config.sourceField()).value();
        if (value == null) {
            return entity;
        }
        String[] parts = config.delimiter().split(String.valueOf(value), -1);
        if (config.targetField() != null) {
            return TextTransformFields.write(entity, config.targetField(), new ArrayList<>(Arrays.asList(parts)));
        }
        DataEntity output = entity;
        for (int i = 0; i < config.targetFields().size(); i++) {
            output = TextTransformFields.write(output, config.targetFields().get(i), i < parts.length ? parts[i] : null);
        }
        return output;
    }
}

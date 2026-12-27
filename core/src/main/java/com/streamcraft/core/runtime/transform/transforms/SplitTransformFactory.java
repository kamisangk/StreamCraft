package com.streamcraft.core.runtime.transform.transforms;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.runtime.transform.TransformFactory;
import com.streamcraft.core.runtime.transform.TransformOutputs;
import com.streamcraft.shared.fields.FieldPathSupport;
import com.streamcraft.shared.transforms.SplitConfig;
import java.util.ArrayList;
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
        // Java's zero limit would discard trailing empty parts.
        String[] raw = config.delimiter().split(String.valueOf(value), config.limit() == 0 ? -1 : config.limit());
        ArrayList<String> parts = new ArrayList<>(raw.length);
        for (String part : raw) {
            String text = config.trim() ? part.strip() : part;
            if (!config.ignoreEmpty() || !text.isEmpty()) {
                parts.add(text);
            }
        }
        if (config.targetField() != null) {
            return TextTransformFields.write(entity, config.targetField(), parts);
        }
        DataEntity output = entity;
        for (int i = 0; i < config.targetFields().size(); i++) {
            output = TextTransformFields.write(output, config.targetFields().get(i), i < parts.size() ? parts.get(i) : null);
        }
        return output;
    }
}

package com.streamcraft.core.runtime.transform.transforms;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.runtime.transform.TransformFactory;
import com.streamcraft.core.runtime.transform.TransformOutputs;
import com.streamcraft.shared.transforms.MetadataConfig;
import org.apache.flink.streaming.api.datastream.DataStream;

public class MetadataTransformFactory implements TransformFactory {

    @Override
    public TransformOutputs apply(DataStream<DataEntity> input, PipelineNode node) {
        MetadataConfig config = MetadataConfig.parse(node.config());
        return TransformOutputs.single(input.map(entity -> transform(entity, config)).name(node.name()));
    }

    static DataEntity transform(DataEntity entity, MetadataConfig config) {
        DataEntity output = entity;
        for (MetadataConfig.Mapping mapping : config.mappings()) {
            Object value = switch (mapping.source()) {
                case ID -> entity.id();
                case TIMESTAMP -> entity.timestamp();
                case HEADER -> entity.headers().get(mapping.headerKey());
            };
            if (value == null) {
                if (config.onMissingField() == MetadataConfig.MissingFieldPolicy.SKIP) {
                    continue;
                }
                if (config.onMissingField() == MetadataConfig.MissingFieldPolicy.FAIL) {
                    String source = mapping.source() == MetadataConfig.Source.HEADER
                            ? "HEADER " + mapping.headerKey() : mapping.source().name();
                    throw new IllegalArgumentException("METADATA missing " + source + " for " + mapping.targetField());
                }
            }
            output = TextTransformFields.write(output, mapping.targetField(), value);
        }
        return output;
    }
}

package com.streamcraft.core.runtime.transform.transforms;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.runtime.transform.TransformFactory;
import com.streamcraft.core.runtime.transform.TransformOutputs;
import com.streamcraft.shared.fields.FieldPathSupport;
import com.streamcraft.shared.transforms.FieldMapperConfig;
import java.util.Map;
import org.apache.flink.streaming.api.datastream.DataStream;

public class FieldMapperTransformFactory implements TransformFactory {

    @Override
    public TransformOutputs apply(DataStream<DataEntity> input, PipelineNode node) {
        FieldMapperConfig config = FieldMapperConfig.parse(node.config());
        return TransformOutputs.single(input.map(entity -> map(entity, config)).name(node.name()));
    }

    static DataEntity map(DataEntity entity, FieldMapperConfig config) {
        DataEntity output = entity;
        if (config.keepUnmappedFields()) {
            for (FieldMapperConfig.Mapping mapping : config.mappings()) {
                output = output.withoutField(mapping.source());
            }
        } else {
            output = new DataEntity(entity.id(), entity.timestamp(), Map.of(), entity.headers());
        }

        // Read every source from the same snapshot, including for swaps and repeated sources.
        for (FieldMapperConfig.Mapping mapping : config.mappings()) {
            FieldPathSupport.Lookup source = FieldPathSupport.lookup(entity.fields(), mapping.source());
            if (!source.found()) {
                if (config.onMissingField() == FieldMapperConfig.MissingFieldPolicy.SKIP) {
                    continue;
                }
                if (config.onMissingField() == FieldMapperConfig.MissingFieldPolicy.FAIL) {
                    throw new IllegalArgumentException("FIELD_MAPPER missing source field " + mapping.source());
                }
            }
            output = output.withField(mapping.target(), source.value());
        }
        return output;
    }
}

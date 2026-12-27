package com.streamcraft.core.runtime.transform.transforms;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.runtime.transform.TransformFactory;
import com.streamcraft.core.runtime.transform.TransformOutputs;
import com.streamcraft.shared.transforms.RenameConfig;
import java.util.Map;
import org.apache.flink.streaming.api.datastream.DataStream;

public class RenameTransformFactory implements TransformFactory {

    @Override
    public TransformOutputs apply(DataStream<DataEntity> input, PipelineNode node) {
        RenameConfig config = RenameConfig.parse(node.config());
        return TransformOutputs.single(input.map(entity -> rename(entity, config)).name(node.name()));
    }

    static DataEntity rename(DataEntity entity, RenameConfig config) {
        var output = entity.editFields();
        for (Map.Entry<String, String> entry : config.mapping().entrySet()) {
            String source = entry.getKey();
            String target = entry.getValue();
            var field = output.lookup(source);
            if (!field.found()) {
                if (config.ignoreMissingField()) continue;
                throw new IllegalArgumentException("RENAME source field is missing: " + source);
            }
            if (!config.overwrite() && output.wouldOverwrite(target)) continue;
            output.remove(source);
            output.put(target, field.value());
        }
        return output.build();
    }
}

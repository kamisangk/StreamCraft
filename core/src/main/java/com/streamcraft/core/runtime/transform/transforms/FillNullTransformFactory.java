package com.streamcraft.core.runtime.transform.transforms;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.runtime.transform.TransformFactory;
import com.streamcraft.core.runtime.transform.TransformOutputs;
import com.streamcraft.shared.fields.FieldPathSupport;
import com.streamcraft.shared.transforms.FillNullConfig;
import java.util.Map;
import org.apache.flink.streaming.api.datastream.DataStream;

public class FillNullTransformFactory implements TransformFactory {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public TransformOutputs apply(DataStream<DataEntity> input, PipelineNode node) {
        FillNullConfig config = FillNullConfig.parse(node.config());
        return TransformOutputs.single(input.map(entity -> transform(entity, config)).name(node.name()));
    }

    static DataEntity transform(DataEntity entity, FillNullConfig config) {
        DataEntity output = entity;
        for (FillNullConfig.Rule rule : config.rules()) {
            FieldPathSupport.Lookup lookup = FieldPathSupport.lookup(entity.fields(), rule.field());
            boolean fill = lookup.found()
                    ? lookup.value() == null || (config.fillEmptyString() && "".equals(lookup.value()))
                    : config.fillMissing() && canCreatePath(entity.fields(), rule.field());
            if (fill) {
                // Each record owns its default objects and arrays.
                Object value = MAPPER.convertValue(rule.value(), Object.class);
                output = TextTransformFields.write(output, rule.field(), value);
            }
        }
        return output;
    }

    private static boolean canCreatePath(Map<String, Object> fields, String path) {
        // A missing child must not replace an existing scalar or array parent.
        Map<?, ?> current = fields;
        int start = 0;
        for (int dot = path.indexOf('.'); dot >= 0; dot = path.indexOf('.', start)) {
            Object parent = current.get(path.substring(start, dot));
            if (parent == null) {
                return true;
            }
            if (!(parent instanceof Map<?, ?> nested)) {
                return false;
            }
            current = nested;
            start = dot + 1;
        }
        return true;
    }
}

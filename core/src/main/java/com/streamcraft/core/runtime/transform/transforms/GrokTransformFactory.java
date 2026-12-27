package com.streamcraft.core.runtime.transform.transforms;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.runtime.transform.TransformFactory;
import com.streamcraft.core.runtime.transform.TransformOutputs;
import com.streamcraft.shared.fields.FieldPathSupport;
import com.streamcraft.shared.pattern.GrokPatternSupport;
import com.streamcraft.shared.transforms.GrokConfig;
import java.util.Map;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;

public class GrokTransformFactory implements TransformFactory {

    @Override
    public TransformOutputs apply(DataStream<DataEntity> input, PipelineNode node) {
        GrokConfig config = GrokConfig.parse(node.config());
        return TransformOutputs.single(input.map(new RichMapFunction<DataEntity, DataEntity>() {
            private static final long serialVersionUID = 1L;
            private transient GrokPatternSupport.CompiledPattern compiledPattern;

            @Override
            public void open(OpenContext openContext) {
                compiledPattern = GrokPatternSupport.compile(config.pattern(), "Grok pattern");
            }

            @Override
            public DataEntity map(DataEntity entity) {
                return transform(entity, config, compiledPattern);
            }
        }).name(node.name()));
    }

    static DataEntity transform(DataEntity entity, GrokConfig config, GrokPatternSupport.CompiledPattern compiledPattern) {
        Object value = FieldPathSupport.lookup(entity.fields(), config.inputField()).value();
        if (value == null) {
            if (!config.ignoreMissingField()) {
                throw new IllegalArgumentException("GROK missing or null input field " + config.inputField());
            }
            return entity;
        }

        Map<String, String> extracted = compiledPattern.extractFirst(String.valueOf(value));
        if (extracted.isEmpty() && config.onMismatch() == GrokConfig.OnMismatch.FAIL) {
            throw new IllegalArgumentException("GROK pattern did not match field " + config.inputField());
        }
        DataEntity result = entity;
        for (Map.Entry<String, String> entry : extracted.entrySet()) {
            String target = config.outputField().isBlank() ? entry.getKey() : config.outputField() + "." + entry.getKey();
            result = result.withField(target, entry.getValue());
        }
        return result;
    }
}

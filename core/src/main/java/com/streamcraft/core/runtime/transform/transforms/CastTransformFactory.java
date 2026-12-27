package com.streamcraft.core.runtime.transform.transforms;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.runtime.transform.TransformFactory;
import com.streamcraft.core.runtime.transform.TransformOutputs;
import com.streamcraft.shared.fields.FieldPathSupport;
import com.streamcraft.shared.transforms.CodecTransformConfig;
import com.streamcraft.shared.transforms.CodecTransformConfig.Cast;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class CastTransformFactory implements TransformFactory {

    private static final Logger LOG = LoggerFactory.getLogger(CastTransformFactory.class);

    @Override
    public TransformOutputs apply(DataStream<DataEntity> input, PipelineNode node) {
        String inputField = node.config().path("inputField").asText();
        String outputField = node.config().path("outputField").asText();
        if (inputField.isBlank()) {
            throw new IllegalArgumentException("Input field is required for Cast transform");
        }
        if (outputField.isBlank()) {
            throw new IllegalArgumentException("Output field is required for Cast transform");
        }
        Cast config = CodecTransformConfig.parseCast(node.config());
        return TransformOutputs.single(input.map(entity -> map(entity, inputField, outputField, config))
                .name(node.name()));
    }

    static DataEntity map(DataEntity entity, String inputField, String outputField, Cast config) {
        FieldPathSupport.Lookup lookup = FieldPathSupport.lookup(entity.fields(), inputField);
        if (!lookup.found() || lookup.value() == null) {
            return entity;
        }
        Object converted;
        try {
            converted = config.convert(lookup.value().toString());
        } catch (IllegalArgumentException | ArithmeticException invalid) {
            return switch (config.onError()) {
                case KEEP_ORIGINAL -> {
                    LOG.warn("Skipping Cast transform for record '{}' on input field '{}' to {}",
                            entity.id(), inputField, config.targetType());
                    yield entity;
                }
                case SET_NULL -> entity.withField(outputField, null);
                case USE_DEFAULT -> entity.withField(outputField, config.defaultValue());
                case FAIL -> throw new IllegalArgumentException(
                        "CAST cannot convert field '" + inputField + "' to " + config.targetType());
            };
        }
        return entity.withField(outputField, converted);
    }
}

package com.streamcraft.core.runtime.transform.transforms;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.jayway.jsonpath.Configuration;
import com.jayway.jsonpath.JsonPath;
import com.jayway.jsonpath.PathNotFoundException;
import com.jayway.jsonpath.spi.json.JacksonJsonProvider;
import com.jayway.jsonpath.spi.mapper.JacksonMappingProvider;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.runtime.transform.TransformFactory;
import com.streamcraft.core.runtime.transform.TransformOutputs;
import com.streamcraft.shared.fields.FieldPathSupport;
import com.streamcraft.shared.transforms.JsonPathConfig;
import java.util.List;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;

public class JsonPathTransformFactory implements TransformFactory {

    @Override
    public TransformOutputs apply(DataStream<DataEntity> input, PipelineNode node) {
        JsonPathConfig config = JsonPathConfig.parse(node.config());
        return TransformOutputs.single(input.map(new ExtractFields(config)).name(node.name()));
    }

    static final class ExtractFields extends RichMapFunction<DataEntity, DataEntity> {
        private static final long serialVersionUID = 1L;
        private final JsonPathConfig config;
        private transient ObjectMapper mapper;
        private transient Configuration options;
        private transient List<JsonPath> paths;

        ExtractFields(JsonPathConfig config) {
            this.config = config;
        }

        @Override
        public void open(OpenContext context) {
            mapper = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
            options = Configuration.builder()
                    .jsonProvider(new JacksonJsonProvider(mapper))
                    .mappingProvider(new JacksonMappingProvider(mapper))
                    .build();
            paths = config.mappings().stream().map(mapping -> JsonPath.compile(mapping.path())).toList();
        }

        @Override
        public DataEntity map(DataEntity entity) {
            Object document = FieldPathSupport.lookup(entity.fields(), config.sourceField()).value();
            if (document instanceof String text) {
                try {
                    document = mapper.readValue(text, Object.class);
                } catch (JsonProcessingException malformed) {
                    throw new IllegalArgumentException("JSON_PATH sourceField contains malformed JSON.");
                }
            }
            DataEntity output = entity;
            for (int index = 0; index < paths.size(); index++) {
                JsonPathConfig.Mapping mapping = config.mappings().get(index);
                output = output.withField(mapping.targetField(), extract(document, index));
            }
            return output;
        }

        private Object extract(Object document, int index) {
            if (document != null) {
                JsonPath path = paths.get(index);
                try {
                    Object result = path.read(document, options);
                    if (path.isDefinite() || !(result instanceof List<?> matches) || !matches.isEmpty()) {
                        return result;
                    }
                } catch (PathNotFoundException missing) {
                    // Definite paths throw, while wildcard paths can return an empty match list.
                }
            }
            if (config.ignoreMissingPath()) {
                return null;
            }
            throw new IllegalArgumentException("JSON_PATH mappings[" + index + "].path did not match.");
        }
    }
}

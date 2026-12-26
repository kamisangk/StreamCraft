package com.streamcraft.core.runtime.transform.transforms;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.runtime.transform.TransformFactory;
import com.streamcraft.core.runtime.transform.TransformOutputs;
import com.streamcraft.shared.transforms.SqlTransformConfig;
import java.util.Map;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.util.Collector;

public class SqlTransformFactory implements TransformFactory {

    @Override
    public TransformOutputs apply(DataStream<DataEntity> input, PipelineNode node) {
        SqlTransformConfig config = SqlTransformConfig.parse(node.config());
        return TransformOutputs.single(input.flatMap(new ProjectRows(config)).name(node.name()));
    }

    static final class ProjectRows extends RichFlatMapFunction<DataEntity, DataEntity> {
        private static final long serialVersionUID = 1L;
        private final SqlTransformConfig config;
        private transient SqlTransformConfig.Query query;

        ProjectRows(SqlTransformConfig config) {
            this.config = config;
        }

        @Override
        public void open(OpenContext context) {
            query = config.compile();
        }

        @Override
        public void flatMap(DataEntity entity, Collector<DataEntity> out) {
            Map<String, Object> fields;
            try {
                fields = query.project(entity.fields());
            } catch (RuntimeException failure) {
                throw new IllegalArgumentException("SQL_TRANSFORM failed for record '" + entity.id() + "'.", failure);
            }
            if (fields != null) {
                out.collect(new DataEntity(entity.id(), entity.timestamp(), fields, entity.headers()));
            }
        }
    }
}

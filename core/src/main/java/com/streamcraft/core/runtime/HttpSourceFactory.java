package com.streamcraft.core.runtime;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.shared.http.HttpSourceConfig;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public final class HttpSourceFactory {
    public DataStream<DataEntity> create(StreamExecutionEnvironment env, PipelineNode node) {
        HttpSourceConfig config = HttpSourceConfig.parse(node.config());
        return env.fromSource(new HttpSource(config), WatermarkStrategy.noWatermarks(), node.name())
                .setParallelism(1);
    }
}

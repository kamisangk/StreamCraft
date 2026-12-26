package com.streamcraft.core.runtime;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.shared.redis.RedisSourceConfig;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class RedisSourceFactory {

    public DataStream<DataEntity> create(StreamExecutionEnvironment env, PipelineNode node) {
        RedisSourceConfig config = RedisSourceConfig.parse(node.config());
        return env.fromSource(new RedisSource(config), WatermarkStrategy.noWatermarks(), node.name())
                .setParallelism(1);
    }
}

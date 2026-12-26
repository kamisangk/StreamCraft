package com.streamcraft.core.runtime;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineDefinition;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.model.PipelineNodeType;
import com.streamcraft.core.runtime.graph.NodeInputKey;
import com.streamcraft.core.runtime.graph.NodePortKey;
import com.streamcraft.core.runtime.graph.RuntimeGraphPlanner;
import com.streamcraft.core.runtime.metrics.InputMetricsCollector;
import com.streamcraft.core.runtime.metrics.OutputMetricsCollector;
import com.streamcraft.core.runtime.transform.TransformOperatorFactory;
import com.streamcraft.core.runtime.transform.TransformOutputs;
import com.streamcraft.shared.port.RuntimePortContract;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class PipelineRuntime {
    private final StreamExecutionEnvironment env;
    private final KafkaSourceFactory kafkaSourceFactory;
    private final MockSourceFactory mockSourceFactory;
    private final ElasticsearchSourceFactory elasticsearchSourceFactory;
    private final InfluxDbSourceFactory influxDbSourceFactory;
    private final HdfsFileSourceFactory hdfsFileSourceFactory;
    private final RedisSourceFactory redisSourceFactory;
    private final HttpSourceFactory httpSourceFactory;
    private final MysqlCdcSourceFactory mysqlCdcSourceFactory;
    private final JdbcSourceFactory jdbcSourceFactory;
    private final KafkaSinkAttacher kafkaSinkFactory;
    private final RedisSinkFactory redisSinkFactory;
    private final HttpSinkFactory httpSinkFactory;
    private final ClickHouseSinkFactory clickHouseSinkFactory;
    private final DorisSinkFactory dorisSinkFactory;
    private final JdbcSinkFactory jdbcSinkFactory;
    private final ElasticsearchSinkFactory elasticsearchSinkFactory;
    private final InfluxDbSinkFactory influxDbSinkFactory;
    private final HdfsFileSinkFactory hdfsFileSinkFactory;
    private final TransformOperatorFactory transformFactory;
    private final boolean testMode;
    private final ExecutionMode executionMode;
    private final String deploymentNamespace;

    public PipelineRuntime(StreamExecutionEnvironment env,
                           PipelineRuntimeDependencies dependencies,
                           boolean testMode,
                           ExecutionMode executionMode) {
        this(env, dependencies, testMode, executionMode, null);
    }

    public PipelineRuntime(StreamExecutionEnvironment env,
                           PipelineRuntimeDependencies dependencies,
                           boolean testMode,
                           ExecutionMode executionMode,
                           String deploymentNamespace) {
        this.env = env;
        this.kafkaSourceFactory = dependencies.kafkaSourceFactory();
        this.mockSourceFactory = dependencies.mockSourceFactory();
        this.elasticsearchSourceFactory = dependencies.elasticsearchSourceFactory();
        this.influxDbSourceFactory = dependencies.influxDbSourceFactory();
        this.hdfsFileSourceFactory = dependencies.hdfsFileSourceFactory();
        this.redisSourceFactory = dependencies.redisSourceFactory();
        this.httpSourceFactory = dependencies.httpSourceFactory();
        this.mysqlCdcSourceFactory = dependencies.mysqlCdcSourceFactory();
        this.jdbcSourceFactory = dependencies.jdbcSourceFactory();
        this.kafkaSinkFactory = dependencies.kafkaSinkFactory();
        this.redisSinkFactory = dependencies.redisSinkFactory();
        this.httpSinkFactory = dependencies.httpSinkFactory();
        this.clickHouseSinkFactory = dependencies.clickHouseSinkFactory();
        this.dorisSinkFactory = dependencies.dorisSinkFactory();
        this.jdbcSinkFactory = dependencies.jdbcSinkFactory();
        this.elasticsearchSinkFactory = dependencies.elasticsearchSinkFactory();
        this.influxDbSinkFactory = dependencies.influxDbSinkFactory();
        this.hdfsFileSinkFactory = dependencies.hdfsFileSinkFactory();
        this.transformFactory = dependencies.transformFactory();
        this.testMode = testMode;
        this.executionMode = executionMode == null ? ExecutionMode.RUN : executionMode;
        this.deploymentNamespace = deploymentNamespace;
    }

    public void run(PipelineDefinition definition) {
        RuntimeGraphPlanner.Plan plan = new RuntimeGraphPlanner().plan(definition);
        Map<NodePortKey, DataStream<DataEntity>> streamsByOutputPort = new HashMap<>();

        for (String nodeId : plan.topologicalNodeIds()) {
            PipelineNode node = plan.nodeById().get(nodeId);
            if (node.type() == PipelineNodeType.SOURCE) {
                streamsByOutputPort.put(sourcePortKey(node), createSource(node));
                continue;
            }
            if (node.type() == PipelineNodeType.TRANSFORM) {
                TransformOutputs outputs = transformFactory.apply(
                        mergeInputsByPort(node, plan, streamsByOutputPort), node, executionMode);
                outputs.streamsByPort().forEach((portId, stream) -> {
                    DataStream<DataEntity> outputWithMetrics = stream.map(new OutputMetricsCollector(node.id()))
                            .name("output-metrics-" + node.id() + "-" + portId);
                    streamsByOutputPort.put(new NodePortKey(node.id(), portId), outputWithMetrics);
                });
                continue;
            }
            if (node.type() == PipelineNodeType.SINK) {
                attachSink(node, mergeSinkInput(node, plan, streamsByOutputPort), definition.pipelineId());
            }
        }
    }

    private void attachSink(PipelineNode sinkNode, DataStream<DataEntity> input, String pipelineId) {
        if (executionMode.interceptSinks()) {
            kafkaSinkFactory.attach(input, sinkNode, pipelineId, deploymentNamespace, checkpointingEnabled());
            return;
        }

        switch (sinkNode.operator()) {
            case KAFKA_SINK -> kafkaSinkFactory.attach(input, sinkNode, pipelineId, deploymentNamespace, checkpointingEnabled());
            case REDIS_SINK -> redisSinkFactory.attach(input, sinkNode);
            case HTTP_SINK -> httpSinkFactory.attach(input, sinkNode);
            case CLICKHOUSE_SINK -> clickHouseSinkFactory.attach(input, sinkNode);
            case DORIS_SINK -> dorisSinkFactory.attach(input, sinkNode);
            case JDBC_SINK, MYSQL_SINK, POSTGRESQL_SINK -> jdbcSinkFactory.attach(input, sinkNode);
            case ELASTICSEARCH_SINK -> elasticsearchSinkFactory.attach(input, sinkNode);
            case INFLUXDB_SINK -> influxDbSinkFactory.attach(input, sinkNode);
            case HDFS_FILE_SINK -> hdfsFileSinkFactory.attach(input, sinkNode);
            default -> throw new IllegalArgumentException(
                    "Unsupported sink operator for runtime execution: " + sinkNode.operator());
        }
    }

    private boolean checkpointingEnabled() {
        return env.getCheckpointConfig().isCheckpointingEnabled()
                && env.getCheckpointConfig().getCheckpointInterval() > 0;
    }

    private DataStream<DataEntity> createSource(PipelineNode sourceNode) {
        boolean useMockSource = executionMode.forceMockSources()
                || testMode
                || sourceNode.config().path("useMockSource").asBoolean(false);
        DataStream<DataEntity> sourceStream;
        if (useMockSource) {
            sourceStream = mockSourceFactory.create(env, sourceNode);
        } else {
            sourceStream = switch (sourceNode.operator()) {
                case KAFKA_SOURCE -> kafkaSourceFactory.create(env, sourceNode);
                case REDIS_SOURCE -> redisSourceFactory.create(env, sourceNode);
                case HTTP_SOURCE -> httpSourceFactory.create(env, sourceNode);
                case MYSQL_CDC_SOURCE -> mysqlCdcSourceFactory.create(env, sourceNode);
                case JDBC_SOURCE, MYSQL_SOURCE, POSTGRESQL_SOURCE -> jdbcSourceFactory.create(env, sourceNode);
                case ELASTICSEARCH_SOURCE -> elasticsearchSourceFactory.create(env, sourceNode);
                case INFLUXDB_SOURCE -> influxDbSourceFactory.create(env, sourceNode);
                case HDFS_FILE_SOURCE -> hdfsFileSourceFactory.create(env, sourceNode);
                default -> throw new IllegalArgumentException(
                        "Unsupported source operator for runtime execution: " + sourceNode.operator());
            };
        }
        return sourceStream.map(new OutputMetricsCollector(sourceNode.id()))
                .name("output-metrics-" + sourceNode.id() + "-" + sourceOutputPort(sourceNode));
    }

    private DataStream<DataEntity> mergeSinkInput(PipelineNode node,
                                                  RuntimeGraphPlanner.Plan plan,
                                                  Map<NodePortKey, DataStream<DataEntity>> streamsByOutputPort) {
        Map<String, DataStream<DataEntity>> inputsByPort = mergeInputsByPort(node, plan, streamsByOutputPort);
        String inputPortId = sinkInputPort(node);
        DataStream<DataEntity> input = inputsByPort.get(inputPortId);
        if (input == null) {
            throw new IllegalArgumentException(
                    "Node " + node.id() + " does not have an executable input path on " + inputPortId + ".");
        }
        return input;
    }

    private Map<String, DataStream<DataEntity>> mergeInputsByPort(PipelineNode node,
                                                                  RuntimeGraphPlanner.Plan plan,
                                                                  Map<NodePortKey, DataStream<DataEntity>> streamsByOutputPort) {
        Map<String, DataStream<DataEntity>> mergedInputs = new LinkedHashMap<>();
        for (var entry : plan.incomingByPort().entrySet()) {
            if (!node.id().equals(entry.getKey().nodeId())) {
                continue;
            }
            DataStream<DataEntity> merged = mergePortInputs(node, entry.getKey(), entry.getValue(), streamsByOutputPort);
            mergedInputs.put(entry.getKey().inputPortId(), merged);
        }
        if (mergedInputs.isEmpty()) {
            throw new IllegalArgumentException("Node " + node.id() + " does not have an executable input path.");
        }
        return Map.copyOf(mergedInputs);
    }

    private DataStream<DataEntity> mergePortInputs(PipelineNode node,
                                                   NodeInputKey inputKey,
                                                   List<com.streamcraft.core.model.PipelineEdge> edges,
                                                   Map<NodePortKey, DataStream<DataEntity>> streamsByOutputPort) {
        List<DataStream<DataEntity>> inputStreams = new ArrayList<>();
        for (var edge : edges) {
            DataStream<DataEntity> upstreamStream = streamsByOutputPort.get(
                    new NodePortKey(edge.sourceNodeId(), edge.sourcePortId()));
            if (upstreamStream == null) {
                throw new IllegalArgumentException("Missing stream for edge source node: " + edge.sourceNodeId());
            }
            inputStreams.add(upstreamStream);
        }
        DataStream<DataEntity> mergedStream = inputStreams.get(0);
        if (inputStreams.size() > 1) {
            @SuppressWarnings("unchecked")
            DataStream<DataEntity>[] additionalStreams = inputStreams.subList(1, inputStreams.size())
                    .toArray(DataStream[]::new);
            mergedStream = mergedStream.union(additionalStreams);
        }
        return mergedStream.map(new InputMetricsCollector(node.id()))
                .name("input-metrics-" + node.id() + "-" + inputKey.inputPortId());
    }

    private NodePortKey sourcePortKey(PipelineNode sourceNode) {
        return new NodePortKey(sourceNode.id(), sourceOutputPort(sourceNode));
    }

    private String sourceOutputPort(PipelineNode sourceNode) {
        return RuntimePortContract.forOperator(sourceNode.operator().name()).singleOutputPort();
    }

    private String sinkInputPort(PipelineNode sinkNode) {
        return RuntimePortContract.forOperator(sinkNode.operator().name()).singleInputPort();
    }
}

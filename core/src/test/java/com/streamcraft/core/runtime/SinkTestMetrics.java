package com.streamcraft.core.runtime;

import java.lang.reflect.Proxy;
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.SimpleCounter;
import org.apache.flink.metrics.groups.OperatorMetricGroup;

final class SinkTestMetrics {
    private final Map<String, Counter> counters = new HashMap<>();

    SinkTestMetrics(CheckpointedBatchSink sink) {
        ClassLoader loader = getClass().getClassLoader();
        OperatorMetricGroup metrics = (OperatorMetricGroup) Proxy.newProxyInstance(
                loader, new Class<?>[] {OperatorMetricGroup.class}, (proxy, method, args) -> {
                    if (method.getName().equals("counter")) {
                        return counters.computeIfAbsent((String) args[0], name -> new SimpleCounter());
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
        sink.setRuntimeContext((RuntimeContext) Proxy.newProxyInstance(
                loader, new Class<?>[] {RuntimeContext.class}, (proxy, method, args) -> {
                    if (method.getName().equals("getMetricGroup")) {
                        return metrics;
                    }
                    throw new UnsupportedOperationException(method.getName());
                }));
    }

    long count(String name) {
        return counters.get(name).getCount();
    }
}

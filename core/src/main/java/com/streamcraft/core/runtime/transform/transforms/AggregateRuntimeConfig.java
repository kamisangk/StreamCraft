package com.streamcraft.core.runtime.transform.transforms;

import com.streamcraft.shared.aggregation.AggregateConfig;
import com.streamcraft.shared.aggregation.AggregateConfig.AggregationFunction;
import com.streamcraft.shared.aggregation.AggregateConfig.EventTimeUnit;
import com.streamcraft.shared.aggregation.AggregateConfig.OutputMode;
import com.streamcraft.shared.aggregation.AggregateConfig.SortDirection;
import com.streamcraft.shared.aggregation.AggregateConfig.TimeMode;
import com.streamcraft.shared.aggregation.AggregateConfig.TimeUnit;
import com.streamcraft.shared.aggregation.AggregateConfig.WindowType;
import com.streamcraft.shared.fields.FieldPathSupport;
import com.streamcraft.shared.fields.FieldPathSupport.CompiledPath;
import java.io.Serializable;
import java.util.List;

final class AggregateRuntimeConfig {

    private AggregateRuntimeConfig() {
    }

    static RuntimeAggregateConfig from(AggregateConfig config) {
        return RuntimeAggregateConfig.from(config);
    }

    private static CompiledPath compile(String path) {
        return FieldPathSupport.compile(path == null ? "" : path.trim());
    }

    record RuntimeAggregateConfig(
            boolean grouped,
            WindowType windowType,
            TimeMode timeMode,
            TimeUnit timeUnit,
            long windowSize,
            long windowSlide,
            long watermarkDelay,
            long allowedLateness,
            int maxCollectSize,
            long countWindowSize,
            CompiledPath eventTimePath,
            EventTimeUnit eventTimeUnit,
            OutputMode outputMode,
            String windowStartField,
            String windowEndField,
            List<CompiledPath> groupPaths,
            List<RuntimeAggregationSpec> aggregations) implements Serializable {

        private static final long serialVersionUID = 1L;

        private static RuntimeAggregateConfig from(AggregateConfig config) {
            return new RuntimeAggregateConfig(
                    config.grouped(),
                    config.windowType(),
                    config.timeMode(),
                    config.timeUnit(),
                    config.windowSize(),
                    config.windowSlide(),
                    config.watermarkDelay(),
                    config.allowedLateness(),
                    config.maxCollectSize(),
                    config.countWindowSize(),
                    compile(config.eventTimeField()),
                    config.eventTimeUnit(),
                    config.outputMode(),
                    config.windowStartField(),
                    config.windowEndField(),
                    config.groupBy().stream()
                            .map(AggregateRuntimeConfig::compile)
                            .toList(),
                    config.aggregations().stream()
                            .map(spec -> new RuntimeAggregationSpec(
                                    spec.function(),
                                    compile(spec.field()),
                                    spec.outputField(),
                                    compile(spec.sortField()),
                                    spec.sortDirection(),
                                    spec.limit()))
                            .toList());
        }

        boolean timeWindow() {
            return windowType == WindowType.TUMBLING_TIME || windowType == WindowType.SLIDING_TIME;
        }
    }

    record RuntimeAggregationSpec(
            AggregationFunction function,
            CompiledPath fieldPath,
            String outputField,
            CompiledPath sortPath,
            SortDirection sortDirection,
            int limit) implements Serializable {

        private static final long serialVersionUID = 1L;
    }
}

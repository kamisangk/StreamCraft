package com.streamcraft.core.runtime;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.shared.influxdb.InfluxDbSourceConfig;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.connector.source.*;
import org.apache.flink.core.io.SimpleVersionedSerializer;
final class InfluxDbSource implements Source<DataEntity, InfluxDbSourceSplit, InfluxDbSourceEnumeratorState> {
    private static final long serialVersionUID = 1L; private final InfluxDbSourceConfig config;
    InfluxDbSource(InfluxDbSourceConfig config){this.config=config;}
    public Boundedness getBoundedness(){return config.readMode()==InfluxDbSourceConfig.ReadMode.FULL?Boundedness.BOUNDED:Boundedness.CONTINUOUS_UNBOUNDED;}
    public SourceReader<DataEntity,InfluxDbSourceSplit> createReader(SourceReaderContext c){return new InfluxDbSourceReader(c,config);}
    public SplitEnumerator<InfluxDbSourceSplit,InfluxDbSourceEnumeratorState> createEnumerator(SplitEnumeratorContext<InfluxDbSourceSplit> c){return new InfluxDbSourceEnumerator(c,initial(),config);}
    public SplitEnumerator<InfluxDbSourceSplit,InfluxDbSourceEnumeratorState> restoreEnumerator(SplitEnumeratorContext<InfluxDbSourceSplit> c, InfluxDbSourceEnumeratorState s){return new InfluxDbSourceEnumerator(c,s==null?initial():s,config);}
    public SimpleVersionedSerializer<InfluxDbSourceSplit> getSplitSerializer(){return new InfluxDbSourceSplitSerializer();}
    public SimpleVersionedSerializer<InfluxDbSourceEnumeratorState> getEnumeratorCheckpointSerializer(){return new InfluxDbSourceEnumeratorStateSerializer();}
    private InfluxDbSourceEnumeratorState initial(){return new InfluxDbSourceEnumeratorState(splitPlan(config));}
    static List<InfluxDbSourceSplit> splitPlan(InfluxDbSourceConfig config) {
        var state = new IncrementalSourceState(config.cursorType().name(), config.cursorField(),
                config.initialCursorValue().isBlank() ? null : config.initialCursorValue(),
                config.idField().isBlank() ? null : config.idField(), null);
        if (!config.splitEnabled()) {
            return List.of(new InfluxDbSourceSplit("influxdb-source", state, 0));
        }
        List<InfluxDbSourceSplit> result = new ArrayList<>();
        if (!config.splitMeasurements().isEmpty()) {
            for (String measurement : config.splitMeasurements()) {
                result.add(new InfluxDbSourceSplit("influxdb:measurement:" + measurement, state,
                        result.size(), measurement, "", "", false));
            }
            return List.copyOf(result);
        }
        var range = config.splitRange();
        BigInteger start = range.start();
        for (int index = 0; index < config.splitCount(); index++) {
            boolean last = index == config.splitCount() - 1;
            BigInteger lower = start.subtract(range.overlap()).max(range.start());
            BigInteger upper = last ? range.end() : start.add(range.width());
            String id = "influxdb:" + config.splitField() + ":" + index + "/" + config.splitCount();
            result.add(new InfluxDbSourceSplit(id, state, index, "", lower.toString(), upper.toString(), last));
            start = upper;
        }
        return List.copyOf(result);
    }
}

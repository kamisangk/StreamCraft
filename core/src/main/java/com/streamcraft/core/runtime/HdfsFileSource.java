package com.streamcraft.core.runtime;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.shared.file.HdfsFileSourceConfig;
import java.util.List;
import java.util.Set;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.core.io.SimpleVersionedSerializer;

final class HdfsFileSource implements Source<DataEntity, HdfsFileSourceSplit, HdfsFileEnumeratorState> {
    private static final long serialVersionUID = 1L;
    private final HdfsFileSourceConfig config;

    HdfsFileSource(HdfsFileSourceConfig config) {
        this.config = config;
    }

    @Override
    public Boundedness getBoundedness() {
        return config.readMode() == HdfsFileSourceConfig.ReadMode.INCREMENTAL && config.maxPolls() == 0
                ? Boundedness.CONTINUOUS_UNBOUNDED : Boundedness.BOUNDED;
    }

    @Override
    public HdfsFileSourceReader createReader(SourceReaderContext context) {
        return new HdfsFileSourceReader(context, config);
    }

    @Override
    public HdfsFileEnumerator createEnumerator(SplitEnumeratorContext<HdfsFileSourceSplit> context) {
        return restoreEnumerator(context, new HdfsFileEnumeratorState(List.of(), Set.of()));
    }

    @Override
    public HdfsFileEnumerator restoreEnumerator(SplitEnumeratorContext<HdfsFileSourceSplit> context,
            HdfsFileEnumeratorState state) {
        return new HdfsFileEnumerator(context, config, state);
    }

    @Override
    public SimpleVersionedSerializer<HdfsFileSourceSplit> getSplitSerializer() {
        return new HdfsFileSourceSplitSerializer();
    }

    @Override
    public SimpleVersionedSerializer<HdfsFileEnumeratorState> getEnumeratorCheckpointSerializer() {
        return new HdfsFileEnumeratorStateSerializer();
    }
}

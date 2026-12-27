package com.streamcraft.core.runtime;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.apache.flink.core.io.SimpleVersionedSerializer;

final class HdfsFileEnumeratorStateSerializer implements SimpleVersionedSerializer<HdfsFileEnumeratorState> {
    private static final int VERSION = 2;
    private final HdfsFileSourceSplitSerializer splitSerializer = new HdfsFileSourceSplitSerializer();

    @Override
    public int getVersion() {
        return VERSION;
    }

    @Override
    public byte[] serialize(HdfsFileEnumeratorState state) throws IOException {
        if (state == null) state = new HdfsFileEnumeratorState(List.of(), Set.of());
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream output = new DataOutputStream(bytes)) {
            output.writeByte(VERSION);
            output.writeInt(state.pendingSplits().size());
            for (HdfsFileSourceSplit split : state.pendingSplits()) {
                writeBytes(output, splitSerializer.serialize(split));
            }
            output.writeInt(state.knownSplitIds().size());
            for (String id : state.knownSplitIds().stream().sorted().toList()) {
                writeBytes(output, id.getBytes(StandardCharsets.UTF_8));
            }
            output.writeInt(state.completedPolls());
        }
        return bytes.toByteArray();
    }

    private static void writeBytes(DataOutputStream output, byte[] bytes) throws IOException {
        output.writeInt(bytes.length);
        output.write(bytes);
    }

    @Override
    public HdfsFileEnumeratorState deserialize(int version, byte[] data) throws IOException {
        if ((version != 1 && version != VERSION) || data == null) {
            throw new IOException("Invalid HDFS enumerator state.");
        }
        try (DataInputStream input = new DataInputStream(new ByteArrayInputStream(data))) {
            if (input.readUnsignedByte() != version) throw new IOException("Invalid HDFS enumerator marker.");
            List<HdfsFileSourceSplit> pending = new ArrayList<>();
            int splitCount = readLength(input);
            for (int i = 0; i < splitCount; i++) {
                pending.add(splitSerializer.deserialize(1, input.readNBytes(readLength(input))));
            }
            Set<String> known = new LinkedHashSet<>();
            int knownCount = readLength(input);
            for (int i = 0; i < knownCount; i++) {
                known.add(IncrementalSourceStateSerializerSupport.readString(input, "HDFS known split id"));
            }
            int completedPolls = version == 1 ? 0 : input.readInt();
            if (completedPolls < 0 || input.available() != 0) throw new IOException("Invalid HDFS enumerator state.");
            return new HdfsFileEnumeratorState(pending, known, completedPolls);
        }
    }

    private static int readLength(DataInputStream input) throws IOException {
        int length = input.readInt();
        if (length < 0 || length > input.available()) throw new IOException("Invalid HDFS enumerator length.");
        return length;
    }
}

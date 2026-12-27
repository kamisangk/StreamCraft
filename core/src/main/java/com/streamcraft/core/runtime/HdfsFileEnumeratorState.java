package com.streamcraft.core.runtime;

import java.io.Serializable;
import java.util.List;
import java.util.Set;

record HdfsFileEnumeratorState(List<HdfsFileSourceSplit> pendingSplits, Set<String> knownSplitIds,
        int completedPolls) implements Serializable {
    private static final long serialVersionUID = 1L;

    HdfsFileEnumeratorState(List<HdfsFileSourceSplit> pendingSplits, Set<String> knownSplitIds) {
        this(pendingSplits, knownSplitIds, 0);
    }

    HdfsFileEnumeratorState {
        pendingSplits = pendingSplits == null ? List.of() : List.copyOf(pendingSplits);
        knownSplitIds = knownSplitIds == null ? Set.of() : Set.copyOf(knownSplitIds);
    }
}

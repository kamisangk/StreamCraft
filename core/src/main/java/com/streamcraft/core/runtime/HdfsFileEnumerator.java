package com.streamcraft.core.runtime;

import com.streamcraft.shared.file.HdfsFileSourceConfig;
import com.streamcraft.shared.file.HdfsFileSourceConfig.ReadMode;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.connector.source.SplitsAssignment;
import org.apache.flink.core.fs.FileStatus;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.Path;

final class HdfsFileEnumerator implements SplitEnumerator<HdfsFileSourceSplit, HdfsFileEnumeratorState> {
    private final SplitEnumeratorContext<HdfsFileSourceSplit> context;
    private final HdfsFileSourceConfig config;
    private final Map<String, HdfsFileSourceSplit> pending = new LinkedHashMap<>();
    private final Set<String> known = new HashSet<>();
    private final Set<Integer> waiting = new TreeSet<>();
    private final Set<Integer> noMoreSignaled = new HashSet<>();
    private final Pattern include;
    private final Pattern exclude;
    private volatile boolean boundedDiscoveryComplete;
    private int completedPolls;

    HdfsFileEnumerator(SplitEnumeratorContext<HdfsFileSourceSplit> context, HdfsFileSourceConfig config,
            HdfsFileEnumeratorState state) {
        this.context = context;
        this.config = config;
        include = config.fileFilterPattern().isBlank() ? null : Pattern.compile(config.fileFilterPattern());
        exclude = config.fileExcludePattern().isBlank() ? null : Pattern.compile(config.fileExcludePattern());
        completedPolls = state.completedPolls();
        known.addAll(state.knownSplitIds());
        state.pendingSplits().forEach(split -> pending.put(split.splitId(), split));
    }

    @Override
    public void start() {
        if (config.readMode() == ReadMode.INCREMENTAL) {
            if (config.maxPolls() > 0 && completedPolls >= config.maxPolls()) {
                boundedDiscoveryComplete = true;
                assign();
                return;
            }
            context.callAsync(this::discoverFiles, this::handleDiscovery, 0L, config.pollIntervalMillis());
            return;
        }
        try {
            List<HdfsFileSourceSplit> files = discoverFiles();
            handleDiscovery(files, null);
        } catch (IOException exception) {
            throw new IllegalStateException("HDFS File Source discovery failed: " + exception.getMessage(), exception);
        }
    }

    @Override
    public void handleSplitRequest(int id, String hostname) {
        waiting.add(id);
        assign();
    }

    @Override
    public void addReader(int id) {
        noMoreSignaled.remove(id);
        waiting.add(id);
        assign();
    }

    @Override
    public void addSplitsBack(List<HdfsFileSourceSplit> splits, int id) {
        if (splits != null) {
            splits.stream().filter(split -> !split.state().completed())
                    .sorted(Comparator.comparing(HdfsFileSourceSplit::splitId))
                    .forEach(split -> pending.put(split.splitId(), split));
        }
        waiting.add(id);
        assign();
    }

    @Override
    public HdfsFileEnumeratorState snapshotState(long checkpointId) {
        return new HdfsFileEnumeratorState(new ArrayList<>(pending.values()), known, completedPolls);
    }

    @Override
    public void close() { }

    private List<HdfsFileSourceSplit> discoverFiles() throws IOException {
        if (boundedDiscoveryComplete) return List.of();
        Path root = HdfsFileRuntimeSupport.resolvePath(config.defaultFs(), config.path());
        FileSystem fs = root.getFileSystem();
        FileStatus status = fs.getFileStatus(root);
        List<HdfsFileSourceSplit> discovered = new ArrayList<>();
        if (!status.isDir()) {
            if (!hidden(root)) {
                addFile(root, status, discovered);
            }
            return discovered;
        }
        ArrayDeque<Path> directories = new ArrayDeque<>();
        directories.add(root);
        while (!directories.isEmpty()) {
            FileStatus[] children = fs.listStatus(directories.removeFirst());
            if (children == null) {
                continue;
            }
            for (FileStatus child : children) {
                Path path = child.getPath();
                if (hidden(path)) {
                    continue;
                }
                if (!child.isDir()) {
                    addFile(path, child, discovered);
                } else if (config.recursive()) {
                    directories.addLast(path);
                }
            }
        }
        return discovered;
    }

    private boolean hidden(Path path) {
        return config.excludeHiddenFiles() && (path.getName().startsWith(".") || path.getName().startsWith("_"));
    }

    private static boolean matches(Pattern pattern, Path path) {
        return pattern.matcher(path.getName()).matches() || pattern.matcher(path.toString()).matches();
    }

    private void addFile(Path path, FileStatus status, List<HdfsFileSourceSplit> discovered) {
        if ((include != null && !matches(include, path)) || (exclude != null && matches(exclude, path))) {
            return;
        }
        if (config.readMode() == ReadMode.INCREMENTAL
                && System.currentTimeMillis() - status.getModificationTime() < config.pollIntervalMillis()) {
            return;
        }
        String fingerprint = path + ":" + status.getLen() + ":" + status.getModificationTime();
        discovered.add(new HdfsFileSourceSplit(fingerprint, new HdfsFileSourceState(
                path.toString(), fingerprint, 0, 0, config.fileFormatType().name(), false, false)));
    }

    private void handleDiscovery(List<HdfsFileSourceSplit> discovered, Throwable error) {
        if (boundedDiscoveryComplete) return;
        if (error != null) {
            throw new IllegalStateException("HDFS File Source discovery failed: " + error.getMessage(), error);
        }
        // A poll is a complete directory scan, including scans for which all files were excluded.
        if (config.readMode() == ReadMode.FULL) {
            boundedDiscoveryComplete = true;
        } else if (config.maxPolls() > 0) {
            boundedDiscoveryComplete = ++completedPolls >= config.maxPolls();
        }
        // Only the coordinator thread may advance known and pending together relative to a checkpoint.
        for (HdfsFileSourceSplit split : discovered) {
            if (known.add(split.splitId())) {
                pending.put(split.splitId(), split);
            }
        }
        assign();
    }

    private void assign() {
        if (pending.isEmpty()) {
            signalBoundedReaders();
            return;
        }
        Map<Integer, ?> readers = context.registeredReaders();
        List<Integer> targets = waiting.stream().filter(readers::containsKey).toList();
        if (targets.isEmpty()) {
            targets = readers.keySet().stream().sorted().toList();
        }
        if (targets.isEmpty()) {
            return;
        }
        Map<Integer, List<HdfsFileSourceSplit>> assignments = new LinkedHashMap<>();
        int index = 0;
        for (HdfsFileSourceSplit split : pending.values()) {
            int id = targets.get(index++ % targets.size());
            assignments.computeIfAbsent(id, key -> new ArrayList<>()).add(split);
        }
        context.assignSplits(new SplitsAssignment<>(assignments));
        pending.clear();
        waiting.removeAll(assignments.keySet());
        signalBoundedReaders();
    }

    private void signalBoundedReaders() {
        if (boundedDiscoveryComplete && pending.isEmpty()) {
            context.registeredReaders().keySet().stream().sorted().filter(noMoreSignaled::add)
                    .forEach(context::signalNoMoreSplits);
        }
    }
}

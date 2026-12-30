function normalizeMetricCollectionStatus(value, fallback) {
    const normalized = typeof value === "string" ? value.trim().toUpperCase() : "";
    switch (normalized) {
        case MONITOR_METRIC_STATUS.AVAILABLE:
        case MONITOR_METRIC_STATUS.PARTIAL:
        case MONITOR_METRIC_STATUS.NO_DATA:
        case MONITOR_METRIC_STATUS.UNAVAILABLE:
        case MONITOR_METRIC_STATUS.NOT_REQUESTED:
            return normalized;
        default:
            return fallback || MONITOR_METRIC_STATUS.AVAILABLE;
    }
}

function parseMetricNumber(value) {
    if (value === null || value === undefined) {
        return null;
    }
    if (typeof value === "number") {
        return Number.isFinite(value) ? value : null;
    }
    if (typeof value !== "string" || value.trim() === "") {
        return null;
    }
    const numericValue = Number(value);
    return Number.isFinite(numericValue) ? numericValue : null;
}

function monitorMetricStatusTone(status) {
    switch (status) {
        case MONITOR_METRIC_STATUS.UNAVAILABLE:
            return "error";
        case MONITOR_METRIC_STATUS.PARTIAL:
            return "warning";
        case MONITOR_METRIC_STATUS.NO_DATA:
        case MONITOR_METRIC_STATUS.NOT_REQUESTED:
            return "muted";
        default:
            return "info";
    }
}

function monitorMetricStatusText(status, metrics) {
    switch (status) {
        case MONITOR_METRIC_STATUS.PARTIAL:
            return t("studio.monitor.metrics.partial", "Metrics partially available");
        case MONITOR_METRIC_STATUS.NO_DATA:
            return t("studio.monitor.metrics.empty", "No realtime metrics");
        case MONITOR_METRIC_STATUS.UNAVAILABLE:
            return t("studio.monitor.metrics.errorPreserved", "Metrics fetch failed. The current DAG view is preserved.");
        case MONITOR_METRIC_STATUS.NOT_REQUESTED:
            return t("studio.monitor.metrics.notRequested", "Metrics not requested");
        case MONITOR_METRIC_STATUS.AVAILABLE:
        default:
            return metrics?.status
                ? t("studio.monitor.runStatus", "Run status: {0}", [metrics.status])
                : t("studio.monitor.metrics.updated", "Metrics updated");
    }
}

function preserveUnavailableMonitorMetric(previous, entry, statusText) {
    const preserved = previous ? { ...previous } : {};
    return {
        ...preserved,
        inputRecords: parseMetricNumber(preserved.inputRecords),
        outputRecords: parseMetricNumber(preserved.outputRecords),
        inputRate: parseMetricNumber(preserved.inputRate),
        outputRate: parseMetricNumber(preserved.outputRate),
        collectionStatus: MONITOR_METRIC_STATUS.UNAVAILABLE,
        unavailableReason: entry?.unavailableReason || preserved.unavailableReason || null,
        statusTone: "error",
        statusText
    };
}

function formatMetricCount(value) {
    const numericValue = parseMetricNumber(value);
    if (numericValue === null) {
        return "--";
    }
    if (Math.abs(numericValue) >= 1000000000) {
        return `${(numericValue / 1000000000).toFixed(1)}B`;
    }
    if (Math.abs(numericValue) >= 1000000) {
        return `${(numericValue / 1000000).toFixed(1)}M`;
    }
    if (Math.abs(numericValue) >= 1000) {
        return `${(numericValue / 1000).toFixed(1)}K`;
    }
    return `${numericValue}`;
}

function formatMetricRate(value) {
    const numericValue = parseMetricNumber(value);
    if (numericValue === null) {
        return "--";
    }
    return `${formatMetricCount(Number(numericValue.toFixed(2)))}/s`;
}

function calculateRate(currentValue, previousValue, intervalSeconds) {
    const current = parseMetricNumber(currentValue);
    const previous = parseMetricNumber(previousValue);
    if (current === null || previous === null || !Number.isFinite(intervalSeconds) || current < previous || intervalSeconds <= 0) {
        return null;
    }
    return (current - previous) / intervalSeconds;
}

function monitorMetricsForNode(nodeId) {
    return state.monitorMetricsByNodeId.get(nodeId) || null;
}

function bindMonitorActions() {
    byId("refresh-button")?.addEventListener("click", refreshMonitorMetrics);
    window.addEventListener("beforeunload", stopMonitorRefresh);
}

function updateMonitorLastRefresh(timestamp) {
    const element = byId("monitor-last-refresh");
    if (!element) {
        return;
    }
    const displayValue = timestamp ? new Date(timestamp).toLocaleString() : "--";
    element.textContent = t("monitorDetail.lastRefresh.value", "Last refresh: {0}", [displayValue]);
}

function applyMonitorMetrics(metrics) {
    const sampledAt = Date.now();
    const previousTotals = state.previousMonitorTotalsByNodeId;
    const previousMetrics = state.monitorMetricsByNodeId;
    const nextTotals = new Map();
    const nextMetrics = new Map();
    const hasMetricsPayload = metrics !== null && typeof metrics === "object";
    const pipelineStatus = hasMetricsPayload
        ? normalizeMetricCollectionStatus(metrics.collectionStatus, MONITOR_METRIC_STATUS.AVAILABLE)
        : MONITOR_METRIC_STATUS.NOT_REQUESTED;
    const entries = Array.isArray(metrics?.nodeMetrics) ? metrics.nodeMetrics : [];
    const entriesByNodeId = new Map();
    entries.forEach(entry => {
        const nodeId = entry?.nodeId === null || entry?.nodeId === undefined
            ? ""
            : String(entry.nodeId).trim();
        if (nodeId) {
            entriesByNodeId.set(nodeId, entry);
        }
    });
    const intervalSeconds = state.monitorLastSampleAt ? (sampledAt - state.monitorLastSampleAt) / 1000 : 0;

    if (pipelineStatus === MONITOR_METRIC_STATUS.UNAVAILABLE) {
        const unavailableNodeIds = new Set([
            ...previousMetrics.keys(),
            ...state.nodes.map(node => String(node?.id || "")).filter(Boolean),
            ...entriesByNodeId.keys()
        ]);
        const statusText = monitorMetricStatusText(pipelineStatus, metrics);
        unavailableNodeIds.forEach(nodeId => {
            const entry = entriesByNodeId.get(nodeId);
            const entryWithReason = metrics?.unavailableReason && !entry?.unavailableReason
                ? { ...(entry || {}), unavailableReason: metrics.unavailableReason }
                : entry;
            nextMetrics.set(
                nodeId,
                preserveUnavailableMonitorMetric(previousMetrics.get(nodeId), entryWithReason, statusText)
            );
        });

        state.monitorMetricsByNodeId = nextMetrics;
        state.previousMonitorTotalsByNodeId = new Map();
        state.monitorCollectionStatus = pipelineStatus;
        state.lastRunStatus = metrics?.status || state.lastRunStatus;
        state.lastMonitorRefreshAt = sampledAt;
        state.monitorLastSampleAt = null;
        updateMonitorLastRefresh(state.lastMonitorRefreshAt);
        renderStudio();
        return;
    }

    const nodeIds = new Set([
        ...state.nodes.map(node => String(node?.id || "")).filter(Boolean),
        ...entriesByNodeId.keys()
    ]);
    nodeIds.forEach(nodeId => {
        const entry = entriesByNodeId.get(nodeId);
        const hasExplicitNodeStatus = entry
            && Object.prototype.hasOwnProperty.call(entry, "collectionStatus")
            && entry.collectionStatus !== null
            && entry.collectionStatus !== undefined;
        const fallbackNodeStatus = entry
            ? pipelineStatus
            : (pipelineStatus === MONITOR_METRIC_STATUS.AVAILABLE || pipelineStatus === MONITOR_METRIC_STATUS.PARTIAL
                ? MONITOR_METRIC_STATUS.NO_DATA
                : pipelineStatus);
        let nodeStatus = normalizeMetricCollectionStatus(
            hasExplicitNodeStatus ? entry.collectionStatus : fallbackNodeStatus,
            fallbackNodeStatus
        );

        if (nodeStatus === MONITOR_METRIC_STATUS.UNAVAILABLE) {
            const statusText = monitorMetricStatusText(nodeStatus, metrics);
            nextMetrics.set(
                nodeId,
                preserveUnavailableMonitorMetric(previousMetrics.get(nodeId), entry, statusText)
            );
            return;
        }

        let inputRecords = parseMetricNumber(entry?.inputRecords);
        let outputRecords = parseMetricNumber(entry?.outputRecords);
        if (nodeStatus === MONITOR_METRIC_STATUS.AVAILABLE
                && (inputRecords === null || outputRecords === null)) {
            nodeStatus = MONITOR_METRIC_STATUS.UNAVAILABLE;
        }
        const statusText = monitorMetricStatusText(nodeStatus, metrics);
        if (nodeStatus === MONITOR_METRIC_STATUS.UNAVAILABLE) {
            nextMetrics.set(
                nodeId,
                preserveUnavailableMonitorMetric(previousMetrics.get(nodeId), entry, statusText)
            );
            return;
        }
        if (nodeStatus === MONITOR_METRIC_STATUS.NO_DATA
                || nodeStatus === MONITOR_METRIC_STATUS.NOT_REQUESTED) {
            inputRecords = null;
            outputRecords = null;
        }

        const previous = previousTotals.get(nodeId);
        const inputRate = calculateRate(inputRecords, previous?.inputRecords, intervalSeconds);
        const outputRate = calculateRate(outputRecords, previous?.outputRecords, intervalSeconds);
        const nodeMetric = {
            inputRecords,
            outputRecords,
            inputRate,
            outputRate,
            collectionStatus: nodeStatus,
            unavailableReason: entry?.unavailableReason || null,
            statusTone: monitorMetricStatusTone(nodeStatus),
            statusText
        };

        nextMetrics.set(nodeId, nodeMetric);
        if (inputRecords !== null || outputRecords !== null) {
            nextTotals.set(nodeId, { inputRecords, outputRecords });
        }
    });

    state.monitorMetricsByNodeId = nextMetrics;
    state.previousMonitorTotalsByNodeId = nextTotals;
    state.monitorCollectionStatus = pipelineStatus;
    state.lastRunStatus = metrics?.status || state.lastRunStatus;
    state.lastMonitorRefreshAt = sampledAt;
    state.monitorLastSampleAt = sampledAt;
    updateMonitorLastRefresh(state.lastMonitorRefreshAt);
    renderStudio();
}

function resetMonitorGraph() {
    state.nodes = [];
    state.edges = [];
    state.monitorRevision = null;
    state.monitorJobId = null;
    state.monitorMetricsByNodeId.clear();
    state.previousMonitorTotalsByNodeId.clear();
    state.monitorLastSampleAt = null;
    state.lastMonitorRefreshAt = null;
    state.lastRunStatus = null;
    updateMonitorLastRefresh(null);
}

function applyMonitorSample(graph, metrics, versions) {
    state.versions = versions;
    const matches = graph?.jobId && graph.jobId === metrics?.jobId && isRevision(graph.revision)
        && Array.isArray(graph.nodes) && graph.nodes.length && Array.isArray(graph.edges)
        && metrics.unavailableReason !== "UNVERIFIED_REVISION"
        && (!isRevision(versions?.acceptedRevision) || versions.acceptedRevision === graph.revision);
    if (!matches) {
        resetMonitorGraph();
        renderStudio();
        showMessage("info", t("studio.monitor.graphUnavailable", "The job revision could not be verified. The graph is hidden until the next refresh."));
        return;
    }
    if (graph.jobId !== state.monitorJobId || graph.revision !== state.monitorRevision) {
        resetMonitorGraph();
        state.monitorJobId = graph.jobId;
        state.monitorRevision = graph.revision;
        state.nodes = graph.nodes.map(node => ({
            ...node,
            type: toStudioNodeType(node.type),
            ui: clampCanvasNodePosition(node, node.ui?.x ?? 120, node.ui?.y ?? 120)
        }));
        state.edges = graph.edges.map(normalizeEdge);
    }
    byId("studio-message")?.classList.add("hidden");
    applyMonitorMetrics(metrics);
}

async function refreshMonitorMetrics() {
    const pipelineId = state.currentPipelineId;
    if (!isMonitorMode() || !pipelineId) {
        return;
    }

    if (state.monitorRefreshInFlight) {
        return;
    }

    state.monitorRefreshInFlight = true;
    const requestId = state.monitorRefreshRequestId + 1;
    state.monitorRefreshRequestId = requestId;
    const controller = new AbortController();
    const timeoutId = window.setTimeout(() => {
        controller.abort();
    }, MONITOR_REFRESH_TIMEOUT_MS);

    const current = () => requestId === state.monitorRefreshRequestId && pipelineId === state.currentPipelineId;
    const read = async path => {
        const response = await fetch(`/api/pipelines/${pipelineId}/${path}`, { signal: controller.signal });
        return response.ok ? response.json() : null;
    };
    try {
        const [graph, metrics, versions] = await Promise.all([
            read("monitor-graph"), read("metrics"), fetchPipelineVersions(pipelineId, controller.signal)
        ]);
        if (!current()) return;
        applyMonitorSample(graph, metrics, versions);
    } catch {
        if (!current()) return;
        state.versions = null;
        resetMonitorGraph();
        renderStudio();
        showMessage("error", t("studio.monitor.metrics.error", "Metrics fetch failed"));
    } finally {
        window.clearTimeout(timeoutId);
        if (requestId === state.monitorRefreshRequestId) {
            state.monitorRefreshInFlight = false;
        }
    }
}

function startMonitorRefresh() {
    stopMonitorRefresh();
    state.monitorRefreshTimer = window.setInterval(refreshMonitorMetrics, MONITOR_REFRESH_INTERVAL_MS);
}

function stopMonitorRefresh() {
    if (!state.monitorRefreshTimer) {
        return;
    }

    window.clearInterval(state.monitorRefreshTimer);
    state.monitorRefreshTimer = null;
}

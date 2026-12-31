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
        return Number.isFinite(value) && value >= 0 ? value : null;
    }
    if (typeof value !== "string" || value.trim() === "") {
        return null;
    }
    const numericValue = Number(value);
    return Number.isFinite(numericValue) && numericValue >= 0 ? numericValue : null;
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
            return t("studio.live.partial", "Metrics partially available");
        case MONITOR_METRIC_STATUS.NO_DATA:
            return t("studio.monitor.metrics.empty", "No realtime metrics");
        case MONITOR_METRIC_STATUS.UNAVAILABLE:
            return t("studio.monitor.metrics.errorPreserved", "Metrics fetch failed. The current DAG view is preserved.");
        case MONITOR_METRIC_STATUS.NOT_REQUESTED:
            return t("studio.live.notRequested", "Metrics not requested");
        case MONITOR_METRIC_STATUS.AVAILABLE:
        default:
            return metrics?.status
                ? t("studio.monitor.runStatus", "Run status: {0}", [metrics.status])
                : t("studio.monitor.metrics.updated", "Metrics updated");
    }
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
    if (!Number.isFinite(intervalSeconds) || intervalSeconds <= 0 || intervalSeconds > MONITOR_REFRESH_INTERVAL_MS * 2 / 1000
            || current === null || previous === null || current < previous) {
        return null;
    }
    return (current - previous) / intervalSeconds;
}

function monitorMetricsForNode(nodeId) {
    return state.monitorMetricsByNodeId.get(nodeId) || null;
}

function bindMonitorActions() {
    byId("refresh-button")?.addEventListener("click", refreshMonitorMetrics);
    window.addEventListener("focus", refreshMonitorMetrics);
    window.addEventListener("beforeunload", stopMonitorRefresh);
}

function monitorTime(value) {
    const date = value && new Date(value);
    return date && Number.isFinite(date.getTime()) ? date.toLocaleString(window.StreamCraftI18n?.locale) : "—";
}

function updateMonitorLastRefresh(requestedAt, sampledAt) {
    const element = byId("monitor-last-refresh");
    if (element) element.textContent = t("studio.live.request", "Requested {0}", [monitorTime(requestedAt)]);
    const sample = byId("monitor-data-time");
    if (sample) sample.textContent = t("studio.live.sample", "Sampled {0}", [monitorTime(sampledAt)]);
}

function clearMonitorMetrics() {
    state.monitorMetricsByNodeId.clear();
    state.previousMonitorTotalsByNodeId.clear();
    state.monitorLastSampleAt = null;
    state.monitorCollectionStatus = MONITOR_METRIC_STATUS.NOT_REQUESTED;
}

function applyMonitorMetrics(metrics) {
    const sampledAt = metrics?.sampledAt && new Date(metrics.sampledAt).getTime();
    const running = runtimeCategory(state.versions) === "RUNNING";
    if (running && sampledAt && state.monitorLastSampleAt && sampledAt <= state.monitorLastSampleAt) {
        // Replayed or out-of-order samples cannot refresh the displayed totals.
        metrics = null;
    }
    const interval = running && sampledAt && state.monitorLastSampleAt
        ? (sampledAt - state.monitorLastSampleAt) / 1000 : 0;
    const entries = new Map();
    if (Array.isArray(metrics?.nodeMetrics)) {
        for (const entry of metrics.nodeMetrics) {
            if (entry?.nodeId) entries.set(entry.nodeId, entry);
        }
    }
    const status = metrics ? normalizeMetricCollectionStatus(metrics.collectionStatus,
        metrics.collectionStatus ? "UNAVAILABLE" : "AVAILABLE") : "UNAVAILABLE";
    const totals = new Map();
    state.monitorCollectionStatus = status;
    state.monitorMetricsByNodeId.clear();
    for (const node of state.nodes) {
        const entry = entries.get(node.id);
        const nodeStatus = ["AVAILABLE", "PARTIAL"].includes(status)
            ? normalizeMetricCollectionStatus(entry?.collectionStatus, !entry ? "NO_DATA"
                : entry.collectionStatus ? "UNAVAILABLE" : status) : status;
        const measured = ["AVAILABLE", "PARTIAL"].includes(nodeStatus);
        const inputRecords = measured && node.type !== "SOURCE" ? parseMetricNumber(entry?.inputRecords) : null;
        const outputRecords = measured && node.type !== "SINK" ? parseMetricNumber(entry?.outputRecords) : null;
        const previous = state.previousMonitorTotalsByNodeId.get(node.id);
        const reason = entry?.unavailableReason || (!measured && metrics?.unavailableReason);
        const complete = (node.type === "SOURCE" || inputRecords !== null)
            && (node.type === "SINK" || outputRecords !== null);
        const quality = complete ? "AVAILABLE" : measured ? "PARTIAL" : nodeStatus;
        state.monitorMetricsByNodeId.set(node.id, {
            inputRecords, outputRecords,
            inputRate: calculateRate(inputRecords, previous?.inputRecords, interval),
            outputRate: calculateRate(outputRecords, previous?.outputRecords, interval),
            collectionStatus: quality,
            statusText: !complete && reason ? runtimeReasonText(reason) : monitorMetricStatusText(quality),
            statusTone: monitorMetricStatusTone(quality)
        });
        if (inputRecords !== null || outputRecords !== null) totals.set(node.id, { inputRecords, outputRecords });
    }
    state.previousMonitorTotalsByNodeId = running ? totals : new Map();
    state.monitorLastSampleAt = running && totals.size && sampledAt ? sampledAt : null;
    updateMonitorLastRefresh(state.lastMonitorRefreshAt, totals.size ? sampledAt : null);
}

function resetMonitorGraph() {
    state.nodes = [];
    state.edges = [];
    state.monitorRevision = null;
    state.monitorJobId = null;
    state.historicalGraph = false;
    clearMonitorMetrics();
    updateMonitorLastRefresh(state.lastMonitorRefreshAt, null);
}

function usableGraph(graph) {
    return graph?.jobId && isRevision(graph.revision) && Array.isArray(graph.nodes) && graph.nodes.length
        && Array.isArray(graph.edges);
}

function matchesAccepted(graph, versions) {
    return usableGraph(graph) && graph.jobId === versions?.jobId && graph.revision === versions.acceptedRevision;
}

function applyMonitorSample(graph, metrics, versions, history) {
    state.versions = versions;
    const category = runtimeCategory(versions);
    const legacy = !versions?.runtimeState && !versions?.jobId && versions?.runningVerified === true
        && usableGraph(graph) && graph.jobId === metrics?.jobId && graph.revision === versions.acceptedRevision
        && graph.revision === versions.runningRevision;
    if (legacy) state.versions = { ...versions, jobId: graph.jobId, runtimeState: "RUNNING" };
    const conflict = metrics?.unavailableReason === "UNVERIFIED_REVISION"
        || (metrics?.jobId && graph?.jobId && metrics.jobId !== graph.jobId)
        || (isRevision(metrics?.revision) && isRevision(graph?.revision) && metrics.revision !== graph.revision);
    const live = !conflict && (legacy || (matchesAccepted(graph, versions)
        && (category === "RUNNING" ? verifiedRunningRevision() !== null : ["STOPPED", "FAILED"].includes(category))));
    const projection = live ? graph : matchesAccepted(history, versions) ? history : null;
    if (!projection) {
        state.versions = versions;
        resetMonitorGraph();
        renderStudio();
        const reason = versions?.runtimeReason || history?.unavailableReason || graph?.unavailableReason;
        showMessage("info", runtimeReasonText(reason) || t("studio.live.unavailable", "Check the job and the runtime target."));
        return;
    }
    if (projection.jobId !== state.monitorJobId || projection.revision !== state.monitorRevision) {
        resetMonitorGraph();
        state.monitorJobId = projection.jobId;
        state.monitorRevision = projection.revision;
        state.nodes = projection.nodes.map(node => ({ ...node, type: toStudioNodeType(node.type) }));
        state.edges = projection.edges.map(normalizeEdge);
    }
    state.historicalGraph = !live;
    byId("studio-message")?.classList.add("hidden");
    if (live) {
        // A reconciled STOPPED record can correspond to either raw terminal state.
        const sameState = !metrics?.runtimeState || metrics.runtimeState === versions.runtimeState
            || (versions.runtimeState === "STOPPED" && ["CANCELED", "FINISHED"].includes(metrics.runtimeState));
        const matches = metrics?.jobId === graph.jobId && (legacy || metrics.revision === graph.revision)
            && sameState
            && (!metrics.status || legacy || metrics.status === category);
        applyMonitorMetrics(matches ? metrics : null);
    } else {
        clearMonitorMetrics();
        updateMonitorLastRefresh(state.lastMonitorRefreshAt, null);
    }
    renderStudio();
}

async function refreshMonitorMetrics() {
    const pipelineId = state.currentPipelineId;
    if (!isMonitorMode() || !pipelineId || state.monitorRefreshInFlight || document.hidden) return;
    state.monitorRefreshInFlight = true;
    state.lastMonitorRefreshAt = Date.now();
    const requestId = ++state.monitorRefreshRequestId;
    const controller = new AbortController();
    const timeoutId = window.setTimeout(() => controller.abort(), MONITOR_REFRESH_TIMEOUT_MS);
    const current = () => requestId === state.monitorRefreshRequestId && pipelineId === state.currentPipelineId;
    let denied = false;
    const read = async path => {
        try {
            const response = await fetch('/api/pipelines/' + pipelineId + '/' + path, { signal: controller.signal });
            if ([401, 403].includes(response.status) || response.redirected) denied = true;
            const data = response.ok && !denied ? await response.json() : null;
            const changedRevision = isRevision(data?.revision) && data.revision !== state.monitorRevision;
            if (current() && state.monitorJobId && (denied || changedRevision || (data?.jobId && data.jobId !== state.monitorJobId)
                    || (path === "versions" && data?.runtimeState && (data.acceptedRevision !== state.monitorRevision
                        || data.runtimeState !== state.versions?.runtimeState)))) {
                state.versions = null;
                resetMonitorGraph();
                renderStudio();
            }
            return data;
        } catch {
            return null;
        }
    };
    try {
        const graphRequest = read("monitor-graph");
        const metricsRequest = read("metrics");
        const versions = await read("versions");
        const graph = await graphRequest;
        if (!current()) return;
        const needsHistory = versions?.jobId && isRevision(versions.acceptedRevision) && !denied
            && (!matchesAccepted(graph, versions) || !["RUNNING", "STOPPED", "FAILED"].includes(runtimeCategory(versions)));
        const history = needsHistory ? await read("accepted-graph") : null;
        const metrics = await metricsRequest;
        if (!current()) return;
        if (denied) applyMonitorSample(null, null, null);
        else applyMonitorSample(graph, metrics, versions, history);
    } catch {
        if (!current()) return;
        resetMonitorGraph();
        renderStudio();
        showMessage("error", t("studio.monitor.graphUnavailable", "Graph unavailable"));
    } finally {
        window.clearTimeout(timeoutId);
        if (requestId === state.monitorRefreshRequestId) state.monitorRefreshInFlight = false;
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

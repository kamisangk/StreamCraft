const STUDIO_BOOTSTRAP = document.getElementById("studio-bootstrap");
const PAGE_MODE_EDITOR = "editor";
const PAGE_MODE_MONITOR = "monitor";
const MONITOR_REFRESH_INTERVAL_MS = 5000;
const MONITOR_REFRESH_TIMEOUT_MS = 4500;
const MONITOR_METRIC_STATUS = Object.freeze({
    AVAILABLE: "AVAILABLE",
    PARTIAL: "PARTIAL",
    NO_DATA: "NO_DATA",
    UNAVAILABLE: "UNAVAILABLE",
    NOT_REQUESTED: "NOT_REQUESTED"
});
const NODE_WIDTH = 236;
const NODE_HEIGHT = 120;
const CANVAS_NODE_PADDING = 24;
const PORT_CONTRACT = window.StreamCraftPipelinePortContract;
if (!PORT_CONTRACT) {
    throw new Error("StreamCraft pipeline port contract is unavailable.");
}
const FILTER_PORT_STACK_OUTSET_X = 6;
const DEFAULT_RUN_PARALLELISM = 1;
let edgeRefreshFrameId = null;

function refreshStudioIcons() {
    window.StreamCraftIcons?.refresh();
}

const HEADER_STATUS_META = {
    NEW: {
        label: t("studio.status.new", "Unsaved"),
        className: "sc-pill bg-slate-200 dark:bg-slate-800 text-slate-700 dark:text-slate-300 border border-slate-300 dark:border-slate-600"
    },
    SAVED: {
        label: t("studio.status.saved", "Saved"),
        className: "sc-pill bg-blue-50 dark:bg-blue-500/10 text-blue-700 dark:text-blue-200 border border-blue-200 dark:border-blue-500/30"
    },
    DIRTY: {
        label: t("studio.status.dirty", "Unsaved changes"),
        className: "sc-pill bg-amber-50 dark:bg-amber-500/10 text-amber-700 dark:text-amber-200 border border-amber-200 dark:border-amber-500/30"
    },
    RUNNING: {
        label: t("studio.status.running", "Running"),
        className: "sc-pill bg-emerald-50 dark:bg-emerald-500/10 text-emerald-700 dark:text-emerald-200 border border-emerald-200 dark:border-emerald-500/30"
    },
    STOPPED: {
        label: t("studio.status.stopped", "Stopped"),
        className: "sc-pill bg-slate-200 dark:bg-slate-800 text-slate-700 dark:text-slate-300 border border-slate-300 dark:border-slate-600"
    },
    FAILED: {
        label: t("studio.status.failed", "Run failed"),
        className: "sc-pill bg-red-50 dark:bg-red-500/10 text-red-700 dark:text-red-200 border border-red-200 dark:border-red-500/30"
    },
    UNKNOWN: {
        label: t("studio.status.unknown", "Unknown status"),
        className: "sc-pill bg-slate-200 dark:bg-slate-800 text-slate-700 dark:text-slate-300 border border-slate-300 dark:border-slate-600"
    }
};

const state = {
    currentPipelineId: STUDIO_BOOTSTRAP?.dataset.pipelineId || null,
    pageMode: STUDIO_BOOTSTRAP?.dataset.pageMode || PAGE_MODE_EDITOR,
    baseRevision: null,
    editSequence: 0,
    editorSession: 0,
    versions: null,
    versionRequestId: 0,
    pipelineMeta: { name: "", description: "" },
    runtimeTarget: null,
    nodes: [],
    edges: [],
    selectedNodeId: null,
    selectedEdgeId: null,
    dragState: null,
    connectState: null,
    hasUnsavedChanges: false,
    requestState: { saving: false, running: false, stopping: false },
    preview: { outputs: [], error: "", running: false },
    contextMenu: { visible: false, nodeId: null, x: 0, y: 0 },
    monitorRefreshTimer: null,
    monitorJobId: null,
    monitorRevision: null,
    lastMonitorRefreshAt: null,
    monitorLastSampleAt: null,
    monitorRefreshInFlight: false,
    monitorRefreshRequestId: 0,
    monitorMetricsByNodeId: new Map(),
    previousMonitorTotalsByNodeId: new Map(),
    monitorCollectionStatus: MONITOR_METRIC_STATUS.NOT_REQUESTED
};

function isEditorMode() {
    return state.pageMode === PAGE_MODE_EDITOR;
}

function isMonitorMode() {
    return state.pageMode === PAGE_MODE_MONITOR;
}

function markDirty(fromDraft = false) {
    state.editSequence++;
    if (fromDraft !== true) window.StreamCraftDraft?.invalidate();
    state.hasUnsavedChanges = true;
    window.StreamCraftDeployments?.sync();
}

function clearDirty() {
    state.hasUnsavedChanges = false;
}

function byId(id) {
    return document.getElementById(id);
}

function splitTopics(value) {
    return String(value || "")
        .split(",")
        .map(item => item.trim())
        .filter(Boolean);
}

function positiveIntegerValue(id, fallback) {
    const value = Number(byId(id)?.value);
    return Number.isInteger(value) && value > 0 ? value : fallback;
}

function cloneConfig(config) {
    return JSON.parse(JSON.stringify(config || {}));
}

function parseJsonValue(value, fallback) {
    try {
        return JSON.parse(value);
    } catch (error) {
        return fallback;
    }
}

function showMessage(kind, text) {
    const box = byId("studio-message");
    if (!box) {
        return;
    }

    box.classList.remove(
        "hidden",
        "border-emerald-500/30",
        "bg-emerald-500/10",
        "text-emerald-700",
        "dark:text-emerald-200",
        "border-red-500/30",
        "bg-red-500/10",
        "text-red-700",
        "dark:text-red-200",
        "border-blue-500/30",
        "bg-blue-500/10",
        "text-blue-700",
        "dark:text-blue-200"
    );

    if (kind === "success") {
        box.classList.add("border-emerald-500/30", "bg-emerald-500/10", "text-emerald-700", "dark:text-emerald-200");
    } else if (kind === "error") {
        box.classList.add("border-red-500/30", "bg-red-500/10", "text-red-700", "dark:text-red-200");
    } else {
        box.classList.add("border-blue-500/30", "bg-blue-500/10", "text-blue-700", "dark:text-blue-200");
    }

    box.textContent = text;
}

function normalizeRunStatus(status) {
    const value = String(status || "").toUpperCase();
    return HEADER_STATUS_META[value] ? value : "UNKNOWN";
}

function escapeHtml(value) {
    return String(value ?? "")
        .replace(/&/g, "&amp;")
        .replace(/</g, "&lt;")
        .replace(/>/g, "&gt;")
        .replace(/"/g, "&quot;")
        .replace(/'/g, "&#39;");
}

function findNodeById(nodeId) {
    return state.nodes.find(node => node.id === nodeId);
}

function nodeDisplayTitle(node) {
    return String(node?.displayName || node?.name || "").trim();
}

function syncPipelineMetaFromForm() {
    state.pipelineMeta.name = byId("pipeline-name")?.value?.trim?.() ?? state.pipelineMeta.name;
    state.pipelineMeta.description = byId("pipeline-description")?.value?.trim?.() ?? state.pipelineMeta.description;
}

function updateRuntimeResourceControls() {
    const resourcesPanel = byId("pipeline-runtime-resources");
    const hasRuntimeTarget = Boolean(state.runtimeTarget);

    resourcesPanel?.classList.toggle("hidden", !hasRuntimeTarget);

    if (resourcesPanel) {
        resourcesPanel.dataset.runtimeTargetType = state.runtimeTarget?.type || "";
    }
}

function runResourcePayload() {
    const payload = {};
    payload.parallelism = positiveIntegerValue("run-parallelism", DEFAULT_RUN_PARALLELISM);
    return payload;
}

function isRevision(value) {
    return Number.isSafeInteger(value) && value >= 0;
}

function verifiedRunningRevision() {
    const versions = state.versions;
    if (versions?.runningVerified !== true || !isRevision(versions.runningRevision)) return null;
    if (versions.runtimeState && (versions.runtimeState !== "RUNNING" || !versions.jobId
            || versions.acceptedRevision !== versions.runningRevision)) return null;
    if (!versions.runtimeState && (isEditorMode() || versions.runningRevision !== state.monitorRevision)) return null;
    return versions.runningRevision;
}

function renderVersions() {
    const summary = byId("studio-versions");
    if (!summary) return;
    const versions = state.versions;
    const running = verifiedRunningRevision();
    const label = value => isRevision(value) ? "v" + value : "\u2014";
    const parts = [];
    if (isEditorMode() && isRevision(state.baseRevision)) {
        parts.push(t("studio.version.editing", "Editing {0}", [label(state.baseRevision)]));
    }
    if (isRevision(versions?.editableRevision) && versions.editableRevision !== state.baseRevision) {
        parts.push(t("studio.version.saved", "Saved {0}", [label(versions.editableRevision)]));
    }
    if (state.currentPipelineId) {
        parts.push(t("studio.version.accepted", "Last accepted {0}", [label(versions?.acceptedRevision)]));
        if (!["STOPPED", "FAILED", "NOT_RUN"].includes(runtimeCategory(versions))) {
            parts.push(t("studio.version.running", "Running {0}", [running === null
                ? t("studio.version.unverified", "unverified") : label(running)]));
        }
    }
    if (state.currentPipelineId) {
        if (state.hasUnsavedChanges || !versions?.runtimeState) parts.push(runtimeLabel(versions));
        if (isMonitorMode() && versions?.jobId) parts.push("JobID " + versions.jobId);
        if (isMonitorMode() && state.historicalGraph) {
            parts.push(t("studio.live.history", "Historical accepted graph · no live metrics"));
        } else if (isMonitorMode() && ["STOPPED", "FAILED"].includes(runtimeCategory(versions))) {
            parts.push(t("studio.live.final", "Terminal job · historical counts"));
        }
        const observation = runtimeObservation(versions);
        if (observation) parts.push(observation);
    }
    summary.textContent = parts.join(" \u00b7 ");
}

function studioBusy() {
    return state.requestState.saving || state.requestState.running || state.requestState.stopping
        || Boolean(state.currentPipelineId && !isRevision(state.baseRevision));
}

function renderHeader() {
    window.StreamCraftDeployments?.sync();
    renderVersions();
    const title = byId("studio-title");
    const status = byId("studio-status");
    const saveButton = byId("save-pipeline-button");
    const runButton = byId("run-pipeline-button");
    const stopButton = byId("stop-pipeline-button");
    const runStatus = runtimeCategory(state.versions);

    if (title) {
        title.textContent = isMonitorMode()
            ? t("monitorDetail.title", "Pipeline monitor") + " #" + state.currentPipelineId
            : state.pipelineMeta.name || (state.currentPipelineId ? t("studio.title.edit", "Edit pipeline") : t("studio.title.new", "New pipeline"));
    }

    let statusKey = !state.currentPipelineId ? "NEW" : state.versions?.runtimeState || isMonitorMode()
        ? runStatus : "SAVED";
    if (state.hasUnsavedChanges) {
        statusKey = "DIRTY";
    }

    const statusMeta = HEADER_STATUS_META[statusKey] || HEADER_STATUS_META.UNKNOWN;
    if (status) {
        status.textContent = statusKey === runStatus ? runtimeLabel(state.versions) : statusMeta.label;
        status.className = statusMeta.className;
    }

    const isBusy = studioBusy();
    const isRunning = runStatus === "RUNNING";
    if (saveButton) {
        saveButton.disabled = isBusy;
        saveButton.classList.toggle("opacity-60", isBusy);
        saveButton.classList.toggle("cursor-not-allowed", isBusy);
    }
    if (runButton) {
        const disabled = isBusy || !canRunPipeline();
        runButton.disabled = disabled;
        runButton.classList.toggle("hidden", isRunning);
        runButton.classList.toggle("opacity-60", disabled);
        runButton.classList.toggle("cursor-not-allowed", disabled);
    }
    if (stopButton) {
        const disabled = isBusy || !canStopPipeline();
        stopButton.disabled = disabled;
        stopButton.classList.toggle("hidden", !isRunning);
        stopButton.classList.toggle("opacity-60", disabled);
        stopButton.classList.toggle("cursor-not-allowed", disabled);
    }
}

function buildDefinition() {
    syncPipelineMetaFromForm();
    syncSelectedNodeConfigFromInspector();

    return {
        pipelineId: state.currentPipelineId ? `pipeline-${state.currentPipelineId}` : `pipeline-${Date.now()}`,
        nodes: state.nodes.map(node => ({
            id: node.id,
            name: node.name,
            displayName: node.displayName || "",
            type: toDefinitionNodeType(node.type),
            operator: node.operator,
            config: cloneConfig(node.config),
            ui: {
                x: Math.round(Number(node.ui?.x ?? 120)),
                y: Math.round(Number(node.ui?.y ?? 120))
            }
        })),
        edges: state.edges.map(edge => ({
            id: edge.id,
            sourceNodeId: edge.sourceNodeId,
            sourcePortId: edge.sourcePortId,
            targetNodeId: edge.targetNodeId,
            targetPortId: edge.targetPortId
        }))
    };
}

function renderStudio() {
    renderHeader();
    renderNodes();
    renderEdges();
    renderInspector();
    renderPreviewResults();
    renderNodeContextMenu();
    scheduleEdgeRefresh();
}

function selectNode(nodeId) {
    hideNodeContextMenu();
    state.selectedNodeId = nodeId;
    state.selectedEdgeId = null;
    renderStudio();
}

function closeNodeInspector() {
    syncSelectedNodeConfigFromInspector();
    hideNodeContextMenu();
    state.selectedNodeId = null;
    state.selectedEdgeId = null;
    renderStudio();
}

function selectEdge(edgeId) {
    syncSelectedNodeConfigFromInspector();
    hideNodeContextMenu();
    state.selectedEdgeId = edgeId;
    state.selectedNodeId = null;
    renderStudio();
}

function nextNodeId(prefix) {
    return `${prefix}-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`;
}

function nextEdgeId(sourceNodeId, targetNodeId) {
    return `edge-${sourceNodeId}-${targetNodeId}-${Date.now()}`;
}

function normalizeNode(node) {
    const schema = catalogEntryForOperator(node?.operator);
    const normalizedNode = {
        id: node.id,
        name: node.name || schema?.defaultName || node.operator || t("studio.node.unnamed", "Unnamed node"),
        displayName: String(node.displayName || "").trim(),
        type: toStudioNodeType(node.type),
        operator: node.operator,
        config: {
            ...cloneConfig(schema?.defaultConfig),
            ...cloneConfig(node.config)
        },
        ui: {
            x: Number(node.ui?.x ?? 120),
            y: Number(node.ui?.y ?? 120)
        }
    };
    if (["MYSQL_SINK", "POSTGRESQL_SINK", "JDBC_SINK"].includes(node.operator)) {
        const config = normalizedNode.config;
        const keyField = node.operator === "JDBC_SINK" ? "keyFields" : "primaryKeys";
        for (const field of ["fields", keyField]) {
            if (typeof config[field] === "string") config[field] = splitTopics(config[field]);
        }
        config.writeMode = String(node.config?.writeMode ?? "").trim().toUpperCase() || (config.enableUpsert ? "UPSERT" : "INSERT");
        if ("enableUpsert" in config) config.enableUpsert = config.writeMode === "UPSERT";
    }
    if (node.operator === "DEDUPLICATE") {
        const config = normalizedNode.config;
        const policy = String(config.onLateData ?? config.lateDataStrategy).trim().toUpperCase();
        config.lateDataStrategy = policy === "DROP" ? "DISCARD" : policy;
        delete config.onLateData;
    }
    if (node.operator === "CAST" && normalizedNode.config.targetType === "INTEGER") {
        normalizedNode.config.targetType = "INT";
    }
    if (node.operator === "PUT") {
        const config = normalizedNode.config;
        if (typeof config.value !== "string") config.value = JSON.stringify(config.value);
        if (!node.config?.valueMode) config.valueMode = inferPutValueMode(config.value);
    }
    if (node.operator === "SPLIT" && Array.isArray(node.config?.targetFields)) {
        delete normalizedNode.config.targetField;
    }
    const clampedPosition = clampCanvasNodePosition(
        normalizedNode,
        Number(node.ui?.x ?? 120),
        Number(node.ui?.y ?? 120)
    );
    normalizedNode.ui = clampedPosition;
    return normalizedNode;
}

function normalizeEdge(edge) {
    return {
        id: edge.id || `edge-${edge.sourceNodeId}-${edge.targetNodeId}`,
        sourceNodeId: edge.sourceNodeId,
        sourcePortId: edge.sourcePortId,
        targetNodeId: edge.targetNodeId,
        targetPortId: edge.targetPortId
    };
}

function loadDefinitionIntoState(definition) {
    const nodes = Array.isArray(definition?.nodes) ? definition.nodes.map(normalizeNode) : [];
    state.nodes = nodes;
    state.edges = Array.isArray(definition?.edges) ? definition.edges.map(normalizeEdge) : [];
    hideNodeContextMenu();
    state.selectedNodeId = null;
    state.selectedEdgeId = null;
    clearDirty();
    renderStudio();
}

function bindMetaInputs() {
    if (!isEditorMode()) {
        return;
    }

    ["pipeline-name", "pipeline-description"].forEach(id => {
        const element = byId(id);
        if (!element) {
            return;
        }

        const handler = () => {
            syncPipelineMetaFromForm();
            updateRuntimeResourceControls();
            markDirty();
            renderHeader();
        };

        element.addEventListener("input", handler);
        element.addEventListener("change", handler);
    });
}

function bootstrapStudioEditor() {
    window.StudioSelectEnhancer?.init(document.querySelector("[data-studio-select-root]") || document);
    bindSegmentedControls();
    document.fonts?.ready?.then(() => {
        scheduleEdgeRefresh();
    });
    window.addEventListener("resize", scheduleEdgeRefresh);

    if (isEditorMode()) {
        bindPaletteInteractions();
        bindMetaInputs();
        bindInspectorInputs();
        bindToolbarActions();
        loadRuntimeTarget();
        state.editorReady = loadExistingPipeline();
        window.addEventListener("focus", refreshEditorVersions);
        window.setInterval(() => {
            if (!document.hidden && !versionController && !studioBusy()) refreshEditorVersions();
        }, MONITOR_REFRESH_INTERVAL_MS);
        return;
    }

    if (isMonitorMode()) {
        bindMonitorActions();
        refreshMonitorMetrics();
        startMonitorRefresh();
    }
}

bootstrapStudioEditor();

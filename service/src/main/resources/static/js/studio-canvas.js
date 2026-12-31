function hideNodeContextMenu() {
    state.contextMenu.visible = false;
    state.contextMenu.nodeId = null;
    state.contextMenu.x = 0;
    state.contextMenu.y = 0;
}

function showNodeContextMenu(nodeId, event) {
    if (!isEditorMode()) {
        return;
    }

    event.preventDefault();
    event.stopPropagation();
    selectNode(nodeId);

    const container = byId("canvas-container") || byId("canvas-drop-zone");
    const rect = container?.getBoundingClientRect();
    state.contextMenu.visible = true;
    state.contextMenu.nodeId = nodeId;
    state.contextMenu.x = rect ? event.clientX - rect.left : event.clientX;
    state.contextMenu.y = rect ? event.clientY - rect.top : event.clientY;
    renderNodeContextMenu();
}

function nodeTone(type) {
    if (type === "SOURCE") {
        return {
            icon: "database",
            badgeClass: "tone-source",
            tagClass: "tone-source"
        };
    }
    if (type === "SINK") {
        return {
            icon: "arrow-down-to-line",
            badgeClass: "tone-sink",
            tagClass: "tone-sink"
        };
    }
    return {
        icon: "wand-sparkles",
        badgeClass: "tone-transform",
        tagClass: "tone-transform"
    };
}

function outputPortsForNode(node) {
    if (isMonitorMode() && PORT_CONTRACT.contractForOperator(node.operator).outputPortsDynamic) {
        // Monitor projections omit operator configuration. Only connected route ports are known.
        const connected = state.edges.filter(edge => edge.sourceNodeId === node.id).map(edge => edge.sourcePortId);
        return [...new Set(connected)].map(id => ({ id, label: "" }));
    }
    return PORT_CONTRACT.outputPortsForNode(node).map(portId => ({ id: portId, label: "" }));
}

function inputPortsForNode(node) {
    return PORT_CONTRACT.inputPortsForNode(node).map(portId => ({ id: portId, label: "" }));
}

function canvasWidthFootprintForNode(node) {
    return NODE_WIDTH + (node?.operator === "FILTER" || node?.operator === "ROUTE" ? FILTER_PORT_STACK_OUTSET_X : 0);
}

function clampCanvasNodePosition(node, x, y) {
    const rect = byId("canvas-drop-zone")?.getBoundingClientRect();
    if (!rect) {
        return {
            x: Math.max(CANVAS_NODE_PADDING, Math.round(x)),
            y: Math.max(CANVAS_NODE_PADDING, Math.round(y))
        };
    }

    const maxX = Math.max(CANVAS_NODE_PADDING, rect.width - canvasWidthFootprintForNode(node) - CANVAS_NODE_PADDING);
    const maxY = Math.max(CANVAS_NODE_PADDING, rect.height - NODE_HEIGHT - CANVAS_NODE_PADDING);

    return {
        x: Math.min(maxX, Math.max(CANVAS_NODE_PADDING, Math.round(x))),
        y: Math.min(maxY, Math.max(CANVAS_NODE_PADDING, Math.round(y)))
    };
}

function renderNodeHtml(node) {
    const tone = nodeTone(node.type);
    const inputPorts = inputPortsForNode(node).map(port => ({ ...port, label: port.id }));
    const outputPorts = outputPortsForNode(node).map(port => ({ ...port, label: port.id }));
    const isSelected = state.selectedNodeId === node.id;
    const left = Number(node.ui?.x ?? 120);
    const top = Number(node.ui?.y ?? 120);
    const metrics = isMonitorMode() ? monitorMetricsForNode(node.id) : null;
    const inputCount = formatMetricCount(metrics?.inputRecords);
    const outputCount = formatMetricCount(metrics?.outputRecords);
    const inputRate = formatMetricRate(metrics?.inputRate);
    const outputRate = formatMetricRate(metrics?.outputRate);
    const displayedMetricStatus = metrics?.collectionStatus || state.monitorCollectionStatus;
    const monitorStatusText = metrics?.statusText || monitorMetricStatusText(displayedMetricStatus, metrics);
    const monitorStatusTone = metrics?.statusTone || monitorMetricStatusTone(displayedMetricStatus);
    const monitorStatusToneClass = metrics?.statusTone === "error" || monitorStatusTone === "error"
        ? "text-red-600 dark:text-red-300"
        : metrics?.statusTone === "warning" || monitorStatusTone === "warning"
            ? "text-amber-600 dark:text-amber-300"
            : "text-slate-500 dark:text-slate-400";
    const escapedMonitorStatusText = escapeHtml(monitorStatusText);
    const monitorBlock = isMonitorMode() && !state.historicalGraph
        ? `
            <div class="mt-3 pt-3 border-t border-slate-200 dark:border-slate-700">
                <div class="grid grid-cols-2 gap-2">
                    <div class="rounded border border-slate-200 dark:border-neutral-700 bg-slate-50 dark:bg-neutral-950/70 p-2">
                        <div class="text-[10px] text-slate-500 dark:text-slate-400">${t("studio.monitor.inputTotal", "Input total")}</div>
                        <div class="text-xs font-semibold text-slate-900 dark:text-neutral-100 mt-1">${inputCount}</div>
                    </div>
                    <div class="rounded border border-slate-200 dark:border-neutral-700 bg-slate-50 dark:bg-neutral-950/70 p-2">
                        <div class="text-[10px] text-slate-500 dark:text-slate-400">${t("studio.monitor.outputTotal", "Output total")}</div>
                        <div class="text-xs font-semibold text-slate-900 dark:text-neutral-100 mt-1">${outputCount}</div>
                    </div>
                    <div class="rounded border border-slate-200 dark:border-neutral-700 bg-slate-50 dark:bg-neutral-950/70 p-2">
                        <div class="text-[10px] text-slate-500 dark:text-slate-400">${t("studio.monitor.inputRate", "Input rate")}</div>
                        <div class="text-xs font-semibold text-slate-900 dark:text-neutral-100 mt-1">${inputRate}</div>
                    </div>
                    <div class="rounded border border-slate-200 dark:border-neutral-700 bg-slate-50 dark:bg-neutral-950/70 p-2">
                        <div class="text-[10px] text-slate-500 dark:text-slate-400">${t("studio.monitor.outputRate", "Output rate")}</div>
                        <div class="text-xs font-semibold text-slate-900 dark:text-neutral-100 mt-1">${outputRate}</div>
                    </div>
                </div>
                <div class="mt-2 text-[10px] ${monitorStatusToneClass}">${escapedMonitorStatusText}</div>
            </div>
        `
        : "";
    const inputPortsMarkup = inputPorts.length > 1
        ? `
            <div class="port-stack port-left-stack">
                ${inputPorts.map(port => {
                    const inputPortLabel = port.label ? `<span class="port-label port-label-left">${escapeHtml(port.label)}</span>` : "";
                    return `
                    <div class="port-stack-item port-stack-item-left">
                        ${inputPortLabel}
                        <div class="node-port port-left"
                             data-port-direction="input"
                             data-port-id="${escapeHtml(port.id)}"
                             data-node-id="${escapeHtml(node.id)}"></div>
                    </div>
                `;
                }).join("")}
            </div>
        `
        : inputPorts.map(port => `
            <div class="node-port port-left"
                 data-port-direction="input"
                 data-port-id="${escapeHtml(port.id)}"
                 data-node-id="${escapeHtml(node.id)}"></div>
        `).join("");
    const outputPortsMarkup = node.operator === "FILTER" || node.operator === "ROUTE" || node.operator === "DATA_QUALITY"
        ? `
            <div class="port-stack port-right-stack">
                ${outputPorts.map(port => `
                    <div class="port-stack-item">
                        <span class="port-label port-label-right" title="${escapeHtml(port.label)}">${escapeHtml(port.label)}</span>
                        <div class="node-port port-right"
                             data-port-direction="output"
                             data-port-id="${escapeHtml(port.id)}"
                             data-node-id="${escapeHtml(node.id)}"></div>
                    </div>
                `).join("")}
            </div>
        `
        : outputPorts.map(port => `
            <div class="node-port port-right"
                 data-port-direction="output"
                 data-port-id="${escapeHtml(port.id)}"
                 data-node-id="${escapeHtml(node.id)}"></div>
        `).join("");

    return `
        <div class="draggable-node studio-node-card ${isSelected ? "node-active" : ""}"
             data-node-id="${escapeHtml(node.id)}"
             style="left:${left}px;top:${top}px;">
            ${inputPortsMarkup}
            ${outputPortsMarkup}
            <div class="drag-handle studio-node-header flex items-center px-3">
                <span class="studio-node-badge ${tone.badgeClass}" aria-hidden="true">
                    <i data-lucide="${tone.icon}" class="sc-icon sc-icon-sm"></i>
                </span>
                <span class="studio-node-title flex-1 truncate ml-2 min-w-0">${escapeHtml(nodeDisplayTitle(node))}</span>
            </div>
            <div class="studio-node-body p-3">
                <div class="studio-node-tag ${tone.tagClass}">${escapeHtml(node.operator)}</div>
                <div class="studio-node-type mt-2">${escapeHtml(node.type)}</div>
                ${monitorBlock}
            </div>
        </div>
    `;
}

function bindNodeInteractions() {
    if (!isEditorMode()) {
        return;
    }

    document.querySelectorAll(".draggable-node").forEach(nodeElement => {
        nodeElement.addEventListener("contextmenu", event => {
            showNodeContextMenu(nodeElement.dataset.nodeId, event);
        });

        nodeElement.addEventListener("click", event => {
            event.preventDefault();
            event.stopPropagation();
            selectNode(nodeElement.dataset.nodeId);
        });

        nodeElement.querySelector(".drag-handle")?.addEventListener("mousedown", event => {
            startNodeDrag(nodeElement.dataset.nodeId, event);
        });

        nodeElement.querySelectorAll('[data-port-direction="output"]').forEach(portElement => {
            portElement.addEventListener("mousedown", event => {
                startConnectionDrag(nodeElement.dataset.nodeId, event);
            });
        });

        nodeElement.querySelectorAll('[data-port-direction="input"]').forEach(portElement => {
            portElement.addEventListener("mouseup", event => {
                event.preventDefault();
                event.stopPropagation();
                completeConnectionDrag(
                    nodeElement.dataset.nodeId,
                    event.currentTarget.dataset.portId
                );
            });
        });
    });
}

function renderNodes() {
    const layer = byId("nodes-layer");
    if (!layer) {
        return;
    }

    layer.innerHTML = state.nodes.map(renderNodeHtml).join("");
    bindNodeInteractions();
    window.StreamCraftIcons?.refresh();
}

function renderNodeContextMenu() {
    const container = byId("canvas-container");
    const existingMenu = byId("node-context-menu");
    const targetNode = findNodeById(state.contextMenu.nodeId);

    if (!container || !isEditorMode() || !state.contextMenu.visible || !targetNode || state.selectedNodeId !== state.contextMenu.nodeId) {
        existingMenu?.remove();
        return;
    }

    const menu = existingMenu || document.createElement("div");
    menu.id = "node-context-menu";
    menu.className = [
        "studio-context-menu",
        "absolute",
        "z-50"
    ].join(" ");
    menu.innerHTML = `
        <button type="button"
                data-node-context-action="copy"
                class="studio-context-action">
            <i data-lucide="copy" class="sc-icon sc-icon-sm" aria-hidden="true"></i>
            <span>${t("studio.action.copy", "Copy")}</span>
        </button>
        <button type="button"
                data-node-context-action="delete"
                class="studio-context-action studio-context-action-danger">
            <i data-lucide="trash-2" class="sc-icon sc-icon-sm" aria-hidden="true"></i>
            <span>${t("studio.action.delete", "Delete")}</span>
        </button>
    `;

    if (!existingMenu) {
        container.appendChild(menu);
    }
    window.StreamCraftIcons?.refresh();

    const padding = 12;
    const maxX = Math.max(padding, container.clientWidth - menu.offsetWidth - padding);
    const maxY = Math.max(padding, container.clientHeight - menu.offsetHeight - padding);
    const left = Math.min(Math.max(padding, state.contextMenu.x), maxX);
    const top = Math.min(Math.max(padding, state.contextMenu.y), maxY);
    menu.style.left = `${left}px`;
    menu.style.top = `${top}px`;

    menu.querySelector('[data-node-context-action="copy"]')?.addEventListener("click", event => {
        event.preventDefault();
        event.stopPropagation();
        duplicateNode(state.contextMenu.nodeId);
    });

    menu.querySelector('[data-node-context-action="delete"]')?.addEventListener("click", event => {
        event.preventDefault();
        event.stopPropagation();
        deleteNode(state.contextMenu.nodeId);
    });
}

function resolvePortAnchor(nodeId, direction, portId) {
    const canvas = byId("canvas-drop-zone");
    const node = findNodeById(nodeId);
    if (!canvas || !node || !portId) {
        return null;
    }

    const port = document.querySelector(
        `.draggable-node[data-node-id="${CSS.escape(nodeId)}"] [data-port-direction="${direction}"][data-port-id="${CSS.escape(portId)}"]`
    );
    if (!port) {
        return null;
    }

    const canvasRect = canvas.getBoundingClientRect();
    const portRect = port.getBoundingClientRect();
    return {
        x: portRect.left - canvasRect.left + portRect.width / 2,
        y: portRect.top - canvasRect.top + portRect.height / 2
    };
}

function cubicBezierPoint(point0, point1, point2, point3, t) {
    const oneMinusT = 1 - t;
    return {
        x: oneMinusT ** 3 * point0.x
            + 3 * oneMinusT ** 2 * t * point1.x
            + 3 * oneMinusT * t ** 2 * point2.x
            + t ** 3 * point3.x,
        y: oneMinusT ** 3 * point0.y
            + 3 * oneMinusT ** 2 * t * point1.y
            + 3 * oneMinusT * t ** 2 * point2.y
            + t ** 3 * point3.y
    };
}

function resolveEdgeGeometry(edge) {
    const source = findNodeById(edge.sourceNodeId);
    const target = findNodeById(edge.targetNodeId);
    if (!source || !target) {
        return null;
    }

    const sourceAnchor = resolvePortAnchor(edge.sourceNodeId, "output", edge.sourcePortId);
    const targetAnchor = resolvePortAnchor(edge.targetNodeId, "input", edge.targetPortId);
    if (!sourceAnchor || !targetAnchor) {
        return null;
    }

    const x1 = sourceAnchor.x;
    const y1 = sourceAnchor.y;
    const x2 = targetAnchor.x;
    const y2 = targetAnchor.y;
    const curve = Math.max(isMonitorMode() ? 24 : 120, Math.abs(x2 - x1) / 2);
    const control1 = { x: x1 + curve, y: y1 };
    const control2 = { x: x2 - curve, y: y2 };

    return {
        path: `M ${x1} ${y1} C ${control1.x} ${control1.y}, ${control2.x} ${control2.y}, ${x2} ${y2}`,
        midpoint: cubicBezierPoint({ x: x1, y: y1 }, control1, control2, { x: x2, y: y2 }, 0.5)
    };
}

function renderEdgePath(edge) {
    const geometry = resolveEdgeGeometry(edge);
    if (!geometry) {
        return "";
    }

    const selectedClass = state.selectedEdgeId === edge.id ? "studio-edge-path-selected" : "";
    return `<path data-edge-id="${escapeHtml(edge.id)}" d="${geometry.path}" fill="none" stroke="#3b82f6" stroke-width="2.5" class="studio-edge-path ${selectedClass} cursor-pointer" style="pointer-events: stroke;"></path>`;
}

function bindEdgeInteractions() {
    if (!isEditorMode()) {
        return;
    }

    document.querySelectorAll("[data-edge-id]").forEach(edgeElement => {
        edgeElement.addEventListener("click", event => {
            event.preventDefault();
            event.stopPropagation();
            selectEdge(edgeElement.dataset.edgeId);
        });
    });
}

// The monitor arranges DOM cards independently of saved editor coordinates.
function layoutMonitorGraph() {
    const canvas = byId("canvas-drop-zone");
    const container = byId("canvas-container");
    const elements = byId("nodes-layer").children;
    const cards = state.nodes.map((node, index) => {
        const element = elements[index];
        const stack = side => element.querySelector(".port-" + side + "-stack");
        const left = stack("left");
        const right = stack("right");
        const height = element.offsetHeight;
        return { element, node, depth: 0, incoming: 0, children: [], height,
            extent: Math.max(height, left?.offsetHeight || 0, right?.offsetHeight || 0),
            left: left?.offsetWidth || 8, right: right?.offsetWidth || 8 };
    });
    const byNode = new Map(cards.map(card => [card.node.id, card]));
    for (const edge of state.edges) {
        const from = byNode.get(edge.sourceNodeId);
        const to = byNode.get(edge.targetNodeId);
        if (from && to) {
            from.children.push(to);
            to.incoming++;
        }
    }
    const queue = cards.filter(card => !card.incoming);
    for (const card of queue) {
        for (const child of card.children) {
            child.depth = Math.max(child.depth, card.depth + 1);
            if (--child.incoming === 0) queue.push(child);
        }
    }
    const columns = [];
    const gap = 24;
    for (const card of cards) {
        const column = columns[card.depth] ??= { items: [], left: 0, right: 0, height: -gap };
        column.left = Math.max(card.left, column.left);
        column.right = Math.max(card.right, column.right);
        column.height += card.extent + gap;
        column.items.push(card);
    }
    const width = columns.reduce((sum, column) => sum + column.left + NODE_WIDTH + column.right + 80, 0);
    const height = Math.max(container.clientHeight, ...columns.map(column => column.height + gap * 2));
    canvas.style.width = width + "px";
    canvas.style.height = height + "px";
    let x = 40 + Math.max(0, (container.clientWidth - width) / 2);
    for (const column of columns) {
        const center = (height - column.height) / 2;
        // Retain the vertical ordering of staggered single nodes when there is room.
        const preferred = column.items.length === 1 ? column.items[0].node.ui?.y : null;
        let y = Number.isFinite(preferred) ? Math.min(height - column.height - gap, Math.max(gap, preferred)) : center;
        column.items.sort((a, b) => (a.node.ui?.y ?? 0) - (b.node.ui?.y ?? 0));
        for (const card of column.items) {
            card.element.style.left = (x + column.left) + "px";
            card.element.style.top = (y + (card.extent - card.height) / 2) + "px";
            y += card.extent + gap;
        }
        x += column.left + NODE_WIDTH + column.right + 80;
    }
}

function renderEdges() {
    const layer = byId("edges-layer");
    if (!layer) {
        return;
    }

    if (isMonitorMode()) layoutMonitorGraph();
    layer.classList.toggle("pointer-events-none", !isEditorMode());
    layer.innerHTML = `${state.edges.map(renderEdgePath).join("")}<path id="temp-connection-path" fill="none" stroke="#60a5fa" stroke-width="2.5" class="studio-edge-preview opacity-0"></path>`;
    bindEdgeInteractions();
}

function scheduleEdgeRefresh() {
    if (edgeRefreshFrameId != null) {
        window.cancelAnimationFrame(edgeRefreshFrameId);
    }

    edgeRefreshFrameId = window.requestAnimationFrame(() => {
        edgeRefreshFrameId = null;
        renderEdges();
    });
}

function canvasPointFromEvent(event, node) {
    const rect = byId("canvas-drop-zone")?.getBoundingClientRect();
    if (!rect) {
        const x = 120;
        const y = 120;
        return clampCanvasNodePosition(node, x, y);
    }

    const x = event.clientX - rect.left - NODE_WIDTH / 2;
    const y = event.clientY - rect.top - NODE_HEIGHT / 2;
    return clampCanvasNodePosition(node, x, y);
}

function createNodeFromPalette(operatorKey, x, y) {
    const schema = OPERATOR_CATALOG[operatorKey];
    if (!schema) {
        return;
    }

    const node = {
        id: nextNodeId(schema.type.toLowerCase()),
        name: schema.defaultName,
        displayName: "",
        type: schema.type,
        operator: schema.operator,
        config: cloneConfig(schema.defaultConfig),
        ui: { x, y }
    };
    const clampedPosition = clampCanvasNodePosition(node, x, y);
    node.ui = clampedPosition;

    state.nodes.push(node);
    hideNodeContextMenu();
    state.selectedNodeId = node.id;
    state.selectedEdgeId = null;
    markDirty();
    renderStudio();
}

function handlePaletteDragStart(event) {
    event.dataTransfer?.setData("text/operator-key", event.currentTarget.dataset.operatorKey);
}

function handleCanvasDrop(event) {
    event.preventDefault();
    const operatorKey = event.dataTransfer?.getData("text/operator-key");
    if (!operatorKey) {
        return;
    }

    const schema = OPERATOR_CATALOG[operatorKey];
    const nodeTemplate = schema ? { type: schema.type, operator: schema.operator } : null;
    const point = canvasPointFromEvent(event, nodeTemplate);
    const clampedPoint = clampCanvasNodePosition(nodeTemplate, point.x, point.y);
    createNodeFromPalette(operatorKey, clampedPoint.x, clampedPoint.y);
}

function startNodeDrag(nodeId, event) {
    if (event.button !== 0) {
        return;
    }

    event.preventDefault();
    event.stopPropagation();

    const node = findNodeById(nodeId);
    if (!node) {
        return;
    }

    hideNodeContextMenu();
    selectNode(nodeId);
    state.dragState = {
        nodeId,
        startMouseX: event.clientX,
        startMouseY: event.clientY,
        startX: node.ui.x,
        startY: node.ui.y
    };

    document.addEventListener("mousemove", onNodeDragMove);
    document.addEventListener("mouseup", stopNodeDrag, { once: true });
}

function onNodeDragMove(event) {
    if (!state.dragState) {
        return;
    }

    const node = findNodeById(state.dragState.nodeId);
    if (!node) {
        return;
    }

    const clampedPosition = clampCanvasNodePosition(
        node,
        state.dragState.startX + event.clientX - state.dragState.startMouseX,
        state.dragState.startY + event.clientY - state.dragState.startMouseY
    );
    node.ui.x = clampedPosition.x;
    node.ui.y = clampedPosition.y;
    markDirty();
    renderStudio();
}

function stopNodeDrag() {
    state.dragState = null;
    document.removeEventListener("mousemove", onNodeDragMove);
}

function startConnectionDrag(nodeId, event) {
    if (event.button !== 0) {
        return;
    }

    event.preventDefault();
    event.stopPropagation();

    const source = findNodeById(nodeId);
    if (!source || source.type === "SINK") {
        return;
    }

    hideNodeContextMenu();
    selectNode(nodeId);
    const sourcePortId = event.currentTarget?.dataset?.portId;
    if (!sourcePortId || !PORT_CONTRACT.isOutputPortDeclared(source, sourcePortId)) {
        return;
    }
    state.connectState = {
        sourceNodeId: nodeId,
        sourcePortId,
        pointerX: event.clientX,
        pointerY: event.clientY
    };

    document.addEventListener("mousemove", onConnectionDragMove);
    document.addEventListener("mouseup", cancelConnectionDrag, { once: true });
    renderEdges();
    updateTemporaryConnectionPath();
}

function onConnectionDragMove(event) {
    if (!state.connectState) {
        return;
    }

    state.connectState.pointerX = event.clientX;
    state.connectState.pointerY = event.clientY;
    updateTemporaryConnectionPath();
}

function updateTemporaryConnectionPath() {
    if (!state.connectState) {
        return;
    }

    const source = findNodeById(state.connectState.sourceNodeId);
    const tempPath = byId("temp-connection-path");
    const rect = byId("canvas-drop-zone")?.getBoundingClientRect();
    if (!source || !tempPath || !rect) {
        return;
    }

    const sourceAnchor = resolvePortAnchor(
        state.connectState.sourceNodeId,
        "output",
        state.connectState.sourcePortId
    );
    if (!sourceAnchor) {
        return;
    }
    const x1 = sourceAnchor.x;
    const y1 = sourceAnchor.y;
    const x2 = state.connectState.pointerX - rect.left;
    const y2 = state.connectState.pointerY - rect.top;
    const curve = Math.max(isMonitorMode() ? 24 : 120, Math.abs(x2 - x1) / 2);

    tempPath.setAttribute("d", `M ${x1} ${y1} C ${x1 + curve} ${y1}, ${x2 - curve} ${y2}, ${x2} ${y2}`);
    tempPath.classList.remove("opacity-0");
    tempPath.classList.add("opacity-100");
}

function completeConnectionDrag(targetNodeId, targetPortId) {
    if (!state.connectState || state.connectState.sourceNodeId === targetNodeId) {
        cancelConnectionDrag();
        return;
    }

    const source = findNodeById(state.connectState.sourceNodeId);
    const target = findNodeById(targetNodeId);
    if (!source || !target || !targetPortId
        || !PORT_CONTRACT.isOutputPortDeclared(source, state.connectState.sourcePortId)
        || !PORT_CONTRACT.isInputPortDeclared(target, targetPortId)) {
        cancelConnectionDrag();
        return;
    }
    const duplicate = state.edges.find(edge =>
        edge.sourceNodeId === source?.id
        && edge.sourcePortId === state.connectState.sourcePortId
        && edge.targetNodeId === target?.id
        && edge.targetPortId === targetPortId
    );

    if (!source || !target || source.type === "SINK" || target.type === "SOURCE") {
        cancelConnectionDrag();
        return;
    }

    if (duplicate) {
        cancelConnectionDrag();
        deleteEdge(duplicate.id);
        return;
    }

    const edge = {
        id: nextEdgeId(source.id, target.id),
        sourceNodeId: source.id,
        sourcePortId: state.connectState.sourcePortId,
        targetNodeId: target.id,
        targetPortId
    };

    state.edges.push(edge);
    state.selectedEdgeId = edge.id;
    state.selectedNodeId = null;
    markDirty();
    cancelConnectionDrag();
    renderStudio();
}

function cancelConnectionDrag() {
    state.connectState = null;
    document.removeEventListener("mousemove", onConnectionDragMove);
    renderEdges();
}

function deleteEdge(edgeId) {
    state.edges = state.edges.filter(edge => edge.id !== edgeId);
    if (state.selectedEdgeId === edgeId) {
        state.selectedEdgeId = null;
    }
    hideNodeContextMenu();
    markDirty();
    renderStudio();
}

function deleteNode(nodeId) {
    if (!nodeId) {
        return;
    }

    state.edges = state.edges.filter(edge => edge.sourceNodeId !== nodeId && edge.targetNodeId !== nodeId);
    state.nodes = state.nodes.filter(node => node.id !== nodeId);
    state.selectedNodeId = state.selectedNodeId === nodeId ? state.nodes[0]?.id ?? null : state.selectedNodeId;
    state.selectedEdgeId = null;
    hideNodeContextMenu();
    markDirty();
    renderStudio();
}

function deleteSelectedSelection() {
    if (state.selectedEdgeId) {
        deleteEdge(state.selectedEdgeId);
        return;
    }

    if (state.selectedNodeId) {
        deleteNode(state.selectedNodeId);
    }
}

function duplicateNode(nodeId) {
    const sourceNode = findNodeById(nodeId);
    if (!sourceNode) {
        return;
    }

    const duplicate = normalizeNode({
        id: `${sourceNode.operator.toLowerCase()}-${Date.now()}`,
        name: sourceNode.name,
        displayName: sourceNode.displayName,
        type: sourceNode.type,
        operator: sourceNode.operator,
        config: cloneConfig(sourceNode.config),
        ui: {
            x: Number(sourceNode.ui?.x ?? 120) + 32,
            y: Number(sourceNode.ui?.y ?? 120) + 32
        }
    });

    state.nodes = [...state.nodes, duplicate];
    state.edges = [...state.edges];
    state.selectedNodeId = duplicate.id;
    state.selectedEdgeId = null;
    hideNodeContextMenu();
    markDirty();
    renderStudio();
}

function bindPaletteInteractions() {
    if (!isEditorMode()) {
        return;
    }

    document.querySelectorAll(".operator-palette-item").forEach(button => {
        button.addEventListener("dragstart", handlePaletteDragStart);
    });

    const dropZone = byId("canvas-drop-zone");
    if (dropZone) {
        dropZone.addEventListener("dragover", event => event.preventDefault());
        dropZone.addEventListener("drop", handleCanvasDrop);
        dropZone.addEventListener("click", event => {
            if (!(event.target instanceof Element)) {
                closeNodeInspector();
                return;
            }
            if (event.target.closest(".draggable-node")) {
                return;
            }
            closeNodeInspector();
        });
    }

    document.addEventListener("pointerdown", event => {
        if (!state.contextMenu.visible) {
            return;
        }
        if (event.target.closest("#node-context-menu")) {
            return;
        }
        hideNodeContextMenu();
        renderNodeContextMenu();
    });

    document.addEventListener("keydown", event => {
        const activeTag = document.activeElement?.tagName;
        if (["INPUT", "TEXTAREA", "SELECT", "BUTTON"].includes(activeTag) || event.target?.closest?.(".studio-select-shell, .studio-segmented-control")) {
            return;
        }
        if (event.key === "Escape") {
            hideNodeContextMenu();
            renderNodeContextMenu();
            return;
        }
        if (event.key === "Delete") {
            deleteSelectedSelection();
        }
    });
}

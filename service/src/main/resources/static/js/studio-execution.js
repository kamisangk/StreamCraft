function normalizePreviewOutputRecords(records) {
    if (!Array.isArray(records) || records.length === 0) {
        return [];
    }
    return records.map(record => {
        if (record == null) {
            return "";
        }
        if (typeof record === "object") {
            return JSON.stringify(record, null, 2);
        }
        return String(record);
    });
}

function renderPreviewOutputRecords(records) {
    const template = byId("preview-output-item-template");
    const normalizedRecords = normalizePreviewOutputRecords(records);
    if (!template || normalizedRecords.length === 0) {
        return "";
    }

    const host = document.createElement("div");
    host.className = "space-y-3";
    normalizedRecords.forEach(record => {
        const fragment = template.content.cloneNode(true);
        const input = fragment.querySelector("[data-role='preview-output-record']");
        if (input) {
            input.textContent = record;
        }
        host.appendChild(fragment);
    });
    return host.innerHTML;
}

function renderPreviewResults() {
    const panel = byId("pipeline-preview-results-panel");
    const list = byId("pipeline-preview-results-list");
    if (!panel || !list) {
        return;
    }

    const hasContent = state.preview.running
        || state.preview.error
        || state.preview.outputs.length > 0
        || Boolean(state.preview.touched);
    panel.classList.toggle("hidden", !hasContent);

    if (state.preview.running) {
        list.innerHTML = `<div class="rounded-xl border border-blue-200 dark:border-blue-500/30 bg-blue-50 dark:bg-blue-500/10 px-4 py-3 text-xs text-blue-700 dark:text-blue-200">${t("studio.preview.running", "Testing")}</div>`;
        return;
    }

    if (state.preview.error) {
        list.innerHTML = `<div class="rounded-xl border border-red-200 dark:border-red-500/30 bg-red-50 dark:bg-red-500/10 px-4 py-3 text-xs text-red-700 dark:text-red-200">${escapeHtml(state.preview.error)}</div>`;
        return;
    }

    if (state.preview.outputs.length === 0) {
        list.innerHTML = `<div class="rounded-xl border border-slate-200 dark:border-neutral-700 bg-slate-50 dark:bg-neutral-900/60 px-4 py-3 text-xs text-slate-600 dark:text-slate-300">${t("studio.preview.empty", "No output data captured.")}</div>`;
        return;
    }

    list.innerHTML = state.preview.outputs.map(output => `
        <section class="rounded-xl border border-slate-200 dark:border-neutral-700 bg-white dark:bg-neutral-950">
            <header class="px-4 py-3 border-b border-slate-200 dark:border-neutral-700 text-xs font-semibold text-slate-900 dark:text-neutral-100">
                ${escapeHtml(output.nodeName)}
            </header>
            <div class="max-h-72 overflow-y-auto px-4 py-3">
                ${renderPreviewOutputRecords(output.records)}
            </div>
        </section>
    `).join("");
}

function clearPreviewResults() {
    state.preview = { outputs: [], error: "", running: false };
}

async function previewPipeline() {
    const definition = buildDefinition();
    const previewCheck = canPreviewDefinition(definition);
    if (!previewCheck.ok) {
        showMessage("info", previewCheck.reason);
        return;
    }

    clearPreviewResults();
    state.preview = { outputs: [], error: "", running: true, touched: true };
    renderStudio();

    try {
        const response = await fetch("/api/pipelines/preview", {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                [STUDIO_BOOTSTRAP.dataset.csrfHeader]: STUDIO_BOOTSTRAP.dataset.csrfToken
            },
            body: JSON.stringify({
                name: state.pipelineMeta.name,
                description: state.pipelineMeta.description,
                definitionJson: JSON.stringify(definition)
            })
        });

        if (!response.ok) {
            throw new Error(await parseError(response, t("studio.preview.error.retry", "Test execution failed. Please try again later.")));
        }

        const payload = await response.json();
        state.preview = {
            outputs: Array.isArray(payload.outputs) ? payload.outputs : [],
            error: "",
            running: false,
            touched: true
        };
        showMessage("success", t("studio.preview.success", "Test execution completed."));
    } catch (error) {
        state.preview = {
            outputs: [],
            error: error.message || t("studio.preview.error", "Test execution failed."),
            running: false,
            touched: true
        };
        showMessage("error", state.preview.error);
    } finally {
        renderStudio();
    }
}

async function parseError(response, fallbackMessage) {
    const payload = await response.json().catch(() => ({}));
    return payload.message || fallbackMessage;
}

function applyPipelineSummary(payload) {
    if (!payload) {
        return;
    }

    if (payload.id !== undefined && payload.id !== null) {
        state.currentPipelineId = String(payload.id);
        if (STUDIO_BOOTSTRAP) {
            STUDIO_BOOTSTRAP.dataset.pipelineId = String(payload.id);
        }
        window.history.replaceState({}, "", `/studio/${payload.id}`);
    }

    if (typeof payload.name === "string") {
        state.pipelineMeta.name = payload.name;
    }
    if (typeof payload.description === "string") {
        state.pipelineMeta.description = payload.description;
    }
    state.lastRunStatus = payload.lastRunStatus || state.lastRunStatus;
    state.lastRunMessage = payload.lastRunMessage || state.lastRunMessage || "";
    fillMetaForm();
}

function renderRuntimeTargetSummary() {
    const summary = byId("runtime-target-summary-copy");
    if (!summary) {
        return;
    }
    if (!state.runtimeTarget) {
        summary.textContent = t("studio.runtime.target.unconfigured", "No runtime target configured.");
        return;
    }
    const typeLabel = "Flink Standalone";
    const status = state.runtimeTarget.status || "UNKNOWN";
    const endpoint = state.runtimeTarget.jobManagerUrl || "";
    summary.textContent = t("studio.runtime.target.summary", "{0} / {1} / {2}", [typeLabel, status, endpoint]);
}

async function loadRuntimeTarget() {
    try {
        const response = await fetch("/api/runtime-target");
        if (!response.ok) {
            throw new Error(t("studio.runtime.target.load.error", "Loading the Flink runtime target failed."));
        }

        const target = await response.json();
        state.runtimeTarget = target.configured ? target : null;
        renderRuntimeTargetSummary();
        updateRuntimeResourceControls();
    } catch (error) {
        renderRuntimeTargetSummary();
        showMessage("info", error.message || t("studio.runtime.target.load.error", "Loading the Flink runtime target failed."));
    }
}

async function loadExistingPipeline() {
    if (!state.currentPipelineId) {
        renderStudio();
        return false;
    }

    try {
        const response = await fetch(`/api/pipelines/${state.currentPipelineId}`);
        if (!response.ok) {
            throw new Error(t("studio.pipeline.load.error", "Loading pipeline details failed."));
        }

        const detail = await response.json();
        state.currentPipelineId = detail.id == null ? state.currentPipelineId : String(detail.id);
        state.lastRunStatus = detail.lastRunStatus || null;
        state.lastRunMessage = detail.lastRunMessage || "";
        state.pipelineMeta.name = detail.name || "";
        state.pipelineMeta.description = detail.description || "";
        fillMetaForm();
        loadDefinitionIntoState(parseJsonValue(detail.definitionJson || "{}", {}));
        return true;
    } catch (error) {
        showMessage("error", error.message || t("studio.pipeline.load.error", "Loading pipeline details failed."));
        renderStudio();
        return false;
    }
}

async function savePipeline() {
    const definition = buildDefinition();
    const validation = validateSaveDefinition(definition);
    if (!validation.ok) {
        showMessage("error", validation.message);
        return null;
    }

    state.requestState.saving = true;
    renderHeader();

    try {
        const response = await fetch("/api/pipelines", {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                [STUDIO_BOOTSTRAP.dataset.csrfHeader]: STUDIO_BOOTSTRAP.dataset.csrfToken
            },
            body: JSON.stringify({
                id: state.currentPipelineId ? Number(state.currentPipelineId) : null,
                name: state.pipelineMeta.name,
                description: state.pipelineMeta.description,
                definitionJson: JSON.stringify(definition)
            })
        });

        if (!response.ok) {
            throw new Error(await parseError(response, t("studio.save.error.retry", "Saving the pipeline failed. Please try again later.")));
        }

        const payload = await response.json();
        applyPipelineSummary(payload);
        clearDirty();
        renderStudio();
        showMessage("success", t("studio.save.success", "Pipeline {0} saved.", [payload.name || state.pipelineMeta.name]));
        return payload;
    } catch (error) {
        showMessage("error", error.message || t("studio.save.error.retry", "Saving the pipeline failed. Please try again later."));
        return null;
    } finally {
        state.requestState.saving = false;
        renderHeader();
    }
}

async function runPipeline() {
    const definition = buildDefinition();
    const runCheck = canRunDefinition(definition);
    if (!runCheck.ok) {
        showMessage("info", runCheck.reason);
        return;
    }

    const needsSave = state.hasUnsavedChanges || !state.currentPipelineId;
    const saved = needsSave ? await savePipeline() : true;
    if (!saved || !state.currentPipelineId) {
        return;
    }

    state.requestState.running = true;
    renderHeader();

    try {
        const response = await fetch(`/api/pipelines/${state.currentPipelineId}/run`, {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                [STUDIO_BOOTSTRAP.dataset.csrfHeader]: STUDIO_BOOTSTRAP.dataset.csrfToken
            },
            body: JSON.stringify({
                ...runResourcePayload()
            })
        });

        if (!response.ok) {
            throw new Error(await parseError(response, t("studio.run.error.retry", "Running the pipeline failed. Please try again later.")));
        }

        const payload = await response.json();
        applyPipelineSummary(payload);
        clearDirty();
        renderStudio();
        showMessage("success", t("studio.run.success", "Pipeline {0} submitted.", [payload.name || state.pipelineMeta.name]));
    } catch (error) {
        showMessage("error", error.message || t("studio.run.error.retry", "Running the pipeline failed. Please try again later."));
    } finally {
        state.requestState.running = false;
        renderHeader();
    }
}

async function stopPipeline() {
    if (!state.currentPipelineId) {
        showMessage("info", t("studio.stop.saveFirst", "Save the pipeline first."));
        return;
    }

    if (String(state.lastRunStatus || "").toUpperCase() !== "RUNNING") {
        showMessage("info", t("studio.stop.notRunning", "The current pipeline is not running."));
        return;
    }

    state.requestState.stopping = true;
    renderHeader();

    try {
        const response = await fetch(`/api/pipelines/${state.currentPipelineId}/stop`, {
            method: "POST",
            headers: {
                [STUDIO_BOOTSTRAP.dataset.csrfHeader]: STUDIO_BOOTSTRAP.dataset.csrfToken
            }
        });

        if (!response.ok) {
            throw new Error(await parseError(response, t("studio.stop.error.retry", "Stopping the pipeline failed. Please try again later.")));
        }

        const payload = await response.json();
        applyPipelineSummary(payload);
        renderStudio();
        showMessage("success", t("studio.stop.success", "Stop request received for pipeline {0}.", [payload.name || state.pipelineMeta.name]));
    } catch (error) {
        showMessage("error", error.message || t("studio.stop.error.retry", "Stopping the pipeline failed. Please try again later."));
    } finally {
        state.requestState.stopping = false;
        renderHeader();
    }
}

function bindToolbarActions() {
    if (!isEditorMode()) {
        return;
    }

    byId("save-pipeline-button")?.addEventListener("click", savePipeline);
    byId("run-pipeline-button")?.addEventListener("click", runPipeline);
    byId("preview-pipeline-button")?.addEventListener("click", previewPipeline);
    byId("stop-pipeline-button")?.addEventListener("click", stopPipeline);
    byId("close-node-inspector-button")?.addEventListener("click", closeNodeInspector);
}

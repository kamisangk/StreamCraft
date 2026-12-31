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
    const pending = state.preview;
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
        if (state.preview !== pending) return;
        state.preview = {
            outputs: Array.isArray(payload.outputs) ? payload.outputs : [],
            error: "",
            running: false,
            touched: true
        };
        showMessage("success", t("studio.preview.success", "Test execution completed."));
    } catch (error) {
        if (state.preview !== pending) return;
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
    if (response.status === 409) {
        return payload.message || t("pipeline.error.revisionConflict", "The pipeline changed. Review the latest version before retrying.");
    }
    return payload.message || fallbackMessage;
}

// Only the response carrying the editor document can set its write precondition.
function responseRevision(response) {
    const raw = response.headers.get("X-Pipeline-Revision");
    const revision = Number(raw);
    return raw && /^[0-9]+$/.test(raw) && isRevision(revision) ? revision : null;
}

async function fetchPipelineVersions(pipelineId, signal) {
    try {
        const response = await fetch(`/api/pipelines/${pipelineId}/versions`, { signal });
        return response.ok ? await response.json() : null;
    } catch {
        return null;
    }
}

let versionController;

async function refreshEditorVersions() {
    const pipelineId = state.currentPipelineId;
    if (!isEditorMode() || !pipelineId) return;
    const requestId = ++state.versionRequestId;
    versionController?.abort();
    const controller = new AbortController();
    versionController = controller;
    const timer = window.setTimeout(() => controller.abort(), MONITOR_REFRESH_TIMEOUT_MS);
    try {
        const versions = await fetchPipelineVersions(pipelineId, controller.signal);
        if (requestId !== state.versionRequestId || pipelineId !== state.currentPipelineId) return;
        state.versions = versions;
        renderHeader();
    } finally {
        window.clearTimeout(timer);
        if (versionController === controller) versionController = null;
    }
}

function canRunPipeline() {
    return !state.currentPipelineId || state.versions?.canRun === true;
}

function canStopPipeline() {
    return runtimeCategory(state.versions) === "RUNNING" && state.versions.canStop === true;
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

function editorRequestGuard() {
    const session = state.editorSession;
    const id = state.currentPipelineId;
    return () => isEditorMode() && session === state.editorSession && id === state.currentPipelineId;
}

function checkBaseRevision() {
    if (!isRevision(state.baseRevision)) {
        showMessage("error", t("studio.version.missing", "Cannot verify the saved revision. Keep a copy of your changes before reloading."));
        return false;
    }
    return true;
}

async function loadExistingPipeline() {
    if (!isEditorMode()) return false;
    state.editorSession++;
    window.StreamCraftDraft?.invalidate();
    state.versionRequestId++;
    state.versions = null;
    state.baseRevision = null;
    if (!state.currentPipelineId) {
        renderStudio();
        return false;
    }

    const current = editorRequestGuard();
    const shell = document.querySelector('[data-studio-shell="editor"]');
    if (shell) shell.inert = true;
    renderHeader();
    try {
        const response = await fetch(`/api/pipelines/${state.currentPipelineId}`);
        const detail = response.ok ? await response.json() : null;
        if (!current()) return false;
        if (!detail || String(detail.id) !== state.currentPipelineId) {
            throw new Error(t("studio.pipeline.load.error", "Loading pipeline details failed."));
        }
        state.pipelineMeta.name = detail.name || "";
        state.pipelineMeta.description = detail.description || "";
        fillMetaForm();
        loadDefinitionIntoState(JSON.parse(detail.definitionJson));
        state.baseRevision = responseRevision(response);
        renderHeader();
        refreshEditorVersions();
        return checkBaseRevision();
    } catch (error) {
        if (!current()) return false;
        showMessage("error", error.message || t("studio.pipeline.load.error", "Loading pipeline details failed."));
        renderStudio();
        return false;
    } finally {
        if (current() && shell) shell.inert = false;
    }
}

async function savePipeline() {
    if (!isEditorMode() || studioBusy()) return null;
    const current = editorRequestGuard();
    const editSequence = state.editSequence;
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
                ...(state.currentPipelineId ? { id: Number(state.currentPipelineId), baseRevision: state.baseRevision } : {}),
                name: state.pipelineMeta.name,
                description: state.pipelineMeta.description,
                definitionJson: JSON.stringify(definition)
            })
        });

        if (!response.ok) {
            throw new Error(await parseError(response, t("studio.save.error.retry", "Saving the pipeline failed. Please try again later.")));
        }

        const payload = await response.json();
        if (!current()) return null;
        if (!state.currentPipelineId) {
            state.currentPipelineId = String(payload.id);
            STUDIO_BOOTSTRAP.dataset.pipelineId = state.currentPipelineId;
            window.history.replaceState({}, "", `/studio/${payload.id}`);
        }
        state.baseRevision = responseRevision(response);
        window.StreamCraftDraft?.invalidate();
        state.versions = null;
        const savedDocument = editorRequestGuard();
        await refreshEditorVersions();
        if (!savedDocument() || !checkBaseRevision()) return null;
        if (editSequence === state.editSequence) clearDirty();
        if (state.hasUnsavedChanges) {
            showMessage("info", t("studio.save.newEdits", "Newer changes are still unsaved. Save them before running."));
        } else {
            showMessage("success", t("studio.save.success", "Pipeline {0} saved.", [payload.name || state.pipelineMeta.name]));
        }
        return payload;
    } catch (error) {
        if (!current()) return null;
        refreshEditorVersions();
        showMessage("error", error.message || t("studio.save.error.retry", "Saving the pipeline failed. Please try again later."));
        return null;
    } finally {
        state.requestState.saving = false;
        renderHeader();
    }
}

async function runPipeline() {
    if (!isEditorMode() || studioBusy() || !canRunPipeline()) return;
    const session = state.editorSession;
    const definition = buildDefinition();
    const runCheck = canRunDefinition(definition);
    if (!runCheck.ok) {
        showMessage("info", runCheck.reason);
        return;
    }

    const needsSave = state.hasUnsavedChanges || !state.currentPipelineId;
    const saved = needsSave ? await savePipeline() : true;
    if (!saved || session !== state.editorSession || !state.currentPipelineId || state.hasUnsavedChanges || !canRunPipeline()) {
        return;
    }

    const current = editorRequestGuard();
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
                ...runResourcePayload(),
                baseRevision: state.baseRevision
            })
        });

        if (!response.ok) {
            throw new Error(await parseError(response, t("studio.run.error.retry", "Running the pipeline failed. Please try again later.")));
        }

        if (!current()) return;
        showMessage("success", t("studio.run.success", "Pipeline {0} submitted.", [state.pipelineMeta.name]));
    } catch (error) {
        if (!current()) return;
        showMessage("error", error.message || t("studio.run.error.retry", "Running the pipeline failed. Please try again later."));
    } finally {
        state.requestState.running = false;
        if (current()) {
            state.versions = null;
            refreshEditorVersions();
        }
        renderHeader();
    }
}

async function stopPipeline() {
    if (!isEditorMode() || studioBusy()) return;
    const current = editorRequestGuard();
    if (!state.currentPipelineId) {
        showMessage("info", t("studio.stop.saveFirst", "Save the pipeline first."));
        return;
    }

    if (!canStopPipeline()) {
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
        if (!current()) return;
        showMessage("success", t("studio.stop.success", "Stop request received for pipeline {0}.", [payload.name || state.pipelineMeta.name]));
    } catch (error) {
        if (!current()) return;
        showMessage("error", error.message || t("studio.stop.error.retry", "Stopping the pipeline failed. Please try again later."));
    } finally {
        state.requestState.stopping = false;
        if (current()) {
            state.versions = null;
            refreshEditorVersions();
        }
        renderHeader();
    }
}

function bindToolbarActions() {
    if (!isEditorMode()) {
        return;
    }

    document.addEventListener("keydown", event => {
        if ((event.ctrlKey || event.metaKey) && !event.altKey && !event.shiftKey && event.key.toLowerCase() === "s") {
            event.preventDefault();
            if (!event.repeat) savePipeline();
        }
    });
    byId("save-pipeline-button")?.addEventListener("click", savePipeline);
    byId("run-pipeline-button")?.addEventListener("click", runPipeline);
    byId("preview-pipeline-button")?.addEventListener("click", previewPipeline);
    byId("stop-pipeline-button")?.addEventListener("click", stopPipeline);
    byId("close-node-inspector-button")?.addEventListener("click", closeNodeInspector);
}

const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { join } = require("node:path");
const { test } = require("node:test");
const vm = require("node:vm");

const resources = join(__dirname, "../../main/resources");

function loadStudio(template) {
    const html = readFileSync(join(resources, "templates", template), "utf8");
    // Run the shared bootstrap without starting either page's API requests.
    const elements = new Map([["studio-bootstrap", { dataset: { pageMode: "test" } }]]);
    const document = {
        getElementById: id => elements.get(id),
        querySelector: () => null,
        querySelectorAll: () => []
    };
    const context = vm.createContext({ document, addEventListener() {} });
    context.window = context;
    for (const [, filename] of html.matchAll(/ src="\/js\/(pipeline-port-contract\.js|studio-[a-z-]+\.js)"/g)) {
        const source = readFileSync(join(resources, "static/js", filename), "utf8");
        vm.runInContext(source, context, { filename });
    }
    return { context, elements, html };
}

test("both templates load the shared editor and monitor scripts in dependency order", () => {
    for (const template of ["studio.html", "pipeline-monitor-detail.html"]) {
        const { context } = loadStudio(template);
        assert.equal(typeof context.bootstrapStudioEditor, "function");
        assert.equal(typeof context.refreshMonitorMetrics, "function");
        assert.equal(typeof context.validateSaveDefinition, "function");
    }
});

test("save validates both join inputs and the aggregate following it", () => {
    const { context } = loadStudio("studio.html");
    vm.runInContext('state.pipelineMeta.name = "Test"', context);
    const defaults = operator => context.catalogEntryForOperator(operator).defaultConfig;
    const streamJoin = {
        id: "join", operator: "STREAM_JOIN",
        config: { ...defaults("STREAM_JOIN"), leftKeyField: "a", rightKeyField: "b", targetField: "result" }
    };
    const aggregate = { id: "count", operator: "AGGREGATE", config: { ...defaults("AGGREGATE") } };
    const definition = { nodes: [streamJoin, aggregate], edges: [] };
    const valid = () => context.validateSaveDefinition(definition).ok;
    const left = { targetNodeId: "join", targetPortId: "left" };
    const right = { targetNodeId: "join", targetPortId: "right" };
    for (const edges of [[left], [right], [left, left]]) {
        definition.edges = edges;
        assert.equal(valid(), false);
    }
    definition.edges = [left, right];
    assert.equal(valid(), true);
    aggregate.config.aggregations = [];
    assert.equal(valid(), false);
});

test("template bindings exist and preserve whitespace, defaults and checkbox state", () => {
    const { context, elements, html } = loadStudio("studio.html");
    for (const entry of vm.runInContext("Object.values(OPERATOR_CATALOG)", context)) {
        if (!entry.bindings) continue;
        for (const id of [entry.panelId, ...entry.bindings.map(binding => binding.id)]) {
            assert.equal(html.split(` id="${id}"`).length - 1, 1, id);
        }
    }
    const source = { type: "text" };
    const delimiter = { type: "text" };
    const remove = { type: "checkbox" };
    elements.set("flatten-source-field", source);
    elements.set("flatten-delimiter", delimiter);
    elements.set("flatten-remove-source-field", remove);
    const node = { operator: "FLATTEN", config: { delimiter: " ", removeSourceField: true } };
    context.fillTemplateControls(node);
    assert.equal(remove.checked, true);
    source.value = " customer ";
    remove.checked = false;
    context.readTemplateControls(node);
    assert.deepEqual(node.config, { sourceField: "customer", delimiter: " ", removeSourceField: false });
    delimiter.value = "";
    context.readTemplateControls(node);
    assert.equal(node.config.delimiter, "_");
});

function revisionPage(mode = "editor") {
    const { context, elements } = loadStudio(mode === "editor" ? "studio.html" : "pipeline-monitor-detail.html");
    const state = vm.runInContext("state", context);
    Object.assign(state, { pageMode: mode, currentPipelineId: "42" });
    Object.assign(context, {
        AbortController, setTimeout, clearTimeout,
        history: { replaceState() {} },
        renderStudio: () => context.renderHeader(),
        validateSaveDefinition: () => ({ ok: true }),
        canRunDefinition: () => ({ ok: true })
    });
    vm.runInContext(readFileSync(join(resources, "static/js/i18n.js"), "utf8"), context);
    elements.set("studio-versions", {});
    elements.set("studio-message", { classList: { add() {}, remove() {} } });
    return { context, state, elements };
}

function reply(body, revision, status = 200) {
    const headers = revision == null ? {} : { "X-Pipeline-Revision": String(revision) };
    return Response.json(body, { status, headers });
}

test("draft changes invalidate late manual preview results", async () => {
    const { context, state } = revisionPage();
    context.canPreviewDefinition = () => ({ ok: true });
    let finish;
    context.fetch = () => new Promise(resolve => { finish = resolve; });
    const preview = context.previewPipeline();
    assert.equal(state.preview.running, true);
    context.clearPreviewResults();
    finish(reply({ outputs: [{ nodeId: "old" }] }));
    await preview;
    assert.equal(state.preview.outputs.length, 0);
    assert.equal(state.preview.running, false);
});

test("run stops on a conflicting save and retains the exact legacy base and unsaved canvas", async () => {
    const { context, state, elements } = revisionPage();
    const writes = [];
    context.fetch = async (url, options) => {
        if (url.endsWith("/versions")) return reply({ editableRevision: 4, runningVerified: false, runtimeState: "NOT_RUN", canRun: true });
        if (url.endsWith("/42")) return reply({ id: 42, definitionJson: "{}" }, 0);
        writes.push([url, JSON.parse(options.body).baseRevision]);
        return reply({ message: "Review the latest version" }, null, 409);
    };
    await context.loadExistingPipeline();
    await context.refreshEditorVersions();
    state.nodes.push({ id: "unsaved" });
    context.markDirty();
    await context.runPipeline();
    await context.savePipeline();
    assert.deepEqual(writes, [["/api/pipelines", 0], ["/api/pipelines", 0]]);
    assert.equal(state.nodes[0].id, "unsaved");
    assert.equal(state.hasUnsavedChanges, true);
    assert.equal(state.baseRevision, 0);
    assert.match(elements.get("studio-versions").textContent, /Editing v0 .* Saved v4 .* Running unverified/);
    assert.equal(elements.get("studio-message").textContent, "Review the latest version");
});

test("a first save pins the run even if another editor advances the server head", async () => {
    const { context, state } = revisionPage();
    state.currentPipelineId = null;
    state.pipelineMeta.name = "Local";
    const writes = [];
    context.fetch = async (url, options) => {
        if (url.endsWith("/versions")) return reply({ editableRevision: 2, canRun: true });
        writes.push([url, JSON.parse(options.body)]);
        if (url.endsWith("/run")) return reply({ id: 42, name: "Other", lastRunStatus: "RUNNING" });
        return reply({ id: 42 }, 1);
    };
    await context.runPipeline();
    await context.refreshEditorVersions();
    assert.equal(writes.length, 2);
    assert.equal(writes[0][1].baseRevision, undefined);
    assert.equal(writes[0][1].id, undefined);
    assert.deepEqual(writes[1], ["/api/pipelines/42/run", { parallelism: 1, baseRevision: 1 }]);
    assert.equal(state.baseRevision, 1);
    assert.equal(state.pipelineMeta.name, "Local");
});

test("edits during save remain dirty and cancel the pending run", async () => {
    const { context, state } = revisionPage();
    state.baseRevision = 3;
    state.versions = { canRun: true };
    context.markDirty();
    let finish;
    const posts = [];
    context.fetch = (url, options) => {
        if (url.endsWith("/versions")) return reply({ editableRevision: 4 });
        posts.push([url, JSON.parse(options.body).baseRevision]);
        return new Promise(resolve => { finish = resolve; });
    };
    const running = context.runPipeline();
    state.pipelineMeta.name = "New local name";
    context.markDirty();
    finish(reply({ id: 42, name: "Older name" }, 4));
    await running;
    assert.deepEqual(posts, [["/api/pipelines", 3]]);
    assert.equal(state.baseRevision, 4);
    assert.equal(state.hasUnsavedChanges, true);
    assert.equal(state.pipelineMeta.name, "New local name");
});

test("late detail and version replies cannot replace a different pipeline", async () => {
    const { context, state } = revisionPage();
    let detail, versions;
    context.fetch = url => {
        if (url.endsWith("/42")) return new Promise(resolve => { detail = resolve; });
        if (url.endsWith("/42/versions")) return new Promise(resolve => { versions = resolve; });
        if (url.endsWith("/versions")) return reply({ editableRevision: 2 });
        return reply({ id: 7, definitionJson: "{}" }, 2);
    };
    const lateDetail = context.loadExistingPipeline();
    const lateVersions = context.refreshEditorVersions();
    state.currentPipelineId = "7";
    await context.loadExistingPipeline();
    await context.refreshEditorVersions();
    detail(reply({ id: 42, definitionJson: "{}" }, 9));
    versions(reply({ editableRevision: 9 }));
    await Promise.all([lateDetail, lateVersions]);
    assert.equal(state.currentPipelineId, "7");
    assert.equal(state.baseRevision, 2);
    assert.equal(state.versions.editableRevision, 2);
});

test("missing or invalid revision headers never turn a known pipeline into an unconditional write", async () => {
    for (const header of [null, "", "1e3", "-1", "9007199254740992"]) {
        const { context } = revisionPage();
        const posts = [];
        context.fetch = (url, options) => {
            if (options?.method) posts.push(url);
            if (url.endsWith("/versions")) return reply({ editableRevision: 7 });
            return reply({ id: 42, definitionJson: "{}" }, header);
        };
        await context.loadExistingPipeline();
        await context.refreshEditorVersions();
        await context.savePipeline();
        await context.runPipeline();
        assert.deepEqual(posts, []);
    }
});

test("the monitor hides mismatched jobs and unverified graphs and resets rates across jobs", async () => {
    const { context, state, elements } = revisionPage("monitor");
    const reads = [];
    const graph = { revision: 3, jobId: "A", nodes: [{ id: "route", operator: "ROUTE", type: "TRANSFORM" }],
        edges: [{ sourceNodeId: "route", sourcePortId: "important" }] };
    const metrics = { jobId: "A", nodeMetrics: [{ nodeId: "route", inputRecords: 3, outputRecords: 2 }] };
    const versions = { editableRevision: 4, acceptedRevision: 3, runningRevision: 3, runningVerified: true };
    context.fetch = url => {
        reads.push(url);
        return reply({ "monitor-graph": graph, metrics, versions }[url.split("/").pop()]);
    };
    await context.refreshMonitorMetrics();
    assert.deepEqual(reads.sort(), ["metrics", "monitor-graph", "versions"].map(path => "/api/pipelines/42/" + path));
    assert.equal(state.monitorRevision, 3);
    assert.equal(context.outputPortsForNode(state.nodes[0])[0].id, "important");
    assert.equal(state.monitorMetricsByNodeId.get("route").outputRecords, 2);
    assert.match(elements.get("studio-versions").textContent, /Saved v4 .* Last accepted v3 .* Running v3/);
    metrics.jobId = "B";
    await context.refreshMonitorMetrics();
    assert.equal(state.nodes.length, 0);
    assert.equal(state.monitorMetricsByNodeId.size, 0);
    assert.equal(state.monitorLastSampleAt, null);
    assert.match(elements.get("studio-versions").textContent, /Running unverified/);
    graph.jobId = "B";
    await context.refreshMonitorMetrics();
    assert.equal(state.monitorMetricsByNodeId.get("route").outputRate, null);
    graph.revision = null;
    await context.refreshMonitorMetrics();
    assert.equal(state.nodes.length, 0);
    assert.equal(context.verifiedRunningRevision(), null);
});

test("modern monitoring isolates failures, clears old counters and rejects same-version job swaps", async () => {
    const { context, state, elements } = revisionPage("monitor");
    const versions = { runtimeState: "RUNNING", jobId: "A", runningVerified: true,
        runningRevision: 3, acceptedRevision: 3, editableRevision: 4 };
    const graph = { jobId: "A", revision: 3, nodes: [{ id: "sink", type: "SINK", operator: "KAFKA_SINK" }], edges: [] };
    const metrics = { jobId: "A", revision: 3, status: "RUNNING", sampledAt: 1000, collectionStatus: "PARTIAL",
        nodeMetrics: [{ nodeId: "sink", inputRecords: 0, collectionStatus: "PARTIAL" }] };
    const answers = { versions, "monitor-graph": graph, metrics };
    context.fetch = async url => {
        const answer = answers[url.split("/").pop()];
        if (answer === "offline") throw new Error("offline");
        return typeof answer === "number" ? reply({}, null, answer) : reply(answer);
    };
    const sample = () => context.refreshMonitorMetrics();
    const sink = () => state.monitorMetricsByNodeId.get("sink");
    await sample();
    assert.equal(sink().inputRecords, 0);
    assert.equal(sink().outputRecords, null);
    metrics.nodeMetrics[0].inputRecords = 5;
    metrics.sampledAt = 6000;
    await sample();
    assert.equal(sink().inputRate, 1);
    for (const missing of [503, "offline", { ...metrics, collectionStatus: "UNAVAILABLE" }]) {
        answers.metrics = missing;
        await sample();
        assert.equal(state.nodes.length, 1);
        assert.equal(sink().inputRecords, null);
        assert.equal(sink().inputRate, null);
        assert.equal(context.verifiedRunningRevision(), 3);
    }
    answers.metrics = metrics;
    metrics.sampledAt += 5000;
    await sample();
    assert.equal(sink().inputRate, null);
    versions.jobId = "B";
    await sample();
    assert.equal(state.nodes.length, 0);
    assert.equal(state.monitorMetricsByNodeId.size, 0);
    assert.match(elements.get("studio-versions").textContent, /JobID B/);
    graph.jobId = "B";
    metrics.jobId = "B";
    metrics.revision = 2;
    await sample();
    assert.equal(state.nodes.length, 0);
    answers["monitor-graph"] = 503;
    answers["accepted-graph"] = graph;
    await sample();
    assert.equal(context.verifiedRunningRevision(), 3);
    assert.equal(state.historicalGraph, true);
    assert.equal(state.monitorMetricsByNodeId.size, 0);
    answers.metrics = 403;
    await sample();
    assert.equal(state.nodes.length, 0);
    assert.equal(state.versions, null);
});

test("out of order, reset and widely separated counters produce no rate", () => {
    const { context } = revisionPage("monitor");
    for (const values of [[3, 4, 5], [5, 3, 0], [5, 3, 45], [5, null, 5]]) {
        assert.equal(context.calculateRate(...values), null);
    }
});


test("a reconciled stop retains final counts without implying a current rate", () => {
    const { context, state } = revisionPage("monitor");
    const graph = { revision: 1, jobId: "job", nodes: [{ id: "sink", type: "SINK", operator: "KAFKA_SINK" }], edges: [] };
    const versions = { acceptedRevision: 1, jobId: "job", runtimeState: "STOPPED" };
    const metrics = { revision: 1, jobId: "job", status: "STOPPED", runtimeState: "CANCELED", sampledAt: 1000,
        nodeMetrics: [{ nodeId: "sink", inputRecords: 3 }] };
    for (const time of [1000, 6000]) {
        context.applyMonitorSample(graph, { ...metrics, sampledAt: time }, versions);
        assert.equal(state.monitorMetricsByNodeId.get("sink").inputRecords, 3);
        assert.equal(state.monitorMetricsByNodeId.get("sink").inputRate, null);
    }
    context.applyMonitorSample(graph, { ...metrics, runtimeState: "RUNNING" }, versions);
    assert.equal(state.monitorMetricsByNodeId.get("sink").inputRecords, null);
});

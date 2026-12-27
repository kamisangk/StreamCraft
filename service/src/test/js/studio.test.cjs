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

const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { join } = require("node:path");
const { test } = require("node:test");
const vm = require("node:vm");

const read = file => readFileSync(join(__dirname, "../../main/resources", file), "utf8");
const messages = Object.fromEntries(Array.from(read("messages.properties").matchAll(/^(ai\.\w+)=(.*)$/gm),
    ([, key, value]) => [key, value]));

async function loadConsole(hash, answer) {
    const elements = {};
    const requests = [];
    const createElement = () => ({
        value: "", dataset: {}, children: [], addEventListener() {}, setAttribute() {},
        append(...nodes) { this.children.push(...nodes); }, replaceChildren() { this.children = []; }
    });
    for (const [, id] of read("templates/ai.html").matchAll(/id="ai-(\w+)"/g)) elements[id] = createElement();
    const context = vm.createContext({
        document: { createElement, getElementById: id => elements[id.slice(3)] },
        history: { replaceState() {} }, location: { hash }, addEventListener() {},
        STREAMCRAFT_MESSAGES: messages, STREAMCRAFT_LOCALE: "en-US",
        async fetch(path) {
            requests.push(path);
            return { ok: !answer.code, json: async () => answer };
        }
    });
    context.window = context;
    for (const file of ["i18n.js", "ai.js"]) vm.runInContext(read("static/js/" + file), context);
    await new Promise(resolve => setImmediate(resolve));
    return { elements, requests };
}

test("unrelated fragments load stored platform counts", async () => {
    const { elements, requests } = await loadConsole("#details", { evidence: {
        coverage: "COMPLETE", reason: "OK", target: "PLATFORM", source: "STORED", counts: { TOTAL: 3 }
    } });
    assert.deepEqual(requests, ["/api/ai/status-queries"]);
    assert.equal(elements.progress.textContent, "Complete");
    assert.match(elements.source.textContent, /Target Platform/);
});

test("missing JobID preserves unknown live state and explains the gap", async () => {
    const { elements } = await loadConsole("", { pipelineId: 42, modelStatus: "NOT_REQUESTED", evidence: {
        pipelineId: 42, coverage: "UNAVAILABLE", reason: "MISSING_JOB_ID", target: "UNKNOWN", source: "STORED",
        rawState: "UNKNOWN", storedStatus: "STOPPED", metrics: {}
    } });
    assert.equal(elements.progress.textContent, "Live status unavailable");
    assert.equal(elements.gap.textContent, "No JobID recorded. Live state is unknown.");
    assert.equal(elements.facts.children[0].children[1].textContent, "UNKNOWN");
    assert.match(elements.source.textContent, /Target Unknown/);
});

test("failed requests still offer a retry", async () => {
    const { elements } = await loadConsole("", { code: "UNAVAILABLE" });
    assert.equal(elements.progress.textContent, "Status unavailable. Try again.");
    assert.equal(elements.result.hidden, true);
});

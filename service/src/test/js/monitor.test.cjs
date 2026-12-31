const test = require('node:test');
const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { join } = require('node:path');
const vm = require('node:vm');

function monitor() {
    const page = readFileSync(join(__dirname, '../../main/resources/templates/main.html'), 'utf8');
    const script = page.split('<script>')[1].split('</script>')[0];
    const elements = {};
    const document = {
        getElementById(id) {
            return elements[id] ??= { dataset: {}, style: {}, setAttribute() {} };
        }
    };
    const context = vm.createContext({ window: {}, document });
    vm.runInContext(script.split('monitorRefreshButton.addEventListener')[0], context);
    return { context, elements };
}

test('monitor trend distinguishes zero, gaps, rollbacks and changing executions', () => {
    const { context } = monitor();
    let now = 0;
    function sample(value, execution = 'job') {
        context.appendMonitorRealtimeSample({ sourceOutputRecords: value, sinkInputRecords: 0 }, now += 5000, execution);
        return vm.runInContext('monitorRealtimeSamples.length', context);
    }
    assert.equal(sample(0), 1);
    assert.equal(sample(3), 2);
    assert.equal(sample(2), 1);
    assert.equal(sample(null), 0);
    assert.equal(sample(1), 1);
    assert.equal(sample(2, 'other'), 1);
});

test('idle and empty health are neutral and unknown status remains visible on a stored running task', () => {
    const { context, elements } = monitor();
    const summary = { totalTasks: 0, runningTasks: 0, unknownTasks: 0, failedTasks: 0, healthScore: 0 };
    context.renderSummary(summary);
    const label = elements['pipeline-monitor-health-label'];
    assert.equal(label.textContent, 'No tasks yet');
    context.renderSummary({ ...summary, totalTasks: 1 });
    assert.equal(label.textContent, 'No running jobs');
    context.renderCards([{ storedStatus: 'RUNNING', monitorStatus: 'UNKNOWN', totalInputRecords: 3421 }]);
    const card = elements['pipeline-monitor-cards'].innerHTML;
    assert.match(card, /Unknown/);
    assert.doesNotMatch(card, /3.4K/);
});

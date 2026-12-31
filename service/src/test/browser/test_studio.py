"""Offline Studio smoke tests. From the repository root run:
    python -m pip install "playwright>=1.45"
    python -m playwright install chromium
    python service/src/test/browser/test_studio.py
"""
import json
import re
import unittest
from pathlib import Path
from urllib.parse import urlsplit

from playwright.sync_api import expect, sync_playwright

RESOURCES = Path(__file__).resolve().parents[2] / 'main/resources'
ORIGIN = 'http://streamcraft.test'
PIPELINE = '/api/pipelines/42'
NODES = [
    dict(id='src', name='Source', type='SOURCE', operator='KAFKA_SOURCE', ui=dict(x=50, y=175),
         config=dict(bootstrapServers='broker:9092', topics=['input'], groupId='demo')),
    dict(id='dst', name='Sink', type='SINK', operator='KAFKA_SINK', ui=dict(x=465, y=255),
         config=dict(bootstrapServers='broker:9092', topic='output')),
]
EDGE = dict(id='link', sourceNodeId='src', sourcePortId='records', targetNodeId='dst', targetPortId='records')
DETAIL = dict(id=42, name='Studio test', definitionJson=json.dumps(dict(nodes=NODES, edges=[EDGE])))
GRAPH = dict(jobId='job-3', revision=3, edges=[EDGE],
             nodes=[{k: v for k, v in node.items() if k != 'config'} for node in NODES])

# Only the Tailwind utilities needed for layout and hit testing without a CDN.
CSS = '''<style>
* {box-sizing:border-box} body {margin:0} .hidden {display:none!important}
.relative {position:relative} .absolute {position:absolute} .inset-0 {inset:0} .inset-3 {inset:12px}
.flex {display:flex} .flex-col {flex-direction:column} .flex-1 {flex:1} .min-h-0 {min-height:0}
.overflow-hidden {overflow:hidden} .overflow-y-auto {overflow-y:auto} .shrink-0 {flex-shrink:0}
.w-full {width:100%} .h-full {height:100%} .pointer-events-none {pointer-events:none}
.z-50 {z-index:50} .sc-monitor-page {height:100vh}
</style>'''


def render_template(filename):
    # Supply the common head and bootstrap values normally rendered by Thymeleaf.
    templates = RESOURCES / 'templates'
    html = (templates / filename).read_text(encoding='utf-8')
    shell = (templates / 'fragments/app-shell.html').read_text(encoding='utf-8')
    head = re.compile(r'<head\b.*?</head>', re.S)
    common_head = head.search(shell).group().replace('</head>', CSS + '</head>')
    html = head.sub(lambda _: common_head, html, count=1)
    return html.replace('id="studio-bootstrap"', 'id="studio-bootstrap" data-pipeline-id="42" '
                        'data-csrf-header="X-CSRF-TOKEN" data-csrf-token="test"', 1)


class StudioTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        playwright = sync_playwright().start()
        cls.addClassCleanup(playwright.stop)
        cls.browser = playwright.chromium.launch()
        cls.addClassCleanup(cls.browser.close)

    def setUp(self):
        self.page = self.browser.new_page(viewport={'width': 1920, 'height': 1080})
        self.addCleanup(self.page.close)
        self.errors = []
        self.saved = []
        self.revision = 4
        self.reads = []
        self.page.on('pageerror', lambda error: self.errors.append(str(error)))
        self.page.on('console', lambda msg: self.errors.append(msg.text) if msg.type == 'error' else None)
        self.page.route('**/*', self.route)
        self.source = self.page.locator('.draggable-node[data-node-id="src"]')
        self.sink = self.page.locator('.draggable-node[data-node-id="dst"]')

    def tearDown(self):
        self.assertEqual(self.errors, [])

    def route(self, route):
        request = route.request
        url = urlsplit(request.url)
        if url.hostname == 'cdn.tailwindcss.com':
            return route.fulfill(content_type='application/javascript', body='window.tailwind = {}')
        if url.hostname != 'streamcraft.test' or url.path == '/favicon.ico':
            return route.fulfill(status=204)
        if request.method == 'GET':
            if url.path.startswith('/js/'):
                script = RESOURCES / 'static' / url.path.lstrip('/')
                if script.is_file():
                    return route.fulfill(path=script, content_type='application/javascript; charset=utf-8')
            self.reads.append(url.path)
            if url.path == '/api/runtime-target':
                return route.fulfill(json={'configured': False})
            if url.path == PIPELINE:
                return route.fulfill(json=DETAIL, headers={'X-Pipeline-Revision': str(self.revision)})
            if url.path == PIPELINE + '/versions':
                return route.fulfill(json=dict(editableRevision=self.revision, acceptedRevision=3,
                                               runningRevision=3, runningVerified=True))
            if url.path == PIPELINE + '/monitor-graph':
                return route.fulfill(json=GRAPH)
            if url.path == PIPELINE + '/metrics':
                total = 300 + self.reads.count(url.path)
                metrics = [dict(nodeId='src', inputRecords=0, outputRecords=total),
                           dict(nodeId='dst', inputRecords=total, outputRecords=0)]
                return route.fulfill(json=dict(jobId='job-3', status='RUNNING', collectionStatus='AVAILABLE',
                                               nodeMetrics=metrics))
        if request.method == 'POST' and url.path == '/api/pipelines':
            self.saved.append(request)
            self.revision += 1
            return route.fulfill(json=request.post_data_json, headers={'X-Pipeline-Revision': str(self.revision)})
        self.errors.append(f'Unexpected {request.method} {request.url}')
        return route.fulfill(status=404)

    def open_page(self, path, filename):
        html = render_template(filename)
        self.page.route(ORIGIN + path, lambda route: route.fulfill(content_type='text/html; charset=utf-8', body=html))
        self.page.goto(ORIGIN + path)

    def check_graph(self, count=2):
        expect(self.page.locator('#nodes-layer .draggable-node')).to_have_count(count)
        expect(self.page.locator('#nodes-layer .node-port')).to_have_count(count)
        for node, direction in [(self.source, 'output'), (self.sink, 'input')]:
            expect(node.locator(f'.node-port[data-port-direction="{direction}"][data-port-id="records"]')).to_be_visible()
        edge = self.page.locator('#edges-layer path[data-edge-id]')
        expect(edge).to_have_count(1)
        expect(edge).to_have_attribute('data-edge-id', 'link')
        expect(edge).to_be_visible()
        self.assertGreater(edge.evaluate('path => path.getTotalLength()'), 0)

    def test_list_observations_and_focus(self):
        items = [dict(id=i, name='Test', lastRunStatus='RUNNING', runtimeState=value)
                 for i, value in enumerate(['UNKNOWN', 'UNKNOWN', 'UNKNOWN', None, 'CANCELED'], 1)]
        self.page.route(ORIGIN + '/api/pipelines', lambda route: route.fulfill(json=items))
        self.open_page('/pipelines', 'pipeline-list.html')
        page = self.page
        expect(page.locator('#summary-total')).to_have_text('5')
        expect(page.locator('#summary-running')).to_have_text('0')
        expect(page.locator('#summary-stopped')).to_have_text('1')
        expect(page.locator('#summary-unknown')).to_have_text('4')
        page.select_option('#pipeline-status-filter', 'UNKNOWN')
        expect(page.locator('tbody tr')).to_have_count(4)
        expect(page.locator('tbody button:enabled')).to_have_count(0)
        expect(page.locator('tbody a[href$="/monitor"]')).to_have_count(4)
        items[0].update(runtimeState='RUNNING', canStop=True)
        page.evaluate("window.dispatchEvent(new Event('focus'))")
        expect(page.locator('#summary-running')).to_have_text('1')
        page.select_option('#pipeline-status-filter', 'RUNNING')
        expect(page.locator('.stop-button')).to_be_enabled()
        expect(page.locator('.delete-button')).to_be_disabled()

    def test_editor_saves_independent_copy(self):
        self.open_page('/studio/42', 'studio.html')
        self.check_graph()
        expect(self.page.locator('#studio-versions')).to_contain_text('Editing v4')
        self.assertCountEqual(self.reads, ['/api/runtime-target', PIPELINE, PIPELINE + '/versions'])
        page = self.page
        status = page.locator('#studio-status')
        expect(page.locator('#pipeline-name')).to_have_value('Studio test')
        expect(status).to_have_text('Saved')
        sink_body = self.sink.locator('.studio-node-body')
        sink_body.click()
        expect(page.locator('.draggable-node.node-active')).to_have_attribute('data-node-id', 'dst')
        topic = page.locator('#sink-topic')
        expect(topic).to_have_value('output')
        page.locator('#node-display-name').fill('Updated sink')
        topic.fill('edited')
        self.source.locator('.studio-node-body').click()
        expect(self.sink.locator('.studio-node-title')).to_have_text('Updated sink')
        expect(status).to_have_text('Unsaved changes')

        sink_body.click(button='right')
        page.locator('#node-context-menu [data-node-context-action="copy"]').click()
        self.check_graph(3)
        copied = page.locator('.draggable-node.node-active')
        copy_id = copied.get_attribute('data-node-id')
        self.assertTrue(copy_id)
        expect(copied.locator('.studio-node-title')).to_have_text('Updated sink')
        expect(topic).to_have_value('edited')
        topic.fill('copy-topic')
        page.locator('#save-pipeline-button').click()
        expect(status).to_have_text('Saved')
        expect(page.locator('#studio-message')).to_contain_text('Studio test saved')
        expect(page.locator('#studio-versions')).to_contain_text('Editing v5')

        self.assertEqual(len(self.saved), 1)
        request = self.saved[0]
        self.assertEqual(request.headers.get('x-csrf-token'), 'test')
        payload = request.post_data_json
        self.assertEqual(payload['baseRevision'], 4)
        self.assertEqual((payload['id'], payload['name']), (42, 'Studio test'))
        definition = json.loads(payload['definitionJson'])
        self.assertEqual(definition['edges'], [EDGE])
        nodes = {node['id']: node for node in definition['nodes']}
        self.assertEqual(len(definition['nodes']), 3)
        self.assertEqual(set(nodes), {'src', 'dst', copy_id})
        for node_id, value in [('dst', 'edited'), (copy_id, 'copy-topic')]:
            self.assertEqual(nodes[node_id]['displayName'], 'Updated sink')
            self.assertEqual(nodes[node_id]['config']['topic'], value)
        self.check_graph(3)

    def test_stop_rechecks_live_actions_without_overwriting_local_edits(self):
        page = self.page
        page.clock.install(time='2025-01-01T00:00:00Z')
        page.clock.pause_at('2025-01-01T01:00:00Z')
        evidence = dict(editableRevision=4, acceptedRevision=3, runningRevision=3, runningVerified=True,
                        jobId='first', runtimeState='RUNNING', canStop=True, canRun=False)
        page.route(ORIGIN + PIPELINE + '/versions', lambda route: route.fulfill(json=evidence))
        page.route(ORIGIN + PIPELINE + '/stop', lambda route: route.fulfill(json={'lastRunStatus': 'RUNNING'}))
        self.open_page('/studio/42', 'studio.html')
        stop = page.locator('#stop-pipeline-button')
        run = page.locator('#run-pipeline-button')
        expect(stop).to_be_enabled()
        page.locator('#pipeline-name').fill('Local edits')
        stop.click()
        expect(page.locator('#studio-message')).to_contain_text('Stop request received')
        expect(stop).to_be_enabled()
        evidence.update(editableRevision=5, runtimeState='CANCELED', runningVerified=False, canStop=False, canRun=True)
        page.clock.run_for(5000)
        expect(run).to_be_enabled()
        expect(stop).to_be_hidden()
        evidence.update(jobId='second', runtimeState='UNKNOWN', canRun=False)
        page.evaluate("window.dispatchEvent(new Event('focus'))")
        expect(run).to_be_disabled()
        expect(page.locator('#studio-versions')).to_contain_text('Editing v4 · Saved v5')
        expect(page.locator('#studio-status')).to_have_text('Unsaved changes')
        expect(page.locator('#pipeline-name')).to_have_value('Local edits')

    def test_keyboard_save_uses_loaded_revision(self):
        self.open_page('/studio/42', 'studio.html')
        self.check_graph()
        self.page.locator('#pipeline-name').fill('Keyboard edit')
        self.page.keyboard.press('Control+s')
        expect(self.page.locator('#studio-versions')).to_contain_text('Editing v5')
        self.assertEqual(len(self.saved), 1)
        self.assertEqual(self.saved[0].post_data_json['baseRevision'], 4)
        self.assertEqual(self.saved[0].post_data_json['name'], 'Keyboard edit')

    def test_offline_monitor_layout(self):
        page = self.page
        nodes = GRAPH['nodes'] + [dict(id='filter', operator='FILTER', type='TRANSFORM', ui=dict(x=160, y=80)),
                                  dict(GRAPH['nodes'][1], id='second')]
        edges = [dict(EDGE, targetNodeId='filter'),
                 dict(EDGE, id='a', sourceNodeId='filter', sourcePortId='matched'),
                 dict(EDGE, id='b', sourceNodeId='filter', sourcePortId='rejected', targetNodeId='second')]
        page.route(ORIGIN + PIPELINE + '/monitor-graph', lambda route: route.fulfill(
            json=dict(GRAPH, nodes=nodes, edges=edges)))
        page.route('https://cdn.tailwindcss.com/**', lambda route: route.fulfill(status=204))
        for language in ('zh_CN', 'en_US'):
            url = ORIGIN + '/pipelines/42/monitor?lang=' + language
            messages = dict(line.split('=', 1) for line in (RESOURCES / f'messages_{language}.properties')
                            .read_bytes().decode('unicode_escape').splitlines() if line.startswith(('studio.', 'monitorDetail.')))
            html = render_template('pipeline-monitor-detail.html').replace(CSS, '')
            html = html.replace('/*[[${streamCraftMessages}]]*/ {}', json.dumps(messages))
            page.route(url, lambda route: route.fulfill(content_type='text/html; charset=utf-8', body=html))
            page.goto(url)
            expect(page.locator('[data-edge-id]')).to_have_count(3)
            for width, height in ((1280, 720), (1440, 960), (1920, 1080)):
                page.set_viewport_size(dict(width=width, height=height))
                page.evaluate('() => new Promise(done => requestAnimationFrame(() => requestAnimationFrame(done)))')
                self.assertEqual(page.evaluate('state.nodes.map(n => n.ui)'), [node['ui'] for node in nodes])
                self.assertTrue(page.evaluate("""() => {
                    const cards = [...document.querySelectorAll('.draggable-node')].map(e => e.getBoundingClientRect());
                    return cards.length === 4 && cards.every((a, i) => a.width > 200 && a.height > 100 &&
                        cards.slice(i+1).every(b => a.right < b.left || a.left > b.right || a.bottom < b.top || a.top > b.bottom));
                }"""))
                self.assertTrue(page.evaluate("""() => state.edges.every(edge => {
                    const path = document.querySelector('[data-edge-id="' + edge.id + '"]');
                    const near = (point, anchor) => Math.hypot(point.x-anchor.x, point.y-anchor.y) < 1;
                    return near(path.getPointAtLength(0), resolvePortAnchor(edge.sourceNodeId, 'output', edge.sourcePortId)) &&
                        near(path.getPointAtLength(path.getTotalLength()), resolvePortAnchor(edge.targetNodeId, 'input', edge.targetPortId));
                })"""))

    def test_monitor_history_is_separate_from_live_metrics(self):
        page = self.page
        versions = dict(jobId='job-3', runtimeState='RUNNING', editableRevision=4, acceptedRevision=3,
                        runningRevision=3, runningVerified=True)
        sample = dict(jobId='job-3', revision=3, status='RUNNING', collectionStatus='PARTIAL',
                      sampledAt='2026-12-30T03:05:00Z', nodeMetrics=[dict(nodeId='dst', inputRecords=121)])
        live = dict(GRAPH)
        history = dict(GRAPH)
        for path, data in [('monitor-graph', live), ('accepted-graph', history), ('metrics', sample), ('versions', versions)]:
            page.route(ORIGIN + PIPELINE + '/' + path, lambda route, request, body=data: route.fulfill(json=body))
        self.open_page('/monitor/42', 'pipeline-monitor-detail.html')
        expect(self.sink.get_by_text('121', exact=True)).to_have_count(1)
        expect(page.locator('#monitor-data-time')).to_contain_text('2026')
        versions.update(runtimeState='UNKNOWN', runningVerified=False, runtimeReason='TARGET_CHANGED')
        live.clear()
        page.locator('#refresh-button').click()
        expect(page.locator('#studio-versions')).to_contain_text('Historical accepted graph')
        expect(page.locator('#monitor-data-time')).to_contain_text('—')
        self.check_graph()
        expect(page.locator('#nodes-layer .grid')).to_have_count(0)
        history.update(jobId='wrong-job')
        page.locator('#refresh-button').click()
        expect(page.locator('#nodes-layer .draggable-node')).to_have_count(0)
        expect(page.locator('#studio-message')).to_be_visible()
        self.assertNotIn(PIPELINE, self.reads)

    def test_read_only_monitor_refreshes(self):
        page = self.page
        # Freeze before navigation so polling cannot race the manual refresh.
        page.clock.install(time='2025-01-01T00:00:00Z')
        page.clock.pause_at('2025-01-01T01:00:00Z')
        self.open_page('/monitor/42', 'pipeline-monitor-detail.html')

        def check_sample(total):
            for node in (self.source, self.sink):
                expect(node.get_by_text(str(total), exact=True).first).to_be_visible()
            self.check_graph()

        check_sample(301)
        expect(page.locator('#studio-versions')).to_contain_text('Saved v4')
        expect(page.locator('#studio-versions')).to_contain_text('Running v3')
        expect(page.locator('#monitor-last-refresh')).not_to_contain_text('--')
        self.sink.locator('.studio-node-body').click()
        expect(page.locator('.draggable-node.node-active')).to_have_count(0)
        page.locator('#refresh-button').click()
        check_sample(302)
        page.clock.run_for(5000)
        check_sample(303)
        self.assertCountEqual(self.reads, [PIPELINE + suffix for suffix in ('/monitor-graph', '/metrics', '/versions')] * 3)
        self.assertEqual(self.saved, [])


if __name__ == '__main__':
    unittest.main(verbosity=2)

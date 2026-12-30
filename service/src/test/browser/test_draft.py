"""Offline draft handoff and editor guards. Run like test_studio.py."""
import json
import re
import unittest
from urllib.parse import urlsplit

import test_studio as studio
from playwright.sync_api import expect

SESSION = 'b0e09d14-c080-4cdb-b4ae-c5c9b6deb09c'
API = '/api/ai/drafts'
GRAPH = dict(nodes=[
    dict(id='src', operator='KAFKA_SOURCE', type='SOURCE', config=dict(format='JSON')),
    dict(id='filter', operator='FILTER', type='TRANSFORM', config=dict(condition='amount >= 100')),
    dict(id='db', operator='MYSQL_SINK', type='SINK', config={}),
    dict(id='dst', operator='KAFKA_SINK', type='SINK', config={})], edges=[
    dict(id=port, sourceNodeId=src, sourcePortId=port, targetNodeId=dst, targetPortId='records')
    for src, port, dst in [('src', 'records', 'filter'), ('filter', 'matched', 'db'), ('filter', 'rejected', 'dst')]])


def page_html(editor, language):
    template = studio.render_template('studio.html' if editor else 'ai.html')
    template = template.replace('data-pipeline-id="42"', 'data-pipeline-id=""')
    panel = (studio.RESOURCES / 'templates/fragments/ai-draft.html').read_text()
    panel = panel.replace('id="draft-form"', 'id="draft-form" data-header="X-CSRF-TOKEN" data-token="test"')
    if editor:
        panel = panel.replace('id="draft-panel"', 'id="draft-panel" class="draft-floating" hidden')
    attr = 'unless' if editor else 'if'
    panel = ''.join(line for line in panel.splitlines(True) if f'th:{attr}=' not in line)
    messages = dict(line.split('=', 1) for line in (studio.RESOURCES / f'messages_{language}.properties')
                    .read_bytes().decode('unicode_escape').splitlines() if line.startswith('ai.draft.'))
    panel = re.sub(r'th:text="#\{([^}]+)\}">', lambda m: '>' + messages[m[1]], panel)
    template = template.replace('/*[[${streamCraftMessages}]]*/ {}', json.dumps(messages))
    return re.sub(r'<section th:replace="~\{fragments/ai-draft.*?</section>', lambda _: panel, template)


class DraftTest(unittest.TestCase):
    setUpClass = classmethod(studio.StudioTest.setUpClass.__func__)
    tearDown = studio.StudioTest.tearDown

    def setUp(self):
        studio.StudioTest.setUp(self)
        self.page.set_viewport_size(dict(width=375, height=780))
        self.page.set_default_timeout(3000)
        self.draft = None
        self.pending = []
        self.hold = False
        self.page.route(studio.ORIGIN + '/ai', lambda r: r.fulfill(content_type='text/html', body=page_html(False, 'en_US')))
        self.page.route(studio.ORIGIN + '/studio', lambda r: r.fulfill(content_type='text/html', body=page_html(True, 'zh_CN')))

    def route(self, route):
        req = route.request
        path = urlsplit(req.url).path
        if not path.startswith(API):
            return studio.StudioTest.route(self, route)
        if req.method == 'GET':
            return route.fulfill(json=self.draft)
        self.assertEqual(req.headers['x-csrf-token'], 'test')
        body = req.post_data_json
        self.assertNotIn('private-value', req.post_data)
        if path.endswith('/preview'):
            return route.fulfill(json=dict(samples=[dict(amount=n, before='MYSQL_SINK' if n >= 100 else 'KAFKA_SINK',
                                                     after='MYSQL_SINK' if n >= 200 else 'KAFKA_SINK')
                                                   for n in (99, 100, 120, 200, 360)]))
        patch = 'definition' in body
        if patch:
            self.assertEqual(body['targetNodeId'], 'filter')
            self.assertEqual(body['definition']['nodes'][1]['type'], 'TRANSFORM')
        self.draft = dict(conversationId=SESSION, draftRevision=body.get('draftRevision', 0) + 1,
                          clientRevision=body['clientRevision'], nodeId='filter', definition=None if patch else GRAPH,
                          beforeExpression='amount >= 100' if patch else None,
                          expression='amount >= 200' if patch else 'amount >= 100')
        if self.hold:
            self.pending.append(route)
            return
        route.fulfill(json=self.draft)

    def generate(self):
        page = self.page
        page.fill('#draft-input', page.get_attribute('#draft-input', 'placeholder'))
        page.click('#draft-generate')

    def test_new_instruction_clears_review_and_keeps_session(self):
        page = self.page
        page.goto(studio.ORIGIN + '/ai')
        self.generate()
        page.click('#draft-preview')
        expect(page.locator('#draft-table')).to_be_visible()
        page.fill('#draft-input', 'Change threshold to 200')
        expect(page.locator('#draft-review')).to_be_hidden()
        self.assertIsNone(page.get_attribute('#draft-link', 'href'))
        expect(page.locator('#draft-samples tr')).to_have_count(0)
        page.click('#draft-generate')
        expect(page.locator('#draft-review')).to_be_visible()
        self.assertEqual(self.draft['draftRevision'], 2)

    def test_desktop_create_layout(self):
        page = self.page
        page.set_viewport_size(dict(width=1280, height=900))
        page.goto(studio.ORIGIN + '/studio')
        page.click('#draft-open')
        self.generate()
        page.click('#draft-apply')
        cards = page.locator('#nodes-layer .draggable-node')
        expect(cards).to_have_count(4)
        boxes = cards.evaluate_all('cards => cards.map(card => card.getBoundingClientRect().toJSON())')
        for i, a in enumerate(boxes):
            for b in boxes[:i]:
                self.assertTrue(a['left'] >= b['right'] or b['left'] >= a['right']
                                or a['top'] >= b['bottom'] or b['top'] >= a['bottom'], (a, b))
        page.fill('#draft-input', 'Change threshold to 200')
        expect(page.locator('#draft-undo')).to_be_visible()

    def test_handoff_compare_and_undo(self):
        page = self.page
        page.goto(studio.ORIGIN + '/ai')
        expect(page.locator('#draft-generate')).to_have_text('Generate draft')
        self.generate()
        page.click('#draft-link')
        expect(page.locator('#draft-apply')).to_have_text('应用到画布')
        expect(page.locator('#draft-required')).to_be_visible()
        page.click('#draft-apply')
        expect(page.locator('#nodes-layer .draggable-node')).to_have_count(4)
        page.evaluate("state.nodes[0].config.password = 'private-value'")
        self.generate()
        self.assertEqual(self.draft['draftRevision'], 2)
        page.click('#draft-preview')
        expect(page.locator('.draft-changed td:first-child')).to_have_text(['100', '120'])
        self.assertTrue(page.eval_on_selector('#draft-panel', 'p => p.scrollWidth <= p.clientWidth'))
        page.click('#draft-apply')
        expect(page.locator('#draft-status')).to_contain_text('已应用')
        self.assertEqual(page.evaluate('state.nodes[1].config.condition'), 'amount >= 200')
        self.assertTrue(page.evaluate('state.hasUnsavedChanges'))
        page.click('#draft-undo')
        self.assertEqual(page.evaluate('state.nodes[1].config.condition'), 'amount >= 100')
        self.assertEqual(page.evaluate('state.nodes[0].config.password'), 'private-value')
        self.assertEqual(self.saved, [])

    def test_changed_base_and_manual_edits_block_apply(self):
        page = self.page
        page.goto(studio.ORIGIN + '/studio')
        page.click('#draft-open')
        self.generate()
        expect(page.locator('#draft-review')).to_be_visible()
        page.evaluate('state.baseRevision = 7')
        page.click('#draft-apply')
        expect(page.locator('#draft-review')).to_be_hidden()
        self.assertEqual(page.evaluate('state.nodes.length'), 0)
        page.evaluate('state.baseRevision = null')
        self.generate()
        page.click('#draft-apply')
        expect(page.locator('#draft-undo')).to_be_visible()
        page.evaluate("state.nodes[1].config.condition = 'amount >= 500'; markDirty()")
        expect(page.locator('#draft-undo')).to_be_hidden()
        self.assertEqual(page.evaluate('state.nodes[1].config.condition'), 'amount >= 500')
        self.assertEqual(self.saved, [])

    def test_late_reply_and_changed_server_revision(self):
        page = self.page
        page.goto(studio.ORIGIN + '/studio')
        page.click('#draft-open')
        self.hold = True
        self.generate()
        page.evaluate("state.pipelineMeta.name = 'manual'; markDirty()")
        self.pending.pop().fulfill(json=self.draft)
        expect(page.locator('#draft-review')).to_be_hidden()
        self.hold = False
        self.generate()
        expect(page.locator('#draft-review')).to_be_visible()
        self.draft['draftRevision'] += 1
        page.click('#draft-apply')
        expect(page.locator('#draft-review')).to_be_hidden()
        self.assertEqual(page.evaluate('state.nodes.length'), 0)
        self.assertEqual(page.evaluate('state.pipelineMeta.name'), 'manual')
        self.assertEqual(self.saved, [])


if __name__ == '__main__':
    unittest.main(verbosity=2)

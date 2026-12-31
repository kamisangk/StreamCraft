"""Offline inspection dialog tests. Run like test_studio.py."""
import json
import re
import unittest
from urllib.parse import urlsplit
from uuid import UUID

from playwright.sync_api import expect
import test_studio as studio

ROOT = '/api/inspections'
PLAN = dict(scope='PLATFORM', pipelineId=None, frequency='DAILY', hour=9, minute=0, zone='Asia/Shanghai')
NEXT = [f'2030-01-0{i}T01:00:00Z' for i in range(1, 4)]
REPORT = dict(observedAt=NEXT[0], source='STORED', coverage='COMPLETE', total=2, observed=2, failures=0, summary=None)
RUN = dict(id='run', scheduleId='schedule', revision=1, dueAt=NEXT[0], manual=False, status='COMPLETED', report=REPORT)


def page_html(language, enabled):
    html = studio.render_template('ai.html')
    panel = (studio.RESOURCES / 'templates/fragments/inspections.html').read_text()
    panel = panel.replace('id="inspection-panel"', 'id="inspection-panel" data-header="X-CSRF-TOKEN" data-token="test"')
    if not enabled:
        panel = re.sub(r'<section th:if=.*?</section>', '', panel, flags=re.S)
    messages = dict(line.split('=', 1) for line in (studio.RESOURCES / f'messages_{language}.properties')
                    .read_bytes().decode('unicode_escape').splitlines() if line.startswith(('inspection.', 'ai.')))
    panel = re.sub(r'th:text="#\{([^}]+)\}">', lambda m: '>' + messages[m[1]], panel)
    html = html.replace('/*[[${streamCraftMessages}]]*/ {}', json.dumps(messages))
    html = html.replace("/*[[${currentLocaleTag}]]*/ 'zh-CN'", json.dumps(language.replace('_', '-')))
    return html.replace('<th:block th:replace="~{fragments/inspections :: panel}"></th:block>', panel)


class InspectionsTest(unittest.TestCase):
    setUpClass = classmethod(studio.StudioTest.setUpClass.__func__)
    tearDown = studio.StudioTest.tearDown

    def setUp(self):
        studio.StudioTest.setUp(self)
        self.page.set_default_timeout(4000)
        self.page.set_viewport_size(dict(width=375, height=780))
        self.panel = self.page.locator('#inspection-panel')
        self.schedules = self.page.locator('#inspection-schedules')
        self.detail = self.page.locator('#inspection-detail')
        self.schedule = None
        self.history = [RUN]
        self.posts = []
        self.previews = []
        self.pending = []
        self.hold = False
        self.denied = False

    def open(self, language='en_US', enabled=True):
        self.enabled = enabled
        url = studio.ORIGIN + '/ai'
        html = page_html(language, enabled)
        self.page.route(url, lambda r: r.fulfill(content_type='text/html; charset=utf-8', body=html))
        self.page.goto(url)
        self.page.click('#inspection-open')
        expect(self.panel).to_be_visible()

    def route(self, route):
        req = route.request
        path = urlsplit(req.url).path
        if not path.startswith(ROOT):
            return studio.StudioTest.route(self, route)
        if req.method == 'GET':
            self.reads.append(path)
            if path == ROOT:
                return route.fulfill(json=dict(enabled=self.enabled, plans=[self.schedule] if self.schedule else []))
            if path == ROOT + '/schedule/history':
                return route.fulfill(json=self.history)
            item = next(run for run in self.history if path == ROOT + '/schedule/history/' + run['id'])
            return route.fulfill(json=item)
        self.assertEqual(req.method, 'POST')
        self.assertEqual(req.headers['x-csrf-token'], 'test')
        self.assertEqual(req.headers['content-type'], 'application/json')
        body = req.post_data_json
        self.posts.append(path)
        if path == ROOT + '/preview':
            self.previews.append(body)
            if self.hold:
                return self.pending.append(route)
            return route.fulfill(json=dict(plan=body, previewId='review', next=NEXT))
        if self.denied:
            return route.fulfill(status=403, json=dict(code='FORBIDDEN', message='private-message'))
        if path == ROOT:
            self.assertEqual(body, dict(previewId='review', confirmed=True))
            self.schedule = dict(id='schedule', plan=self.previews[-1], revision=1, enabled=True, nextDue=NEXT[0])
        elif path == ROOT + '/schedule/run':
            self.assertEqual(UUID(body.pop('requestId')).version, 4)
            self.assertEqual(body, dict(revision=self.schedule['revision']))
            manual = dict(RUN, manual=True, revision=body['revision'], id='manual', report=dict(
                REPORT, observed=0, failures=None, source='UNAVAILABLE', coverage='UNAVAILABLE'))
            self.history.insert(0, manual)
            return route.fulfill(json=manual)
        else:
            self.assertEqual(body, dict(revision=self.schedule['revision']))
            self.assertEqual(path, ROOT + '/schedule/' + ('pause' if self.schedule['enabled'] else 'resume'))
            self.schedule.update(enabled=not self.schedule['enabled'], revision=body['revision'] + 1)
        return route.fulfill(json=self.schedule)

    def test_preview_confirm_manage_and_read_observations(self):
        page = self.page
        self.open()
        page.click('#inspection-preview')
        expect(page.locator('#inspection-plan')).to_have_text('Platform · Daily 09:00 · Asia/Shanghai')
        times = page.locator('#inspection-next time')
        expect(times).to_have_count(3)
        for index, at in enumerate(NEXT):
            expect(times.nth(index)).to_have_attribute('datetime', at)
            expect(times.nth(index)).to_contain_text('09:00')
        self.assertEqual(self.previews, [PLAN])
        self.assertIsNone(self.schedule)
        self.assertTrue(self.panel.evaluate('p => p.scrollWidth <= p.clientWidth'))
        page.eval_on_selector('#inspection-confirm', 'b => { b.click(); b.click(); }')
        expect(self.schedules).to_contain_text('Active')
        page.click('[data-action=pause]')
        expect(self.schedules).to_contain_text('Paused')
        expect(self.schedules.locator('[data-action=run]')).to_have_count(0)
        page.click('[data-action=resume]')
        page.click('[data-action=run]')
        expect(self.detail).to_contain_text('No telemetry')
        expect(self.detail.locator('dd').last).to_have_text('Unknown')
        page.click('#inspection-back')
        page.click('[data-action=history]')
        page.locator('#inspection-history button').last.click()
        expect(self.detail.locator('dd').last).to_have_text('0')
        expect(self.detail).to_contain_text('Stored records')
        expect(self.detail).not_to_contain_text('AI explanation')
        self.assertIn(ROOT + '/schedule/history/run', self.reads)
        self.assertEqual(self.posts, [ROOT + suffix for suffix in
                                      ['/preview', '', '/schedule/pause', '/schedule/resume', '/schedule/run']])
        self.assertTrue(self.panel.evaluate('p => p.scrollWidth <= p.clientWidth'))

    def test_scope_hourly_and_late_preview(self):
        page = self.page
        self.open('zh_CN')
        page.select_option('#inspection-scope', 'PIPELINE')
        page.fill('#inspection-pipeline', '42')
        page.select_option('#inspection-frequency', 'HOURLY')
        page.fill('#inspection-minute', '25')
        page.click('#inspection-preview')
        expect(page.locator('#inspection-plan')).to_contain_text('工作流 #42')
        self.assertEqual(self.previews, [dict(PLAN, scope='PIPELINE', pipelineId=42, frequency='HOURLY',
                                             minute=25, hour=None)])
        page.select_option('#inspection-frequency', 'WEEKDAYS')
        expect(page.locator('#inspection-confirm')).to_be_hidden()
        self.hold = True
        with page.expect_request(studio.ORIGIN + ROOT + '/preview'):
            page.click('#inspection-preview')
        page.fill('#inspection-pipeline', '99')
        with page.expect_response(studio.ORIGIN + ROOT + '/preview'):
            self.pending.pop().fulfill(json=dict(plan=self.previews[-1], previewId='old', next=NEXT))
        expect(page.locator('#inspection-preview')).to_be_enabled()
        expect(page.locator('#inspection-confirm')).to_be_hidden()
        self.assertEqual(self.previews[-1]['frequency'], 'WEEKDAYS')
        self.assertIsNone(self.schedule)

    def test_history_only_with_partial_summary_and_skipped_run(self):
        self.schedule = dict(id='schedule', plan=PLAN, revision=1, enabled=True, nextDue=NEXT[0])
        self.history = [dict(RUN, report=dict(REPORT, coverage='PARTIAL', observed=1, summary='METRIC_GAP')),
                        dict(RUN, id='skip', status='SKIPPED', report=None)]
        self.open('zh_CN', enabled=False)
        expect(self.panel.locator('#inspection-form')).to_have_count(0)
        expect(self.schedules.locator('button')).to_have_count(1)
        self.page.click('[data-action=history]')
        buttons = self.page.locator('#inspection-history button')
        buttons.first.click()
        for value in ['1 / 2', '部分观测数据', '部分指标缺失']:
            expect(self.detail).to_contain_text(value)
        buttons.last.click()
        expect(self.detail).to_contain_text('已跳过')
        expect(self.detail.locator('dd')).to_have_count(0)
        self.assertEqual(self.posts, [])

    def test_partial_flink_metrics_warn_once_with_or_without_model_summary(self):
        plan = dict(PLAN, scope='PIPELINE', pipelineId=42)
        self.schedule = dict(id='schedule', plan=plan, revision=1, enabled=True, nextDue=NEXT[0])
        report = dict(REPORT, source='FLINK', coverage='PARTIAL', total=1, observed=1)
        self.history = [dict(RUN, report=report), dict(RUN, id='gap', report=dict(report, summary='METRIC_GAP'))]
        self.open()
        self.page.click('[data-action=history]')
        buttons = self.page.locator('#inspection-history button')
        for button in (buttons.first, buttons.last):
            button.click()
            expect(button).to_have_attribute('aria-current', 'true')
            expect(self.detail.locator('.inspection-warning')).to_contain_text('Some metrics are missing')
            expect(self.detail.get_by_text('Some metrics are missing')).to_have_count(1)
            expect(self.detail).not_to_contain_text('Partial coverage')
            expect(self.detail.locator('dd').last).to_have_text('0')

    def test_report_explains_changed_target_instead_of_printing_an_error_code(self):
        plan = dict(PLAN, scope='PIPELINE', pipelineId=42)
        self.schedule = dict(id='schedule', plan=plan, revision=1, enabled=True, nextDue=NEXT[0])
        report = dict(REPORT, source='UNAVAILABLE', coverage='UNAVAILABLE', total=1, observed=0,
                      failures=None, rawState='UNKNOWN', reason='TARGET_CHANGED')
        self.history = [dict(RUN, report=report)]
        self.open('zh_CN')
        self.page.click('[data-action=history]')
        self.page.locator('#inspection-history button').first.click()
        expect(self.detail).to_contain_text('运行目标已变更')
        expect(self.detail).not_to_contain_text('TARGET_CHANGED')
        expect(self.detail).to_contain_text('0 / 1')

    def test_revoked_access_discards_review(self):
        self.denied = True
        self.open()
        self.page.click('#inspection-preview')
        self.page.click('#inspection-confirm')
        expect(self.page.locator('#inspection-status')).to_contain_text('Access denied')
        expect(self.page.locator('#inspection-confirm')).to_be_hidden()
        expect(self.panel).not_to_contain_text('private-message')
        self.errors[:] = [error for error in self.errors if 'status of 403 (Forbidden)' not in error]


if __name__ == '__main__':
    unittest.main(verbosity=2)

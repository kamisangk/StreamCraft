"""Offline deployment dialog tests. Run like test_studio.py."""
import json
import re
import time
import unittest
from urllib.parse import urlsplit

from playwright.sync_api import expect
import test_studio as studio

PLANS = '/api/deployment-plans'
HISTORY = '/api/deployments'
PLAN = '1d4180f0-7b32-4cbe-94b3-ebfb99b0654d'
REVISION = '0d65a325-307c-4a3d-99b3-9bf7749a0636'
ATTEMPT = 'a2f7edb4-0bed-42fe-8050-09b069a4a181'
JOB = 'abcd' * 8
REVIEW = dict(target='https://flink.test · 123abc', change='amount >= 200 <img src=x>',
              sourcePosition='Kafka · committed', outputPolicy='MySQL · insert')


def page_html(editor, enabled):
    html = studio.render_template('studio.html' if editor else 'ai.html')
    panel = (studio.RESOURCES / 'templates/fragments/deployments.html').read_text()
    panel = panel.replace('id="deployment-panel"', 'id="deployment-panel" data-header="X-CSRF-TOKEN" data-token="test"')
    if editor:
        panel = panel.replace('th:readonly="${editor}"', 'readonly')
    if not enabled:
        panel = re.sub(r'<(section|label|p|button) th:if=.*?</\1>', '', panel, flags=re.S)
    language = 'zh_CN' if editor else 'en_US'
    messages = dict(line.split('=', 1) for line in (studio.RESOURCES / f'messages_{language}.properties')
                    .read_bytes().decode('unicode_escape').splitlines()
                    if line.startswith(('deployment.', 'ai.pipelineId=', 'studio.runtime.parallelism=')))
    panel = re.sub(r'th:text="#\{([^}]+)\}">', lambda m: '>' + messages[m[1]], panel)
    html = html.replace('/*[[${streamCraftMessages}]]*/ {}', json.dumps(messages))
    return re.sub(r'<dialog th:replace=.*?</dialog>', lambda _: panel, html)


class DeploymentsTest(unittest.TestCase):
    setUpClass = classmethod(studio.StudioTest.setUpClass.__func__)
    tearDown = studio.StudioTest.tearDown

    def setUp(self):
        studio.StudioTest.setUp(self)
        self.page.set_default_timeout(4000)
        self.page.set_viewport_size(dict(width=375, height=780))
        self.history = []
        self.hold = self.lost = self.mismatch = False
        self.prior = None
        self.unverified = False
        self.mode = 'START'
        self.rollback = False
        self.confirmations = self.preparations = self.rechecks = 0
        self.plan = None
        self.pending = []

    def open(self, editor=False, enabled=True):
        url = studio.ORIGIN + ('/studio/42' if editor else '/ai')
        html = page_html(editor, enabled)
        self.page.route(url, lambda r: r.fulfill(content_type='text/html; charset=utf-8', body=html))
        self.page.goto(url)
        self.page.click('#deployment-open')
        if not editor:
            self.page.fill('#deployment-id', '42')

    def attempt(self, phase, reason, state):
        now = int(time.time() * 1000)
        events = self.history[0]['events'] if self.history else []
        events.append(dict(at=now, phase=phase, reason=reason, rawState=state))
        data = dict(self.plan, jobId=JOB, deploymentId=ATTEMPT, updatedAt=now, events=events,
                    phase=phase, reason=reason, rawState=state)
        if self.mode in ('ROLLBACK', 'RECOVER'):
            data['baseRevision'] += 1
        if self.mode != 'START':
            data.update(oldState='FINISHED', savepoint='file:///store/sp', triggerId='c' * 32)
        self.history = [data]
        return data

    def route(self, route):
        req = route.request
        url = urlsplit(req.url)
        if not url.path.startswith((PLANS, HISTORY)):
            return studio.StudioTest.route(self, route)
        if req.method == 'POST':
            self.assertEqual(req.headers['x-csrf-token'], 'test')
            self.assertEqual(req.headers['content-type'], 'application/json')
            body = req.post_data_json
            if url.path in (PLANS, PLANS + '/rollback'):
                self.assertEqual(url.path == PLANS + '/rollback', self.rollback)
                self.assertEqual(body, dict(pipelineId=42, baseRevision=self.revision, parallelism=1))
                self.preparations += 1
                self.plan = dict(body, planId=PLAN, planRevision=REVISION, priorJobId=self.prior,
                                 priorState='FINISHED' if self.prior else 'NONE',
                                 expiresAt=int(time.time() * 1000) + 300000, review=REVIEW)
                self.plan.update(mode=self.mode)
                if self.mode != 'START':
                    self.plan.update(priorState='FAILED' if self.mode == 'RECOVER' else 'RUNNING',
                                     fromThreshold='100', toThreshold='200', recoveryRevision=3)
                    if self.mode == 'RECOVER':
                        self.plan.update(savepoint='file:///store/sp')
                if self.hold:
                    return self.pending.append(route)
                return route.fulfill(json=self.plan)
            if url.path == f'{HISTORY}/{ATTEMPT}/recheck':
                self.assertEqual(body, {})
                self.rechecks += 1
                return route.fulfill(json=self.attempt('RUNNING', 'OBSERVED', 'RUNNING'))
            self.assertEqual(url.path, f'{PLANS}/{PLAN}/confirm')
            self.assertEqual(body, dict(planRevision=REVISION, idempotencyKey=PLAN))
            self.confirmations += 1
            if self.mode == 'REPLACE':
                return route.fulfill(status=202, json=self.attempt('RECOVERY_REQUIRED', 'STARTUP_FAILED', 'FAILED'))
            if self.lost:
                self.attempt('NEEDS_REVIEW', 'JOB_NOT_FOUND', None)
                return route.fulfill(status=202, body='')
            return route.fulfill(status=202, json=self.attempt('VERIFYING', 'ACKNOWLEDGED', 'INITIALIZING'))
        if url.path == HISTORY:
            self.assertEqual(url.query, 'pipelineId=42')
            return route.fulfill(json=self.history)
        self.assertEqual(url.path, f'{HISTORY}/{ATTEMPT}')
        data = self.attempt('RUNNING', 'OBSERVED' if self.mode == 'START' or self.unverified else 'RESTORED', 'RUNNING')
        return route.fulfill(json=dict(data, jobId='e' * 32) if self.mismatch else data)

    def test_once_and_verified_history_across_both_pages(self):
        page = self.page
        self.open()
        page.click('#deployment-prepare')
        summary = page.locator('#deployment-summary')
        for value in ['#42 · v4', REVISION, 'First launch', 'Production · Parallelism 1', *REVIEW.values()]:
            expect(summary).to_contain_text(value)
        expect(summary.locator('img')).to_have_count(0)
        self.assertTrue(page.eval_on_selector('#deployment-panel', 'p => p.scrollWidth <= p.clientWidth'))
        page.eval_on_selector('#deployment-confirm', 'b => { b.click(); b.click(); }')
        results = page.locator('#deployment-list')
        expect(results).to_contain_text('Startup is unverified')
        expect(results).not_to_contain_text('Startup verified')
        expect(results.locator('summary')).to_contain_text('Startup verified')
        expect(results.locator('li')).to_have_count(2)
        expect(results).to_contain_text(JOB)
        self.open(editor=True, enabled=False)
        expect(page.locator('#deployment-prepare')).to_have_count(0)
        expect(page.locator('#deployment-confirm')).to_have_count(0)
        expect(results.locator('summary')).to_contain_text('启动已验证')
        expect(results.locator('li')).to_have_count(2)
        self.assertEqual(self.confirmations, 1)
        self.assertEqual(self.saved, [])

    def test_lost_reply_and_read_only_recheck(self):
        self.lost = True
        self.prior = 'd' * 32
        self.open(editor=True)
        page = self.page
        page.click('#deployment-prepare')
        expect(page.locator('#deployment-summary')).to_contain_text(self.prior + ' · FINISHED')
        page.click('#deployment-confirm')
        results = page.locator('#deployment-list')
        expect(results).to_contain_text('需人工核查')
        expect(results).to_contain_text('请勿重复提交')
        expect(results).to_contain_text('Flink 未找到作业')
        results.locator('button').click()
        expect(results.locator('summary')).to_contain_text('启动已验证')
        self.assertEqual((self.rechecks, self.confirmations), (1, 1))

    def test_failed_replacement_and_separately_confirmed_recovery(self):
        self.prior = 'd' * 32
        self.mode = 'REPLACE'
        self.open()
        page = self.page
        page.click('#deployment-prepare')
        review = page.locator('#deployment-review')
        for value in ['100 → 200', self.prior + ' · RUNNING', 'downtime', 'Previous output will remain']:
            expect(review).to_contain_text(value)
        self.assertEqual(self.confirmations, 0)
        page.click('#deployment-confirm')
        results = page.locator('#deployment-list')
        for value in ['Recovery required', 'file:///store/sp', 'c' * 32, 'FINISHED']:
            expect(results).to_contain_text(value)
        self.mode = 'RECOVER'
        self.rollback = True
        page.click('#deployment-rollback')
        for value in ['Copy v3 into new revision v5', 'file:///store/sp', 'Confirm recovery']:
            expect(review).to_contain_text(value)
        self.assertEqual(self.confirmations, 1)
        page.click('#deployment-confirm')
        expect(results.locator('summary')).to_contain_text('v5 · Startup verified')
        self.assertEqual(self.confirmations, 2)

    def test_running_without_restore_evidence_is_unconfirmed(self):
        self.prior = 'd' * 32
        self.rollback = self.unverified = True
        self.mode = 'ROLLBACK'
        self.open()
        self.page.click('#deployment-rollback')
        self.page.click('#deployment-confirm')
        expect(self.page.locator('#deployment-progress')).to_contain_text('Do not submit again')
        expect(self.page.locator('#deployment-list')).not_to_contain_text('Startup verified')
        self.assertEqual(self.confirmations, 1)

    def test_studio_rollback_requires_matching_review_and_confirmation(self):
        self.prior = 'd' * 32
        self.rollback = True
        self.mode = 'REPLACE'
        self.open(editor=True)
        page = self.page
        page.click('#deployment-rollback')
        expect(page.locator('#deployment-status')).to_contain_text('过期')
        expect(page.locator('#deployment-confirm')).to_be_hidden()
        self.mode = 'ROLLBACK'
        page.click('#deployment-rollback')
        review = page.locator('#deployment-review')
        for value in ['将 v3 复制为新版本 v5', '确认停止并回滚', '已有输出不会撤销']:
            expect(review).to_contain_text(value)
        self.assertTrue(page.eval_on_selector('#deployment-panel', 'p => p.scrollWidth <= p.clientWidth'))
        self.assertEqual(self.confirmations, 0)
        page.click('#deployment-confirm')
        expect(page.locator('#deployment-list summary')).to_contain_text('v5 · 启动已验证')
        self.assertEqual(self.confirmations, 1)
        self.assertEqual(self.saved, [])

    def test_mismatched_job_id_cannot_verify_startup(self):
        self.mismatch = True
        self.open()
        self.page.click('#deployment-prepare')
        self.page.click('#deployment-confirm')
        expect(self.page.locator('#deployment-progress')).to_contain_text('Do not submit again')
        expect(self.page.locator('#deployment-list')).not_to_contain_text('Startup verified')
        self.assertEqual(self.confirmations, 1)

    def test_expired_or_forbidden_plan_is_discarded(self):
        page = self.page
        self.open()
        page.click('#deployment-prepare')
        expect(page.locator('#deployment-confirm')).to_be_visible()
        page.evaluate('window.originalNow = Date.now; Date.now = () => Number.MAX_SAFE_INTEGER')
        page.click('#deployment-confirm')
        expect(page.locator('#deployment-status')).to_contain_text('expired')
        expect(page.locator('#deployment-review')).to_be_hidden()
        page.evaluate('Date.now = window.originalNow')
        page.route(studio.ORIGIN + PLANS + '/' + PLAN + '/confirm', lambda r: r.fulfill(
            status=403, json=dict(code='FORBIDDEN', message='private-value', traceId=REVISION)))
        page.click('#deployment-prepare')
        page.click('#deployment-confirm')
        expect(page.locator('#deployment-status')).to_contain_text('Access denied')
        # Chromium reports the deliberately denied request as a console error.
        self.errors[:] = [error for error in self.errors if 'status of 403 (Forbidden)' not in error]
        expect(page.locator('#deployment-panel')).not_to_contain_text('private-value')
        expect(page.locator('#deployment-review')).to_be_hidden()
        self.assertEqual(self.confirmations, 0)

    def test_parameter_changes_and_late_reply_after_switch(self):
        self.open()
        page = self.page
        page.click('#deployment-prepare')
        expect(page.locator('#deployment-confirm')).to_be_visible()
        page.fill('#deployment-parallelism', '2')
        expect(page.locator('#deployment-confirm')).to_be_hidden()
        page.fill('#deployment-parallelism', '1')
        self.hold = True
        with page.expect_request(studio.ORIGIN + PLANS):
            page.click('#deployment-prepare')
        page.fill('#deployment-id', '99')
        with page.expect_response(studio.ORIGIN + PLANS):
            self.pending.pop().fulfill(json=self.plan)
        expect(page.locator('#deployment-review')).to_be_hidden()
        self.assertEqual(self.confirmations, 0)

    def test_editor_change_or_stale_saved_revision_invalidates_review(self):
        self.open(editor=True)
        page = self.page
        page.click('#deployment-prepare')
        expect(page.locator('#deployment-confirm')).to_be_visible()
        self.revision += 1
        page.evaluate('refreshEditorVersions()')
        expect(page.locator('#deployment-review')).to_be_hidden()
        expect(page.locator('#deployment-prepare')).to_be_disabled()
        self.revision -= 1
        page.evaluate('refreshEditorVersions()')
        page.click('#deployment-prepare')
        expect(page.locator('#deployment-confirm')).to_be_visible()
        page.evaluate('state.currentPipelineId = 42; markDirty()')
        expect(page.locator('#deployment-panel')).to_be_visible()
        expect(page.locator('#deployment-review')).to_be_hidden()
        expect(page.locator('#deployment-prepare')).to_be_disabled()
        self.assertEqual(self.confirmations, 0)
        self.assertEqual(self.saved, [])


if __name__ == '__main__':
    unittest.main(verbosity=2)

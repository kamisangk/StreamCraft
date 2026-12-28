"""Offline runtime target tests. Run like test_studio.py with Playwright Chromium installed."""
import unittest
from urllib.parse import urlsplit

from playwright.sync_api import expect, sync_playwright

from test_studio import ORIGIN, render_template

API = '/api/runtime-target'
SAVE = API + '/standalone'
TEST = SAVE + '/test'
URL = 'https://example.com/flink'


class RuntimeTargetTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        playwright = sync_playwright().start()
        cls.addClassCleanup(playwright.stop)
        cls.browser = playwright.chromium.launch()
        cls.addClassCleanup(cls.browser.close)

    def setUp(self):
        self.page = self.browser.new_page()
        self.addCleanup(self.page.close)
        self.errors = []
        self.requests = []
        self.target = dict(configured=True, type='FLINK_STANDALONE', jobManagerUrl=URL,
                           authType='BASIC', username='alice', credentialsConfigured=True,
                           status='CONNECTED', totalSlots=4, availableSlots=3)
        self.failure = None
        self.page.on('pageerror', lambda error: self.errors.append(str(error)))
        self.page.route('**/*', self.route)
        self.page.goto(ORIGIN + '/runtime-target')
        self.auth = self.page.locator('#target-auth-type')
        self.message = self.page.locator('#message-box')
        expect(self.auth).to_have_value('BASIC')

    def tearDown(self):
        self.assertEqual(self.errors, [])

    def route(self, route):
        request = route.request
        path = urlsplit(request.url).path
        if path == '/runtime-target':
            html = render_template('runtime-target.html').replace('/*[[${_csrf.token}]]*/ ""', '"test"')
            return route.fulfill(content_type='text/html; charset=utf-8', body=html)
        if path == API:
            return route.fulfill(json=self.target)
        if path in (SAVE, TEST):
            data = request.post_data_json
            self.requests.append((request.method, path, request.headers.get('x-csrf-token'), data))
            if self.failure:
                return route.fulfill(status=400, json={'message': self.failure})
            return route.fulfill(json=dict(self.target, authType=data['authType'], username=data['username'],
                                           headerNames=[h['name'] for h in data['headers']], totalSlots=8))
        if urlsplit(request.url).hostname == 'cdn.tailwindcss.com':
            return route.fulfill(content_type='application/javascript', body='window.tailwind = {}')
        return route.fulfill(status=204)

    def submit(self, action, tone='success'):
        self.page.locator(f'#{action}-runtime-target').click()
        expect(self.message).to_be_visible()
        expect(self.message).to_have_attribute('data-tone', tone)

    def test_saved_credentials_match_endpoint_and_identity(self):
        password = self.page.locator('#target-password')
        expect(password).to_have_value('')
        self.submit('test')
        payload = dict(jobManagerUrl=URL, authType='BASIC', username='alice', password='', token='', headers=[])
        self.assertEqual(self.requests, [('POST', TEST, 'test', payload)])
        address = self.page.locator('#target-job-manager-url')
        address.fill(URL + '/other')
        self.page.locator('#test-runtime-target').click()
        expect(password).to_be_focused()
        self.assertEqual(len(self.requests), 1)
        address.fill(URL)
        password.fill('new password')
        self.page.locator('#target-username').fill('bob')
        expect(password).to_have_value('')
        self.page.locator('#save-runtime-target').click()
        expect(password).to_be_focused()
        self.assertEqual(len(self.requests), 1)
        self.auth.select_option('BEARER')
        token = self.page.locator('#target-token')
        token.fill('new token')
        address.fill(URL + '/other')
        expect(token).to_have_value('')
        self.page.locator('#test-runtime-target').click()
        expect(token).to_be_focused()
        self.assertEqual(len(self.requests), 1)
        token.fill('replacement')
        self.submit('test')
        self.assertEqual(self.requests[-1][-1]['token'], 'replacement')
        self.auth.select_option('NONE')
        self.submit('save')
        self.assertEqual(self.requests[-1], ('PUT', SAVE, 'test', dict(
            payload, jobManagerUrl=URL + '/other', authType='NONE', username='')))

    def test_headers_and_unsaved_connection_test(self):
        page = self.page
        self.auth.select_option('API_KEY')
        names = page.locator('.header-name')
        values = page.locator('.header-value')
        expect(names).to_have_count(1)
        expect(page.locator('#add-header')).to_be_hidden()
        values.fill('key')
        self.submit('test')
        self.assertEqual(self.requests[-1][-1]['headers'], [dict(name='X-API-Key', value='key')])
        self.auth.select_option('CUSTOM_HEADERS')
        expect(values).to_have_value('')
        names.fill('X-Tenant')
        values.fill('tenant')
        page.locator('#add-header').click()
        names.last.fill('X-Key')
        values.last.fill('secret')
        self.failure = 'Flink rejected the credentials.'
        self.submit('test', 'error')
        expect(self.message).to_have_text(self.failure)
        self.failure = None
        self.submit('test')
        expect(values.last).to_have_value('secret')
        expect(page.locator('#summary-total-slots')).to_contain_text('4')
        self.submit('save')
        payload = dict(jobManagerUrl=URL, authType='CUSTOM_HEADERS', username='', password='', token='',
                       headers=[dict(name='X-Tenant', value='tenant'), dict(name='X-Key', value='secret')])
        self.assertEqual(self.requests[-2:], [('POST', TEST, 'test', payload), ('PUT', SAVE, 'test', payload)])
        expect(page.locator('#summary-total-slots')).to_contain_text('8')
        expect(values.first).to_have_value('')
        expect(values.last).to_have_value('')
        page.locator('.remove-header').first.click()
        self.submit('test')
        self.assertEqual(self.requests[-1][-1]['headers'], [dict(name='X-Key', value='')])
        values.fill('another key')
        names.fill('X-Other')
        expect(values).to_have_value('')
        self.page.locator('#test-runtime-target').click()
        expect(values).to_be_focused()


if __name__ == '__main__':
    unittest.main()

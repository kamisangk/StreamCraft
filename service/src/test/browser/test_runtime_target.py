"""Offline runtime target tests. Run like test_studio.py with Playwright Chromium installed."""
import unittest
from base64 import b64decode, b64encode
from urllib.parse import urlsplit

from playwright.sync_api import expect, sync_playwright

from test_studio import ORIGIN, render_template

API = '/api/runtime-target'
SAVE = API + '/standalone'
TEST = SAVE + '/test'
URL = 'https://example.com/flink'
TOKEN_URL = 'https://auth.example.com/oauth/token'
DEFAULTS = dict(jobManagerUrl=URL, authType='NONE', username='', password='', token='', headers=[],
                tokenUrl='', clientId='', clientSecret='', scope='', customCa=False, trustStore='',
                trustStorePassword='', mtls=False, keyStore='', keyStorePassword='')


def upload(name, data):
    return dict(name=name, mimeType='application/octet-stream', buffer=data)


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
            public_fields = ('jobManagerUrl', 'authType', 'username', 'clientId', 'scope', 'tokenUrl', 'customCa', 'mtls')
            result = dict(self.target, headerNames=[h['name'] for h in data['headers']], totalSlots=8,
                          credentialsConfigured=data['authType'] != 'NONE')
            result.update({field: data[field] for field in public_fields})
            if path == SAVE:
                self.target = result
            return route.fulfill(json=result)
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
        payload = dict(DEFAULTS, authType='BASIC', username='alice')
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

    def test_oauth_requires_a_secret_for_each_identity_and_endpoint(self):
        self.auth.select_option('OAUTH2')
        secret = self.page.locator('#target-client-secret')
        token_url = self.page.locator('#target-token-url')
        client_id = self.page.locator('#target-client-id')
        scope = self.page.locator('#target-scope')
        address = self.page.locator('#target-job-manager-url')
        token_url.fill(TOKEN_URL)
        client_id.fill('streamcraft')
        scope.fill('jobs:read jobs:write')
        self.page.locator('#test-runtime-target').click()
        expect(secret).to_be_focused()
        secret.fill('a client secret')
        self.submit('test')
        expect(secret).to_have_value('a client secret')
        self.submit('save')
        payload = dict(DEFAULTS, authType='OAUTH2', tokenUrl=TOKEN_URL, clientId='streamcraft',
                       clientSecret='a client secret', scope='jobs:read jobs:write')
        self.assertEqual(self.requests, [('POST', TEST, 'test', payload), ('PUT', SAVE, 'test', payload)])
        expect(secret).to_have_value('')
        self.submit('test')
        self.assertEqual(self.requests[-1][-1], dict(payload, clientSecret=''))
        for field, value in [(address, URL + '/other'), (token_url, TOKEN_URL + '/other'),
                             (client_id, 'different'), (scope, '')]:
            with self.subTest(value=value):
                saved = field.input_value()
                secret.fill('new secret')
                field.fill(value)
                expect(secret).to_have_value('')
                self.page.locator('#save-runtime-target').click()
                expect(secret).to_be_focused()
                self.assertEqual(len(self.requests), 3)
                field.fill(saved)
        self.submit('test')
        secret.fill('unsaved')
        self.auth.select_option('NONE')
        expect(secret).to_have_value('')
        self.submit('test')
        self.assertEqual(self.requests[-1][-1], DEFAULTS)

    def test_reload_and_retry_oauth_with_saved_tls(self):
        self.target.update(authType='OAUTH2', username=None, tokenUrl=TOKEN_URL, clientId='client',
                           scope=None, customCa=True, mtls=True)
        self.page.locator('#reload-runtime-target').click()
        expect(self.auth).to_have_value('OAUTH2')
        expect(self.page.locator('#target-token-url')).to_have_value(TOKEN_URL)
        expect(self.page.locator('#target-client-id')).to_have_value('client')
        expect(self.page.locator('#target-scope')).to_have_value('')
        self.submit('test')
        payload = dict(DEFAULTS, authType='OAUTH2', tokenUrl=TOKEN_URL, clientId='client', customCa=True, mtls=True)
        self.assertEqual(self.requests[-1][-1], payload)
        secret = self.page.locator('#target-client-secret')
        secret.fill('replacement')
        key = self.page.locator('#target-key-store')
        key.set_input_files(upload('client.jks', b'client certificate'))
        password = self.page.locator('#target-key-store-password')
        password.fill('passphrase')
        self.failure = 'Connection failed.'
        self.submit('save', 'error')
        expect(self.message).to_have_text(self.failure)
        expect(secret).to_have_value('replacement')
        expect(password).to_have_value('passphrase')
        self.failure = None
        self.submit('save')
        replacement = dict(payload, clientSecret='replacement', keyStorePassword='passphrase',
                           keyStore=b64encode(b'client certificate').decode())
        self.assertEqual(self.requests[-2:], [('PUT', SAVE, 'test', replacement)] * 2)
        for field in (secret, key, password):
            expect(field).to_have_value('')

    def test_oauth_http_only_on_loopback(self):
        self.auth.select_option('OAUTH2')
        address = self.page.locator('#target-job-manager-url')
        token_url = self.page.locator('#target-token-url')
        secret = self.page.locator('#target-client-secret')
        self.page.locator('#target-client-id').fill('client')
        token_url.fill('http://localhost.example.org/token')
        secret.fill('secret')
        self.page.locator('#test-runtime-target').click()
        expect(token_url).to_be_focused()
        token_url.fill(TOKEN_URL)
        address.fill('http://example.org/flink')
        secret.fill('secret')
        self.page.locator('#save-runtime-target').click()
        expect(address).to_be_focused()
        self.assertEqual(self.requests, [])
        self.auth.select_option('NONE')
        self.submit('test')
        self.auth.select_option('OAUTH2')
        self.page.locator('#target-client-id').fill('client')
        for host in ('localhost', '127.0.0.1', '[::1]'):
            address.fill(f'http://{host}:8081/flink')
            token_url.fill(f'http://{host}:9090/token')
            secret.fill('secret')
            self.submit('test')
            self.assertEqual(self.requests[-1][-1]['scope'], '')

    def test_tls_upload_reuse_replace_and_remove(self):
        ca = self.page.locator('#target-custom-ca')
        mtls = self.page.locator('#target-mtls')
        trust = self.page.locator('#target-trust-store')
        key = self.page.locator('#target-key-store')
        trust_password = self.page.locator('#target-trust-store-password')
        key_password = self.page.locator('#target-key-store-password')
        ca.check()
        mtls.check()
        trust.set_input_files(upload('ca.pem', b'certificate'))
        key.set_input_files(upload('client.p12', bytes(range(256))))
        self.page.locator('#test-runtime-target').click()
        expect(key_password).to_be_focused()
        key_password.fill('key password')
        self.auth.select_option('NONE')
        self.submit('test')
        self.submit('save')
        payload = dict(DEFAULTS, customCa=True, mtls=True, trustStore=b64encode(b'certificate').decode(),
                       keyStore=b64encode(bytes(range(256))).decode(), keyStorePassword='key password')
        self.assertEqual(self.requests, [('POST', TEST, 'test', payload), ('PUT', SAVE, 'test', payload)])
        self.page.locator('#reload-runtime-target').click()
        expect(self.page.locator('#runtime-target-form')).to_have_attribute('aria-busy', 'false')
        for selector in ('#target-trust-store-note', '#target-key-store-note'):
            expect(self.page.locator(selector)).to_be_visible()
        for field in (trust, key, trust_password, key_password):
            expect(field).to_have_value('')
        self.submit('test')
        self.assertEqual(self.requests[-1][-1], dict(DEFAULTS, customCa=True, mtls=True))
        trust_password.fill('previous password')
        trust.set_input_files(upload('new.jks', b'new truststore'))
        expect(trust_password).to_have_value('')
        self.page.locator('#save-runtime-target').click()
        expect(trust_password).to_be_focused()
        trust_password.fill('replacement password')
        key.set_input_files(upload('new.pfx', b'new keystore'))
        self.page.locator('#test-runtime-target').click()
        expect(key_password).to_be_focused()
        key_password.fill('new key password')
        ca.uncheck()
        expect(trust_password).to_have_value('')
        expect(trust).to_have_value('')
        self.submit('test')
        self.assertEqual(self.requests[-1][-1], dict(DEFAULTS, mtls=True, keyStore=b64encode(b'new keystore').decode(),
                                                   keyStorePassword='new key password'))
        mtls.uncheck()
        self.submit('save')
        self.assertEqual(self.requests[-1][-1], DEFAULTS)

    def test_tls_files_match_endpoint_and_size_limit(self):
        address = self.page.locator('#target-job-manager-url')
        self.auth.select_option('NONE')
        self.page.locator('#target-custom-ca').check()
        file = self.page.locator('#target-trust-store')
        password = self.page.locator('#target-trust-store-password')
        for size in (0, 1024 * 1024 + 1):
            file.set_input_files(upload('ca.der', bytes(size)))
            self.page.locator('#test-runtime-target').click()
            expect(file).to_be_focused()
            self.assertEqual(self.requests, [])
        file.set_input_files(upload('ca.der', bytes(1024 * 1024)))
        self.submit('save')
        self.assertEqual(len(b64decode(self.requests[-1][-1]['trustStore'])), 1024 * 1024)
        file.set_input_files(upload('cert.jks', b'cert'))
        password.fill('unsaved')
        address.fill(URL + '/new')
        expect(file).to_have_value('')
        expect(password).to_have_value('')
        self.page.locator('#save-runtime-target').click()
        expect(file).to_be_focused()
        self.assertEqual(len(self.requests), 1)
        address.fill('http://example.org/flink')
        expect(self.page.locator('#target-tls')).to_be_hidden()
        self.submit('test')
        self.assertEqual(self.requests[-1][-1], dict(DEFAULTS, jobManagerUrl='http://example.org/flink'))
        address.fill(URL)
        self.submit('test')
        self.assertEqual(self.requests[-1][-1], dict(DEFAULTS, customCa=True))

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
        payload = dict(DEFAULTS, authType='CUSTOM_HEADERS',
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

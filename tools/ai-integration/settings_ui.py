"""Offline Playwright checks for the settings template. All requests are intercepted."""
from pathlib import Path
import re

from playwright.sync_api import expect, sync_playwright

RESOURCES = Path(__file__).resolve().parents[2] / 'service/src/main/resources'


def fixture(locale):
    # Supply only the message attributes and CSRF token used by the client.
    messages = {}
    for line in (RESOURCES / f'messages_{locale}.properties').read_text().splitlines():
        if line.startswith('settings.ai.'):
            name, text = line.split('=', 1)
            messages[name] = text.encode('ascii').decode('unicode_escape') if locale == 'zh_CN' else text
    html = (RESOURCES / 'templates/settings.html').read_text()
    html = re.sub('th:data-([a-z]+)="#{(settings.ai.[a-z]+)}"',
                  lambda m: f'data-{m[1]}="{messages[m[2]]}"', html)
    html = html.replace('th:src="@{/js/settings-ai.js}"', 'src="/js/settings-ai.js"')
    html = html.replace("/*[[${_csrf.token}]]*/ ''", "'test-token'")
    return html.replace('</head>', '<style>* {box-sizing:border-box}</style></head>'), messages


def check(browser, locale, width):
    html, messages = fixture(locale)
    page = browser.new_page(viewport={'width': width, 'height': 740})
    errors = []
    page.on('pageerror', lambda error: errors.append(str(error)))
    page.set_default_timeout(3000)
    calls = []
    state = dict(revision=0, enabled=False, draftsEnabled=False, deploymentsEnabled=False,
                 inspectionsEnabled=False, modelEnabled=False, baseUrl='', modelName='',
                 timeoutMs=3000, apiKeyConfigured=False)

    def intercept(route):
        req = route.request
        if req.url == 'https://console.test/settings':
            return route.fulfill(content_type='text/html; charset=utf-8', body=html)
        if req.url == 'https://console.test/js/settings-ai.js':
            return route.fulfill(path=RESOURCES / 'static/js/settings-ai.js')
        if req.url == 'https://console.test/api/settings/password':
            assert req.method == 'POST' and req.headers['x-csrf-token'] == 'test-token'
            if req.post_data_json['newPassword'] != req.post_data_json['confirmPassword']:
                return route.fulfill(status=400, json={'message': 'New password confirmation does not match.'})
            return route.fulfill(json={})
        if not req.url.startswith('https://console.test/api/settings/ai'):
            return route.abort()
        if req.method == 'GET':
            if not calls:
                calls.append(None)
                return route.fulfill(status=503, body='unavailable')
            return route.fulfill(json=state)
        calls.append(req)
        if req.method == 'POST':
            return route.fulfill(json={'status': 'OK'})
        if req.post_data_json['revision'] != state['revision']:
            return route.fulfill(status=409, json={'code': 'CONFLICT'})
        state.update({k: v for k, v in req.post_data_json.items() if k in state})
        state['revision'] += 1
        state['apiKeyConfigured'] = not req.post_data_json['clearApiKey']
        return route.fulfill(json=state)

    page.route('**/*', intercept)
    page.goto('https://console.test/settings')
    expect(page.locator('#currentPassword')).to_be_visible()
    password = page.locator('#settings-password-panel')
    fields = password.locator('input')
    expect(fields).to_have_count(3)
    boxes = [field.bounding_box() for field in fields.all()]
    assert all(a['x'] == b['x'] and a['y'] + a['height'] < b['y'] for a, b in zip(boxes, boxes[1:]))
    assert password.evaluate('p => p.scrollWidth <= p.clientWidth')
    expect(password.locator('aside')).to_have_count(0)
    assert boxes[0]['width'] > password.bounding_box()['width'] * 0.6
    for field in fields.all():
        field.fill(field.get_attribute('name'))
        toggle = password.locator(f'button[aria-controls="{field.get_attribute("id")}"]')
        toggle.press('Space')
        expect(field).to_have_attribute('type', 'text')
        expect(toggle).to_have_attribute('aria-pressed', 'true')
        expect(password.locator('input[type=password]')).to_have_count(2)
        toggle.click()
    submit = page.locator('#settings-password-submit')
    feedback = page.locator('#settings-password-message')
    submit.click()
    expect(feedback).to_have_attribute('data-tone', 'error')
    page.locator('#newPassword').fill('newPassword2')
    page.locator('#confirmPassword').fill('newPassword2')
    expect(feedback).to_be_hidden()
    page.locator('#newPassword-toggle').click()
    submit.click()
    expect(feedback).to_have_attribute('data-tone', 'success')
    for field in fields.all():
        expect(field).to_have_value('')
        expect(field).to_have_attribute('type', 'password')
    page.locator('#currentPassword-toggle').click()
    page.locator('a[href="#settings-ai-panel"]').click()
    expect(page.locator('#currentPassword')).to_have_attribute('type', 'password')
    feedback = page.locator('#ai-feedback')
    expect(feedback).to_have_text(messages['settings.ai.unavailable'])
    page.locator('#ai-reload').click()
    panel = page.locator('#settings-ai-panel')
    expect(panel.locator("fieldset")).to_be_visible()
    expect(panel.locator('fieldset')).to_be_enabled()
    assert panel.evaluate('p => p.scrollWidth <= p.clientWidth')
    expect(panel.get_by_role("switch")).to_have_count(5)
    for toggle in panel.get_by_role('switch').all():
        toggle.check()
    key = panel.locator('#ai-apiKey')
    save = panel.locator('[type=submit]')
    panel.locator('#ai-modelName').fill('fixture')
    url = panel.locator('#ai-baseUrl')
    url.fill('http://example.org')
    save.click()
    assert url.evaluate('e => !e.validity.valid')
    url.fill('http://127.0.0.1:1111/v1')
    key.fill('dummy')
    page.locator('#ai-test').click()
    expect(feedback).to_have_text(messages['settings.ai.tested'])
    assert calls[-1].url.endswith('/ai/test') and state['revision'] == 0
    save.click()
    expect(feedback).to_have_text(messages['settings.ai.saved'])
    expect(key).to_have_value('')
    assert state['enabled'] and state['apiKeyConfigured'] and state['modelEnabled']
    assert all(r.headers['x-csrf-token'] == 'test-token' for r in calls[1:])
    url.fill('https://other.example/v1')
    save.click()
    assert key.evaluate('e => !e.validity.valid') and state['revision'] == 1
    panel.locator('[name=clearApiKey]').check()
    expect(panel.locator('[name=modelEnabled]')).not_to_be_checked()
    expect(page.locator('#ai-test')).to_be_disabled()
    save.click()
    expect(feedback).to_have_text(messages['settings.ai.saved'])
    assert not state['apiKeyConfigured'] and calls[-1].post_data_json['apiKey'] == ''
    state['revision'] += 1
    save.click()
    expect(feedback).to_have_text(messages['settings.ai.conflict'])
    expect(save).to_be_disabled()
    page.locator('#ai-reload').click()
    expect(save).to_be_enabled()
    page.locator('a[href="#settings-password-panel"]').click()
    expect(page.locator('#currentPassword')).to_be_visible()
    assert not errors, errors
    page.close()


if __name__ == '__main__':
    with sync_playwright() as pw:
        chromium = pw.chromium.launch()
        check(chromium, 'en_US', 1280)
        check(chromium, 'zh_CN', 360)
        chromium.close()
        print('Settings UI passed')

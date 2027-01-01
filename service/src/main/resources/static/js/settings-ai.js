(() => {
    const form = document.querySelector('[data-settings-ai-form]');
    const labels = form.dataset;
    const fields = form.elements;
    const editor = form.querySelector('fieldset');
    const feedback = document.getElementById('ai-feedback');
    const reload = document.getElementById('ai-reload');
    const keyState = document.getElementById('ai-key-state');
    const switches = ['enabled', 'draftsEnabled', 'deploymentsEnabled', 'inspectionsEnabled', 'modelEnabled'];
    const endpoint = '/api/settings/ai';
    let saved;

    function show(text, tone = '') {
        feedback.hidden = !text;
        feedback.dataset.tone = tone;
        feedback.textContent = text || '';
        if (tone && !editor.hidden) feedback.scrollIntoView({block: 'nearest'});
    }

    function addressChanged() {
        return saved.apiKeyConfigured && fields.baseUrl.value.trim() !== saved.baseUrl;
    }

    function updateKey() {
        fields.apiKey.disabled = fields.clearApiKey.checked;
        fields.modelEnabled.disabled = fields.clearApiKey.checked;
        document.getElementById('ai-test').disabled = fields.clearApiKey.checked;
        if (fields.clearApiKey.checked) {
            fields.apiKey.value = '';
            fields.modelEnabled.checked = false;
            keyState.textContent = labels.clearing;
            return;
        }
        keyState.textContent = addressChanged() ? labels.changed :
            (saved.apiKeyUnreadable ? labels.unreadable : saved.apiKeyConfigured ? labels.configured : labels.empty);
    }

    function populate(data) {
        if (!Number.isSafeInteger(data.revision) || !Number.isInteger(data.timeoutMs) ||
            typeof data.apiKeyConfigured !== 'boolean' || switches.some(name => typeof data[name] !== 'boolean')) {
            throw new Error();
        }
        saved = {revision: data.revision, baseUrl: data.baseUrl || '', apiKeyConfigured: data.apiKeyConfigured, apiKeyUnreadable: data.apiKeyUnreadable};
        for (const name of switches) fields[name].checked = data[name];
        fields.baseUrl.value = saved.baseUrl;
        fields.modelName.value = data.modelName || '';
        fields.timeoutMs.value = data.timeoutMs;
        fields.apiKey.value = '';
        fields.clearApiKey.checked = false;
        fields.clearApiKey.parentElement.hidden = !saved.apiKeyConfigured;
        updateKey();
        editor.hidden = false;
    }

    function validUrl(value) {
        try {
            const url = new URL(value);
            return !url.username && !url.password && !/[?#]/.test(value) &&
                (url.protocol === 'https:' || (url.protocol === 'http:' && url.hostname === '127.0.0.1'));
        } catch {
            return false;
        }
    }

    function payload(testing) {
        const baseUrl = fields.baseUrl.value.trim();
        const modelName = fields.modelName.value.trim();
        const clearApiKey = fields.clearApiKey.checked;
        const apiKey = clearApiKey ? '' : fields.apiKey.value;
        const needsModel = testing || fields.modelEnabled.checked;
        fields.baseUrl.setCustomValidity((baseUrl || needsModel) && !validUrl(baseUrl) ? labels.address : '');
        fields.modelName.setCustomValidity(needsModel && !modelName ? labels.invalid : '');
        const missingKey = !apiKey.trim() && (!saved.apiKeyConfigured || saved.apiKeyUnreadable);
        fields.apiKey.setCustomValidity(addressChanged() && !clearApiKey && !apiKey.trim() ? labels.changed :
            needsModel && missingKey ? labels.invalid : '');
        if (!form.reportValidity()) return null;
        const result = {revision: saved.revision, baseUrl, modelName, timeoutMs: fields.timeoutMs.valueAsNumber,
            apiKey, clearApiKey};
        for (const name of switches) result[name] = fields[name].checked;
        return result;
    }

    async function request(method) {
        const loading = method === 'GET';
        const testing = method === 'POST';
        if (form.getAttribute('aria-busy') === 'true' || (!loading && editor.disabled)) return;
        const body = loading ? null : payload(testing);
        if (!loading && !body) return;
        form.setAttribute('aria-busy', 'true');
        editor.disabled = true;
        reload.hidden = true;
        show(loading ? labels.loading : testing ? labels.testing : labels.saving);
        try {
            const headers = {Accept: 'application/json'};
            if (!loading) {
                headers['Content-Type'] = 'application/json';
                headers[settingsCsrfHeader] = settingsCsrfToken;
            }
            const response = await fetch(testing ? endpoint + '/test' : endpoint, {
                method, headers, body: body && JSON.stringify(body), redirect: 'error', cache: 'no-store'
            });
            if (response.status === 403) return show(labels.forbidden, 'error');
            if (response.status === 409) {
                reload.hidden = false;
                return show(labels.conflict, 'error');
            }
            if (!response.headers.get('Content-Type')?.includes('application/json')) throw new Error();
            const data = await response.json();
            if (!response.ok) {
                if (data.code === 'INVALID_SETTINGS') return show(labels.invalid, 'error');
                if (data.code === 'TEST_FAILED') return show(labels.failed, 'error');
                throw new Error();
            }
            if (testing) {
                if (data.status !== 'OK') throw new Error();
                show(labels.tested, 'success');
            } else {
                populate(data);
                show(loading ? '' : labels.saved, 'success');
            }
        } catch {
            show(labels.unavailable, 'error');
        } finally {
            if (loading && !feedback.hidden) reload.hidden = false;
            editor.disabled = !reload.hidden;
            form.setAttribute('aria-busy', 'false');
        }
    }

    form.addEventListener('input', () => {
        show('');
        updateKey();
    });
    form.noValidate = true;
    form.addEventListener('submit', event => {
        event.preventDefault();
        request('PUT');
    });
    document.getElementById('ai-test').addEventListener('click', () => request('POST'));
    reload.addEventListener('click', () => request('GET'));

    function selectPanel() {
        const active = location.hash === '#settings-ai-panel' ? location.hash : '#settings-password-panel';
        for (const link of document.querySelectorAll('.st-section-option')) {
            document.querySelector(link.hash).hidden = link.hash !== active;
            if (link.hash === active) link.setAttribute('aria-current', 'page');
            else link.removeAttribute('aria-current');
        }
        if (active === '#settings-ai-panel' && !saved) request('GET');
    }
    window.addEventListener('hashchange', selectPanel);
    selectPanel();
})();

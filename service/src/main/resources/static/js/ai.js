(() => {
    const element = id => document.getElementById('ai-' + id);
    const t = key => StreamCraftI18n.t('ai.' + key, key);
    const uuid = /^[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}$/;
    const pipeline = id => Number.isSafeInteger(id) && id > 0;
    const back = element('return');
    const form = element('form');
    const scope = element('scope');
    const selector = element('selector');
    const progress = element('progress');
    let generation = 0;
    let session = null;

    async function request(path, options) {
        const response = await fetch('/api/ai/' + path, {cache: 'no-store', redirect: 'error', ...options});
        const data = await response.json();
        if (!response.ok) throw new Error(data.code || 'UNAVAILABLE');
        return data;
    }

    function setScope(mode, value = '') {
        scope.value = mode;
        selector.hidden = selector.disabled = mode === 'platform';
        selector.value = value;
        selector.inputMode = mode === 'pipelineId' ? 'numeric' : 'text';
        selector.placeholder = t(mode);
        selector.setAttribute('aria-label', t(mode));
    }

    function fact(key, value, count = false) {
        const row = document.createElement('dl');
        const label = document.createElement('dt');
        const metric = document.createElement('dd');
        label.textContent = t(key);
        metric.textContent = value;
        if (count) metric.className = 'ai-count';
        row.append(label, metric);
        element('facts').append(row);
    }

    function show({evidence, conversationId, explanation, modelStatus}) {
        const id = evidence.pipelineId;
        const selected = pipeline(id);
        if (id != null && !selected) throw new Error('INVALID_QUERY');
        const needsInput = evidence.coverage === 'NEEDS_INPUT';
        element('target').textContent = selected ? t('pipelineId') + ' ' + id : needsInput ? t('scope') : t('stored');
        element('facts').replaceChildren();
        element('facts').hidden = needsInput;
        element('links').hidden = !selected;
        element('model').hidden = !selected;
        if (selected) {
            fact('raw', evidence.rawState);
            fact('saved', evidence.storedStatus);
            for (const key of ['runningTasks', 'totalTasks', 'durationMs']) {
                const metric = evidence.metrics[key];
                fact(key, metric?.available ? metric.value.toLocaleString(StreamCraftI18n.locale) : t('missing'));
            }
            element('monitor').href = '/pipelines/' + id + '/monitor';
            element('studio').href = '/studio/' + id + '#ai=' + conversationId;
            element('note').textContent = explanation || (modelStatus === 'NOT_REQUESTED'
                ? t('skip') : t('offline') + ' (' + modelStatus + ')');
        } else if (!needsInput) {
            for (const key of ['TOTAL', 'RUNNING', 'FAILED', 'STOPPED', 'UNKNOWN']) {
                fact(key, evidence.counts[key], true);
            }
        }
        element('source').textContent = [t('source') + ' ' + t(evidence.source), t('target') + ' ' + t(evidence.target),
            t(evidence.source === 'STORED' ? 'queried' : 'observed') + ' ' + new Date(evidence.observedAt).toLocaleString(StreamCraftI18n.locale)].join(' · ');
        element('gap').textContent = evidence.reason === 'OK' ? '' : t(evidence.reason);
        progress.textContent = t(evidence.coverage === 'UNAVAILABLE' ? 'liveUnavailable' : evidence.coverage);
        element('result').hidden = false;
    }

    function clear() {
        generation++;
        session = null;
        history.replaceState(history.state, '', location.pathname + location.search);
        progress.textContent = '';
        element('result').hidden = true;
    }

    async function query() {
        const current = ++generation;
        progress.textContent = t('loading');
        element('result').hidden = true;
        try {
            const body = {question: element('question').value.trim() || t('example')};
            if (session) body.conversationId = session;
            if (scope.value === 'pipelineId') {
                body.pipelineId = Number(selector.value);
                if (!/^[0-9]+$/.test(selector.value) || !pipeline(body.pipelineId)) throw new Error('INVALID_QUERY');
            } else if (scope.value === 'pipelineName') {
                body.pipelineName = selector.value;
            }
            const answer = await request('status-queries', {
                method: 'POST', body: JSON.stringify(body),
                headers: {'Content-Type': 'application/json', [form.dataset.header]: form.dataset.token}
            });
            if (current !== generation) return;
            if (pipeline(answer.pipelineId) && uuid.test(answer.conversationId)) {
                session = answer.conversationId;
                setScope('pipelineId', answer.pipelineId);
                history.replaceState(history.state, '', '#ai=' + session);
            } else {
                clear();
            }
            show(answer);
        } catch (error) {
            if (current !== generation) return;
            clear();
            progress.textContent = StreamCraftI18n.t('ai.' + error.message, t('UNAVAILABLE'));
        }
    }

    async function restore() {
        const current = ++generation;
        const hash = location.hash;
        const hasSession = hash.startsWith('#ai=');
        if (back) {
            back.href = '/ai';
            back.textContent = t('title');
            if (!hasSession) return;
        } else {
            session = null;
            setScope('platform');
            element('result').hidden = true;
            if (!hasSession) return query();
            progress.textContent = t('loading');
        }
        const id = hash.slice(4);
        try {
            if (!uuid.test(id)) throw new Error();
            const reference = await request('sessions/' + id);
            if (current !== generation || hash !== location.hash) return;
            if (reference.conversationId !== id || !pipeline(reference.pipelineId)) throw new Error();
            if (back) {
                if (String(reference.pipelineId) !== document.getElementById('studio-bootstrap').dataset.pipelineId) throw new Error();
                back.href += hash;
                back.textContent += ' #' + reference.pipelineId;
            } else {
                session = id;
                setScope('pipelineId', reference.pipelineId);
                await query();
            }
        } catch {
            if (current !== generation || hash !== location.hash) return;
            if (back) back.textContent = t('expired');
            else progress.textContent = t('SESSION_NOT_FOUND');
        }
    }

    if (form) {
        form.addEventListener('submit', event => {
            event.preventDefault();
            query();
        });
        scope.addEventListener('change', () => {
            clear();
            setScope(scope.value);
            if (!selector.hidden) selector.focus();
        });
        selector.addEventListener('input', clear);
    }
    window.addEventListener('hashchange', restore);
    restore();
})();

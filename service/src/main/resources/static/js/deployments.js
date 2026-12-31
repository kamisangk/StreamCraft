(() => {
    const el = id => document.getElementById('deployment-' + id);
    const panel = el('panel');
    const editor = !!document.getElementById('studio-bootstrap');
    const t = (key, ...args) => StreamCraftI18n.t('deployment.' + key, key, args);
    const time = at => new Date(at).toLocaleString(StreamCraftI18n.locale);
    const uuid = /^[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}$/;
    const job = /^[a-f0-9]{32}$/i;
    const pending = ['PREFLIGHT', 'SUBMITTING', 'VERIFYING', 'RECONCILING',
        'STOPPING', 'SAVEPOINT_PENDING', 'VERIFY_OLD_TERMINAL', 'RESTORING'];
    const republishes = data => ['ROLLBACK', 'RECOVER'].includes(data.mode);
    const terminal = ['FAILED', 'FINISHED', 'CANCELED'];
    const path = '/api/deployments';
    const plans = '/api/deployment-plans';
    let generation = 0;
    let timer;
    let plan;
    let busy = false;
    let preparing = false;

    function node(tag, text) {
        const element = document.createElement(tag);
        element.textContent = text;
        return element;
    }

    function pipelineId() {
        const value = el('id').value;
        const id = Number(value);
        return /^[0-9]+$/.test(value) && Number.isSafeInteger(id) && id > 0 ? id : null;
    }

    function blocked() {
        if (!editor) return false;
        return !state.currentPipelineId || Number(state.currentPipelineId) !== pipelineId()
            || studioBusy() || state.hasUnsavedChanges || state.dragState || state.connectState
            || (state.versions && state.versions.editableRevision !== state.baseRevision);
    }

    function controls() {
        el('history').disabled = busy || !pipelineId();
        if (!el('prepare')) return;
        el('prepare').disabled = busy || !pipelineId() || !!blocked();
        if (el('rollback')) el('rollback').disabled = el('prepare').disabled;
        el('confirm').disabled = busy || !plan;
    }

    function reset(message = '') {
        generation++;
        clearTimeout(timer);
        plan = null;
        preparing = busy = false;
        if (el('review')) {
            el('review').hidden = true;
            el('summary').replaceChildren();
        }
        el('list').replaceChildren();
        el('attempts').hidden = true;
        el('progress').textContent = '';
        el('status').textContent = message;
        controls();
    }

    async function request(url, body) {
        const options = {cache: 'no-store', redirect: 'error', signal: AbortSignal.timeout(20000)};
        if (body) {
            options.method = 'POST';
            options.body = JSON.stringify(body);
            options.headers = {'Content-Type': 'application/json', [panel.dataset.header]: panel.dataset.token};
        }
        const response = await fetch(url, options);
        if (!response.ok) {
            const data = await response.json().catch(() => ({}));
            throw Object.assign(new Error(response.status === 403 ? 'FORBIDDEN' : data.code), {traceId: data.traceId});
        }
        return response.json();
    }

    async function perform(label, work) {
        if (busy || !panel.open) return;
        reset(t(label));
        busy = true;
        controls();
        const ticket = generation;
        const current = () => ticket === generation && panel.open;
        try {
            await work(current);
        } catch (error) {
            if (!current()) return;
            const trace = uuid.test(error.traceId) ? ' · ' + error.traceId : '';
            reset(StreamCraftI18n.t('deployment.error.' + error.message, t('error.UNAVAILABLE')) + trace);
        } finally {
            if (current()) {
                preparing = busy = false;
                controls();
            }
        }
    }

    function describe(list, data) {
        const {pipelineId, baseRevision, priorJobId, priorState, parallelism, review} = data;
        const row = (key, text) => list.append(node('dt', t(key)), node('dd', text));
        row('base', '#' + pipelineId + ' · v' + baseRevision);
        if (data.mode && data.mode !== 'START') {
            row('mode', t('mode.' + data.mode));
            if (republishes(data)) row('republish', t('versions', data.recoveryRevision,
                data.deploymentId ? baseRevision : baseRevision + 1));
            row('threshold', data.fromThreshold + ' → ' + data.toThreshold);
            if (data.triggerId) row('trigger', data.triggerId);
            if (data.savepoint) row('savepoint', data.savepoint);
            if (data.oldState) row('oldState', data.oldState);
        }
        if (data.jobId) row('job', data.jobId);
        row('change', review.change);
        row('target', review.target);
        row('prior', priorJobId ? priorJobId + ' · ' + priorState : t('first'));
        row('source', review.sourcePosition);
        row('output', review.outputPolicy);
        row('parameters', t('production', parallelism));
        if (data.deploymentId) row('attempt', data.deploymentId);
        else row('revision', data.planRevision);
    }

    function validTransition(data) {
        if (data.mode === 'START' || data.mode === undefined) {
            return data.priorState === 'NONE' ? !data.priorJobId : job.test(data.priorJobId) && terminal.includes(data.priorState);
        }
        if (!job.test(data.priorJobId) || !['REPLACE', 'ROLLBACK', 'RECOVER'].includes(data.mode)) return false;
        if (republishes(data) && (!Number.isSafeInteger(data.recoveryRevision) || data.recoveryRevision < 0)) return false;
        if (![data.fromThreshold, data.toThreshold].every(value => typeof value === 'string' && value.trim())) return false;
        if (data.mode === 'RECOVER') return terminal.includes(data.priorState) && !!data.savepoint;
        return data.priorState === 'RUNNING';
    }

    function validReview(data) {
        return data.pipelineId === pipelineId() && Number.isSafeInteger(data.baseRevision) && data.baseRevision >= 0
            && Number.isSafeInteger(data.parallelism) && data.parallelism >= 1 && data.parallelism <= 128
            && validTransition(data)
            && ['target', 'sourcePosition', 'outputPolicy', 'change'].every(key =>
                typeof data.review?.[key] === 'string' && data.review[key].trim());
    }

    function checkPlan(data) {
        if (!validReview(data) || !uuid.test(data.planId) || !uuid.test(data.planRevision)
            || !Number.isSafeInteger(data.expiresAt) || data.expiresAt <= Date.now()
            || data.parallelism !== el('parallelism').valueAsNumber || blocked()
            || (editor && data.baseRevision !== state.baseRevision)) throw new Error('CONFLICT');
    }

    async function prepare(current, rollback = false) {
        preparing = true;
        const id = pipelineId();
        const parallelism = el('parallelism').valueAsNumber;
        const baseRevision = editor ? state.baseRevision : (await request('/api/pipelines/' + id + '/versions')).editableRevision;
        if (!current()) return;
        if (!Number.isSafeInteger(baseRevision) || baseRevision < 0 || blocked()) throw new Error('CONFLICT');
        const data = await request(rollback ? plans + '/rollback' : plans, {pipelineId: id, baseRevision, parallelism});
        if (!current()) return;
        if (data.baseRevision !== baseRevision || rollback !== republishes(data)) throw new Error('CONFLICT');
        checkPlan(data);
        plan = data;
        describe(el('summary'), plan);
        const mode = plan.mode || 'START';
        el('risk').textContent = t(mode === 'START' ? 'risk' : mode === 'RECOVER' ? 'recoverRisk' : 'stopRisk');
        el('confirm').textContent = t(mode === 'START' ? 'confirm' : 'confirm.' + mode);
        el('expiry').textContent = t('expiry', time(plan.expiresAt));
        el('review').hidden = false;
        el('status').textContent = '';
        timer = setTimeout(() => reset(t('error.CONFLICT')), plan.expiresAt - Date.now());
    }

    function validateAttempt(data, previous) {
        const last = data.events?.at(-1);
        if (!validReview(data) || !uuid.test(data.deploymentId) || !uuid.test(data.planId) || !job.test(data.jobId)
            || ![...pending, 'RUNNING', 'FAILED', 'NEEDS_REVIEW', 'RECOVERY_REQUIRED'].includes(data.phase)
            || last?.phase !== data.phase || last.rawState !== data.rawState
            || (data.phase === 'RUNNING' && data.rawState !== 'RUNNING')) {
            throw new Error('UNCONFIRMED');
        }
        if (data.phase === 'RUNNING' && data.mode && data.mode !== 'START'
            && (last.reason !== 'RESTORED' || !data.savepoint || data.jobId === data.priorJobId
                || (data.mode !== 'RECOVER' && data.oldState !== 'FINISHED'))) throw new Error('UNCONFIRMED');
        if (!previous) return;
        const nextRevision = !previous.deploymentId && republishes(previous);
        if (data.planId !== previous.planId || data.baseRevision !== previous.baseRevision + (nextRevision ? 1 : 0)
            || data.mode !== previous.mode || data.priorJobId !== previous.priorJobId
            || data.fromThreshold !== previous.fromThreshold || data.toThreshold !== previous.toThreshold
            || data.recoveryRevision !== previous.recoveryRevision || (previous.savepoint && previous.savepoint !== data.savepoint)
            || (previous.deploymentId && (data.deploymentId !== previous.deploymentId || data.jobId !== previous.jobId))) {
            throw new Error('UNCONFIRMED');
        }
    }

    function renderAttempt(data, details) {
        const {phase, events, updatedAt, baseRevision} = data;
        const summary = node('summary', ['v' + baseRevision, t('phase.' + phase), time(updatedAt)].join(' · '));
        const list = document.createElement('dl');
        describe(list, data);
        const timeline = document.createElement('ol');
        for (const event of events) {
            const item = node('li', [t('phase.' + event.phase), t('reason.' + event.reason), event.rawState].filter(Boolean).join(' · '));
            item.prepend(node('time', time(event.at)));
            timeline.append(item);
        }
        const note = node('p', t(pending.includes(phase) ? 'pending' : 'help.' + phase));
        if (phase !== 'RUNNING') note.className = 'deployment-notice';
        details.replaceChildren(summary, note, list, timeline);
        if (phase === 'NEEDS_REVIEW') {
            const button = node('button', t('recheck'));
            button.className = 'sc-btn-secondary';
            button.addEventListener('click', () => perform('checking', async current => {
                const result = await request(path + '/' + data.deploymentId + '/recheck', {});
                if (current()) display([result], current, data);
            }));
            details.append(button);
        }
    }

    function follow(data, details, current, count = 0) {
        if (editor && (!count || !pending.includes(data.phase))) refreshEditorVersions();
        if (!pending.includes(data.phase)) {
            return;
        }
        if (count >= 36) {
            el('progress').textContent = t('error.UNCONFIRMED');
            return;
        }
        timer = setTimeout(async () => {
            try {
                const latest = await request(path + '/' + data.deploymentId);
                if (!current()) return;
                validateAttempt(latest, data);
                renderAttempt(latest, details);
                el('progress').textContent = t('phase.' + latest.phase);
                follow(latest, details, current, count + 1);
            } catch (error) {
                if (!current()) return;
                if (error.message === 'FORBIDDEN') return reset(t('error.FORBIDDEN'));
                el('progress').textContent = t('error.UNCONFIRMED');
                follow(data, details, current, count + 1);
            }
        }, Math.min(1500 + count * 500, 10000));
    }

    function display(attempts, current, previous) {
        el('status').textContent = blocked() && el('prepare') ? t('save') : '';
        el('attempts').hidden = false;
        if (!attempts.length) el('progress').textContent = t('empty');
        for (const [index, item] of attempts.entries()) {
            validateAttempt(item, previous);
            const details = document.createElement('details');
            details.open = index === 0;
            renderAttempt(item, details);
            el('list').append(details);
            if (index === 0) follow(item, details, current);
        }
    }

    const history = () => request(path + '?pipelineId=' + pipelineId());
    function loadHistory() {
        if (!pipelineId()) return;
        perform('loading', async current => {
            const attempts = await history();
            if (current()) display(attempts, current);
        });
    }

    async function confirm(reviewed, current) {
        checkPlan(reviewed);
        const {planId, planRevision} = reviewed;
        let result;
        try {
            // One key per immutable plan, even across pages. Never repeat a write after a lost reply.
            result = await request(plans + '/' + planId + '/confirm', {planRevision, idempotencyKey: planId});
        } catch (error) {
            if (!current()) return;
            if (['CONFLICT', 'FORBIDDEN', 'INVALID_QUERY', 'NOT_FOUND', 'JOB_ACTIVE', 'JOB_UNCONFIRMED', 'INCOMPATIBLE'].includes(error.message)) throw error;
            const attempts = await history().catch(() => []);
            if (!current()) return;
            result = attempts.find(item => item.planId === planId);
            if (!result) throw new Error('UNCONFIRMED');
        }
        if (current()) display([result], current, reviewed);
    }

    el('prepare')?.addEventListener('click', () => {
        if (el('form').reportValidity() && pipelineId() && !blocked()) perform('preparing', prepare);
    });
    el('rollback')?.addEventListener('click', () => {
        if (el('form').reportValidity() && pipelineId() && !blocked()) perform('preparing', current => prepare(current, true));
    });
    el('confirm')?.addEventListener('click', () => {
        const reviewed = plan;
        if (reviewed) perform('confirming', current => confirm(reviewed, current));
    });
    el('id').addEventListener('input', () => reset());
    el('parallelism')?.addEventListener('input', () => reset());
    el('form').addEventListener('submit', event => {
        event.preventDefault();
        loadHistory();
    });
    el('open').addEventListener('click', () => {
        if (editor) {
            el('id').value = state.currentPipelineId || '';
            if (el('parallelism')) el('parallelism').value = document.getElementById('run-parallelism').value;
        } else {
            el('id').value = document.getElementById('ai-scope').value === 'pipelineId'
                ? document.getElementById('ai-selector').value : '';
        }
        reset(blocked() ? t('save') : '');
        panel.showModal();
        loadHistory();
    });
    el('close').addEventListener('click', () => panel.close());
    panel.addEventListener('close', () => reset());
    panel.addEventListener('keydown', event => {
        event.stopPropagation();
        if ((event.ctrlKey || event.metaKey) && event.key.toLowerCase() === 's') event.preventDefault();
    });
    if (editor) window.StreamCraftDeployments = {
        sync() {
            if (!panel.open) return;
            if (String(state.currentPipelineId ?? '') !== el('id').value) return panel.close();
            if ((plan || preparing) && blocked()) reset(t('save'));
            controls();
        }
    };
})();

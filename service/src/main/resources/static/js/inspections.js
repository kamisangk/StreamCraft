(() => {
    const el = id => document.getElementById('inspection-' + id);
    const panel = el('panel');
    const form = el('form');
    const status = el('status');
    const t = (key, ...args) => StreamCraftI18n.t('inspection.' + key, key, args);
    const ai = key => StreamCraftI18n.t('ai.' + key);
    const path = '/api/inspections';
    let preview;
    let operation;

    function node(tag, text = '', className = '') {
        const item = document.createElement(tag);
        item.textContent = text;
        item.className = className;
        return item;
    }

    function localTime(instant, zone) {
        const date = new Date(instant);
        const value = date.toLocaleString(StreamCraftI18n.locale, {
            timeZone: zone, year: 'numeric', month: 'short', day: 'numeric', weekday: 'short',
            hour: '2-digit', minute: '2-digit', hourCycle: 'h23'
        });
        const time = node('time', value);
        time.dateTime = instant;
        return time;
    }

    function describe(plan) {
        const pad = n => String(n).padStart(2, '0');
        const scope = plan.scope === 'PIPELINE' ? t('pipeline') + ' #' + plan.pipelineId : ai('platform');
        const hour = plan.frequency === 'HOURLY' ? '*' : pad(plan.hour);
        return [scope, t(plan.frequency) + ' ' + hour + ':' + pad(plan.minute), plan.zone].join(' · ');
    }

    async function request(suffix, body) {
        const options = {cache: 'no-store', redirect: 'error', signal: AbortSignal.timeout(30000)};
        if (body) {
            options.method = 'POST';
            options.headers = {'Content-Type': 'application/json', [panel.dataset.header]: panel.dataset.token};
            options.body = JSON.stringify(body);
        }
        const response = await fetch(path + suffix, options);
        if (!response.ok) {
            const data = await response.json().catch(() => ({}));
            throw new Error(response.status === 403 ? 'FORBIDDEN' : data.code);
        }
        return response.json();
    }

    function clearPreview() {
        preview = null;
        if (form) el('review').hidden = true;
    }

    function controls() {
        for (const button of panel.querySelectorAll('button:not(#inspection-close)')) {
            button.disabled = !!operation;
        }
    }

    async function perform(action, task) {
        if (operation || !panel.open) return;
        clearPreview();
        const current = () => operation === current && panel.open;
        operation = current;
        controls();
        status.textContent = t(action === 'run' ? 'running' : 'loading');
        try {
            await task(current);
            if (current()) status.textContent = '';
        } catch (error) {
            if (!current()) return;
            if (error.message === 'FORBIDDEN') {
                el('schedules').replaceChildren();
                el('reports').hidden = true;
                el('overview').hidden = true;
            }
            status.textContent = StreamCraftI18n.t('inspection.error.' + error.message, t('error.UNAVAILABLE'));
            status.scrollIntoView({block: 'nearest'});
        } finally {
            if (current()) {
                operation = null;
                controls();
            }
        }
    }

    function fields() {
        const frequency = el('frequency').value;
        const scope = el('scope').value;
        const pipelineId = scope === 'PIPELINE' ? Number(el('pipeline').value) : null;
        if (pipelineId !== null && (!Number.isSafeInteger(pipelineId) || pipelineId < 1)) throw new Error('INVALID_QUERY');
        const [hour, minute] = el('time').value.split(':').map(Number);
        const hourly = frequency === 'HOURLY';
        return {scope, pipelineId, frequency, zone: el('zone').value.trim(), hour: hourly ? null : hour,
            minute: hourly ? el('minute').valueAsNumber : minute};
    }

    function edit() {
        clearPreview();
        if (!operation) status.textContent = '';
        const show = (input, active) => input.disabled = input.parentElement.hidden = !active;
        show(el('pipeline'), el('scope').value === 'PIPELINE');
        show(el('time'), el('frequency').value !== 'HOURLY');
        show(el('minute'), el('frequency').value === 'HOURLY');
    }

    const matches = plan => Object.entries(fields()).every(([key, value]) => plan[key] === value);

    async function prepare(current) {
        const data = await request('/preview', fields());
        if (!current() || !matches(data.plan)) return;
        if (!data.previewId || data.next?.length !== 3 || !data.next.every(at => Number.isFinite(Date.parse(at)))) {
            throw new Error('INVALID_QUERY');
        }
        el('plan').textContent = describe(data.plan);
        el('next').replaceChildren(...data.next.map(at => {
            const item = node('li');
            item.append(localTime(at, data.plan.zone));
            return item;
        }));
        preview = data;
        el('review').hidden = false;
        el('review').scrollIntoView({block: 'nearest'});
    }

    function scheduleRow(schedule, enabled) {
        const {plan, nextDue} = schedule;
        const row = node('article', '', 'inspection-row');
        const info = node('div');
        const badge = node('span', t(schedule.enabled ? 'active' : 'paused'), 'sc-pill');
        info.append(node('strong', describe(plan)), ' ', badge);
        if (nextDue && schedule.enabled && enabled) {
            const next = node('p', t('due') + ' ');
            next.append(localTime(nextDue, plan.zone));
            info.append(next);
        }
        const actions = node('div', '', 'inspection-actions');
        function button(action) {
            const control = node('button', t(action), 'sc-btn-secondary');
            control.type = 'button';
            control.dataset.action = action;
            control.onclick = () => perform(action, current => manage(current, schedule, action));
            actions.append(control);
        }
        if (enabled) {
            button(schedule.enabled ? 'pause' : 'resume');
            if (schedule.enabled) button('run');
        }
        button('history');
        row.append(info, actions);
        return row;
    }

    async function load(current) {
        el('overview').hidden = false;
        el('reports').hidden = true;
        el('schedules').replaceChildren();
        const {plans, enabled} = await request('');
        if (!current()) return;
        const allowed = enabled && !!form;
        if (form) el('create').hidden = !allowed;
        el('disabled').hidden = allowed;
        if (!plans.length) el('schedules').append(node('p', t('empty')));
        for (const schedule of plans) el('schedules').append(scheduleRow(schedule, allowed));
    }

    // getRandomValues also works on private HTTP installations without randomUUID.
    function requestId() {
        if (crypto.randomUUID) return crypto.randomUUID();
        const bytes = crypto.getRandomValues(new Uint8Array(16));
        bytes[6] = (bytes[6] & 15) | 64;
        bytes[8] = (bytes[8] & 63) | 128;
        const hex = Array.from(bytes, b => b.toString(16).padStart(2, '0')).join('');
        return [hex.slice(0, 8), hex.slice(8, 12), hex.slice(12, 16), hex.slice(16, 20), hex.slice(20)].join('-');
    }

    async function manage(current, schedule, action) {
        const base = '/' + encodeURIComponent(schedule.id);
        const body = {revision: schedule.revision};
        if (action === 'pause' || action === 'resume') {
            await request(base + '/' + action, body);
            if (current()) await load(current);
            return;
        }
        const manual = action === 'run' ? await request(base + '/run', {...body, requestId: requestId()}) : null;
        if (!current()) return;
        el('overview').hidden = true;
        el('reports').hidden = false;
        el('selected').textContent = describe(schedule.plan);
        el('detail').hidden = true;
        const history = el('history');
        history.replaceChildren();
        panel.scrollTop = 0;
        if (manual) detail(schedule, manual);
        const runs = await request(base + '/history');
        if (!current()) return;
        if (!runs.length) history.append(node('p', t('noReports')));
        for (const run of runs) {
            const button = node('button', '', 'inspection-row');
            button.type = 'button';
            button.append(...runLabel(run, schedule.plan.zone));
            if (manual?.id === run.id) button.setAttribute('aria-current', 'true');
            button.onclick = () => perform('detail', async active => {
                el('detail').hidden = true;
                history.querySelector('[aria-current]')?.removeAttribute('aria-current');
                const data = await request(base + '/history/' + encodeURIComponent(run.id));
                if (!active()) return;
                if (data.id !== run.id) throw new Error('CONFLICT');
                detail(schedule, data);
                button.setAttribute('aria-current', 'true');
            });
            history.append(button);
        }
    }

    function runLabel(run, zone) {
        return [localTime(run.dueAt, zone), node('span', t(run.manual ? 'manual' : 'scheduled') + ' · ' + t(run.status))];
    }

    function detail(schedule, run) {
        if (run.scheduleId !== schedule.id) throw new Error('CONFLICT');
        const zone = schedule.plan.zone;
        const view = el('detail');
        const heading = node('strong', '', 'inspection-row');
        heading.append(...runLabel(run, zone));
        view.replaceChildren(heading);
        const report = run.report;
        if (report) {
            const unavailable = report.coverage === 'UNAVAILABLE' || !report.observed;
            const facts = node('dl');
            function fact(key, value) {
                const group = node('div');
                group.append(node('dt', t(key)), node('dd', value));
                facts.append(group);
            }
            fact('source', report.source === 'UNAVAILABLE' ? ai('missing') : ai(report.source));
            if (report.rawState) fact('state', report.rawState === 'UNKNOWN' ? t('unknown') : report.rawState);
            fact('coverage', report.observed + ' / ' + report.total);
            fact('failures', unavailable || report.failures == null ? t('unknown') : report.failures);
            const observed = node('p', ai(report.source === 'STORED' ? 'queried' : 'observed') + ' ');
            observed.append(localTime(report.observedAt, zone));
            view.append(observed, facts);
            if (report.reason && report.reason !== 'MISSING_METRICS') {
                view.append(node('p', StreamCraftI18n.t('ai.' + report.reason, t('noData')), 'inspection-reason'));
            }
            let warning;
            if (unavailable) warning = 'noData';
            else if (report.coverage === 'PARTIAL') warning = report.source === 'FLINK' ? 'METRIC_GAP' : 'partial';
            if (warning) view.append(node('p', t(warning), 'inspection-warning'));
            if (report.summary !== warning && ['SNAPSHOT', 'METRIC_GAP'].includes(report.summary)) {
                view.append(node('p', ai('model') + ' · ' + t(report.summary)));
            }
        } else view.append(node('p', t('noReport')));
        view.hidden = false;
        view.focus();
    }

    if (form) {
        form.addEventListener('input', edit);
        form.onsubmit = event => {
            event.preventDefault();
            perform('preview', prepare);
        };
        el('confirm').onclick = () => {
            const review = preview;
            if (!review) return;
            perform('confirm', async current => {
                if (!matches(review.plan)) throw new Error('CONFLICT');
                await request('', {previewId: review.previewId, confirmed: true});
                if (current()) await load(current);
            });
        };
    }
    el('open').onclick = () => {
        panel.showModal();
        panel.scrollTop = 0;
        perform('open', load);
    };
    el('refresh').onclick = el('back').onclick = () => perform('refresh', load);
    el('close').onclick = () => panel.close();
    panel.onclose = () => {
        operation = null;
        clearPreview();
    };
})();

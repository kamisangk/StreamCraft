(() => {
    const el = name => document.getElementById('draft-' + name);
    const editor = !!el('open');
    const form = el('form');
    const t = key => StreamCraftI18n.t('ai.draft.' + key, key);
    const uuid = /^[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}$/;
    const path = '/api/ai/drafts';
    let generation = 0;
    let draft = null;
    let undo = null;
    let session = null;
    let busy = false;

    function requireCurrent(ok) {
        if (!ok) throw new Error('CONFLICT');
    }

    function context() {
        const id = editor ? state.currentPipelineId : el('id').value;
        return {pipelineId: id ? Number(id) : null, clientRevision: editor ? state.editSequence : 0,
            baseRevision: editor ? state.baseRevision : null};
    }

    function projection(target) {
        return {
            nodes: state.nodes.map(({id, type, operator, config}) => ({
                id, type: toDefinitionNodeType(type), operator,
                ...(operator === 'FILTER' && target === id ? {config: {condition: config.condition}} : {})
            })),
            edges: state.edges.map(({id, sourceNodeId, sourcePortId, targetNodeId, targetPortId}) =>
                ({id, sourceNodeId, sourcePortId, targetNodeId, targetPortId}))
        };
    }

    function check(d) {
        const current = context();
        requireCurrent(uuid.test(d.conversationId) && Number.isSafeInteger(d.draftRevision)
            && (d.pipelineId ?? null) === current.pipelineId && d.clientRevision === current.clientRevision);
        if (!editor) return;
        requireCurrent(!studioBusy() && !state.dragState && !state.connectState
            && (d.baseRevision ?? null) === current.baseRevision);
        if (d.definition) {
            requireCurrent(!current.pipelineId && !state.nodes.length && !state.edges.length);
        } else {
            const target = findNodeById(d.nodeId);
            requireCurrent(target?.operator === 'FILTER' && target.config.condition === d.beforeExpression);
        }
    }

    function refresh() {
        el('input').readOnly = busy;
        el('review').hidden = !draft;
        if (editor) el('undo').hidden = !undo;
        const editing = editor ? state.nodes.length : el('id').value;
        el('input').placeholder = t(editing ? 'editExample' : 'createExample');
        for (const button of el('panel').querySelectorAll('button:not(#draft-close)')) button.disabled = busy;
    }

    function clearReview() {
        draft = null;
        el('table').hidden = true;
        el('samples').replaceChildren();
        if (!editor) el('link').removeAttribute('href');
    }

    el('input').addEventListener('input', () => {
        clearReview();
        el('status').textContent = '';
        refresh();
    });

    function invalidate() {
        generation++;
        if (busy || draft || undo) el('status').textContent = t('CONFLICT');
        busy = false;
        undo = session = null;
        clearReview();
        refresh();
    }

    async function request(url, body) {
        const options = {cache: 'no-store', redirect: 'error'};
        if (body) {
            options.method = 'POST';
            options.body = JSON.stringify(body);
            options.headers = {'Content-Type': 'application/json', [form.dataset.header]: form.dataset.token};
        }
        const response = await fetch(url, options);
        const data = await response.json();
        if (!response.ok) throw new Error(data.code);
        return data;
    }

    async function perform(label, work) {
        if (busy) return;
        busy = true;
        const ticket = ++generation;
        const current = () => requireCurrent(ticket === generation);
        el('status').textContent = t(label);
        refresh();
        try {
            if (editor) requireCurrent(!studioBusy() && !state.dragState && !state.connectState);
            await work(current);
        } catch (error) {
            if (ticket !== generation) return;
            if (['CONFLICT','DRAFT_NOT_FOUND','FORBIDDEN'].includes(error.message)) invalidate();
            el('status').textContent = StreamCraftI18n.t('ai.draft.' + error.message, t('UNAVAILABLE'));
        } finally {
            if (ticket === generation) {
                busy = false;
                refresh();
            }
        }
    }

    function review(data) {
        check(data);
        draft = data;
        const {conversationId, draftRevision, pipelineId, baseRevision, nodeId, beforeExpression, expression} = draft;
        session = {conversationId, draftRevision};
        el('target').textContent = [pipelineId ? '#' + pipelineId + ' · v' + baseRevision : t('new'), 'FILTER', nodeId].join(' · ');
        el('change').textContent = [beforeExpression, expression].filter(Boolean).join(' → ');
        el('branches').hidden = el('required').hidden = !draft.definition;
        el('table').hidden = true;
        el('status').textContent = '';
        if (!editor) el('link').href = '/studio' + (pipelineId ? '/' + pipelineId : '') + '#draft=' + conversationId;
    }

    form.addEventListener('submit', event => {
        event.preventDefault();
        perform('loading', async current => {
            clearReview();
            refresh();
            const body = {...context(), ...session, instruction: el('input').value.trim()};
            const {pipelineId} = body;
            if (pipelineId != null && (!Number.isSafeInteger(pipelineId) || pipelineId < 1)) throw new Error('INVALID_QUERY');
            if (editor && state.nodes.length) {
                const selected = findNodeById(state.selectedNodeId);
                const filters = state.nodes.filter(node => node.operator === 'FILTER');
                const target = selected?.operator === 'FILTER' ? selected : filters.length === 1 ? filters[0] : null;
                if (!target) throw new Error('NEEDS_INPUT');
                body.targetNodeId = target.id;
                body.definition = projection(target.id);
            } else if (!editor && pipelineId) {
                const versions = await request('/api/pipelines/' + pipelineId + '/versions');
                current();
                requireCurrent(Number.isSafeInteger(versions.editableRevision));
                body.baseRevision = versions.editableRevision;
            }
            const data = await request(path, body);
            current();
            requireCurrent((data.baseRevision ?? null) === body.baseRevision
                && (!body.targetNodeId || body.targetNodeId === data.nodeId)
                && (!session || (data.conversationId === session.conversationId && data.draftRevision === session.draftRevision + 1)));
            review(data);
        });
    });

    el('preview').addEventListener('click', () => perform('testing', async current => {
        check(draft);
        const {conversationId, draftRevision, clientRevision} = draft;
        const {samples} = await request(path + '/' + conversationId + '/preview', {draftRevision, clientRevision});
        current();
        check(draft);
        el('samples').replaceChildren();
        for (const {amount, before, after} of samples) {
            const row = el('samples').insertRow();
            if (before && before !== after) row.className = 'draft-changed';
            for (const value of [amount, before, after]) {
                row.insertCell().textContent = value === 'MYSQL_SINK' ? 'MySQL' : value === 'KAFKA_SINK' ? 'Kafka' : value ?? '—';
            }
        }
        el('table').hidden = false;
        el('status').textContent = '';
    }));

    if (!editor) {
        el('id').addEventListener('input', invalidate);
        refresh();
        return;
    }

    function createNodes(definition) {
        const nodes = definition.nodes.map(normalizeNode);
        const {KAFKA_SOURCE: source, FILTER: filter, MYSQL_SINK: matched, KAFKA_SINK: rejected} =
            Object.fromEntries(nodes.map(node => [node.operator, node]));
        const gap = CANVAS_NODE_PADDING;
        if (filter.ui.x >= source.ui.x + NODE_WIDTH + gap
            && matched.ui.x >= filter.ui.x + canvasWidthFootprintForNode(filter) + gap
            && rejected.ui.y >= matched.ui.y + NODE_HEIGHT + gap) return nodes;

        // Stagger the two branches around the filter when clamping collapses columns.
        const {width, height} = byId('canvas-drop-zone').getBoundingClientRect();
        const step = Math.min(NODE_HEIGHT + 48, Math.floor((height - 2 * gap - NODE_HEIGHT) / 3));
        source.ui = {x: gap, y: gap};
        matched.ui = clampCanvasNodePosition(matched, width, gap + step);
        filter.ui = clampCanvasNodePosition(filter, gap, gap + 2 * step);
        rejected.ui = clampCanvasNodePosition(rejected, width, gap + 3 * step);
        return nodes;
    }

    function changed(message) {
        clearPreviewResults();
        clearReview();
        markDirty(true);
        el('input').value = '';
        el('status').textContent = t(message);
    }

    el('apply').addEventListener('click', () => perform('checking', async current => {
        check(draft);
        const verified = await request(path + '/' + draft.conversationId);
        current();
        check(draft);
        // Draft revisions are immutable and scoped to one conversation.
        check(verified);
        requireCurrent(verified.conversationId === draft.conversationId && verified.draftRevision === draft.draftRevision
            && verified.nodeId === draft.nodeId && verified.expression === draft.expression);
        const previous = {nodes: state.nodes, edges: state.edges, dirty: state.hasUnsavedChanges};
        if (draft.definition) {
            state.nodes = createNodes(draft.definition);
            state.edges = draft.definition.edges.map(normalizeEdge);
        } else {
            state.nodes = state.nodes.map(node => node.id !== draft.nodeId ? node :
                {...node, config: {...node.config, condition: draft.expression}});
        }
        changed('applied');
        undo = {...previous, ...context()};
        renderStudio();
    }));

    el('undo').addEventListener('click', () => perform('checking', () => {
        const {pipelineId, clientRevision, baseRevision} = context();
        requireCurrent(undo.pipelineId === pipelineId && undo.clientRevision === clientRevision && undo.baseRevision === baseRevision);
        const {nodes, edges, dirty} = undo;
        state.nodes = nodes;
        state.edges = edges;
        state.selectedNodeId = state.selectedEdgeId = null;
        undo = null;
        session = null;
        changed('undone');
        state.hasUnsavedChanges = dirty;
        renderStudio();
    }));

    function togglePanel(open) {
        el('panel').hidden = !open;
        el('open').setAttribute('aria-expanded', String(open));
        refresh();
        el(open ? 'input' : 'open').focus();
    }

    window.StreamCraftDraft = {invalidate};
    el('open').addEventListener('click', () => togglePanel(el('panel').hidden));
    el('close').addEventListener('click', () => togglePanel(false));
    el('panel').addEventListener('keydown', event => {
        if (event.key === 'Escape') togglePanel(false);
    });
    const id = new URLSearchParams(location.hash.slice(1)).get('draft');
    if (uuid.test(id)) state.editorReady.then(() => {
        togglePanel(true);
        perform('loading', async current => {
            const data = await request(path + '/' + id);
            current();
            requireCurrent(data.conversationId === id && location.hash === '#draft=' + id);
            review(data);
        });
    });
})();

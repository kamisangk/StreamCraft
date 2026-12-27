function refreshStudioSelectValue(id) {
    window.StudioSelectEnhancer?.refreshValue(id);
    syncSegmentedControlValue(id);
}

function refreshStudioSelectOptions(id) {
    window.StudioSelectEnhancer?.refreshOptions(id);
}

function syncSegmentedControlValue(selectId) {
    const select = byId(selectId);
    if (!select) {
        return;
    }
    const value = select.value || select.options?.[0]?.value || "";
    document.querySelectorAll(`[data-segmented-control][data-target-select="${selectId}"]`).forEach(control => {
        control.querySelectorAll("[data-segmented-value]").forEach(button => {
            const active = button.dataset.segmentedValue === value;
            button.classList.toggle("is-active", active);
            button.setAttribute("aria-pressed", String(active));
        });
    });
}

function bindSegmentedControls() {
    document.querySelectorAll("[data-segmented-control]").forEach(control => {
        if (control.dataset.segmentedBound === "true") {
            return;
        }
        const selectId = control.dataset.targetSelect || "";
        const select = byId(selectId);
        if (!select) {
            return;
        }

        control.dataset.segmentedBound = "true";
        const buttons = Array.from(control.querySelectorAll("[data-segmented-value]"));
        buttons.forEach((button, index) => {
            button.addEventListener("click", () => {
                const nextValue = button.dataset.segmentedValue || "";
                if (!nextValue) {
                    return;
                }
                const changed = select.value !== nextValue;
                select.value = nextValue;
                syncSegmentedControlValue(selectId);
                if (changed) {
                    select.dispatchEvent(new Event("input", { bubbles: true }));
                    select.dispatchEvent(new Event("change", { bubbles: true }));
                }
            });
            button.addEventListener("keydown", event => {
                const keyOffsets = { ArrowLeft: -1, ArrowUp: -1, ArrowRight: 1, ArrowDown: 1 };
                let nextIndex = null;
                if (event.key === "Home") {
                    nextIndex = 0;
                } else if (event.key === "End") {
                    nextIndex = buttons.length - 1;
                } else if (Object.prototype.hasOwnProperty.call(keyOffsets, event.key)) {
                    nextIndex = (index + keyOffsets[event.key] + buttons.length) % buttons.length;
                }
                if (nextIndex === null) {
                    return;
                }
                event.preventDefault();
                buttons[nextIndex]?.focus();
                buttons[nextIndex]?.click();
            });
        });
        syncSegmentedControlValue(selectId);
    });
}

// Template-backed controls keep their labels, help text and segmented selectors.
function fillTemplateControls({ operator, config }) {
    const entry = catalogEntryForOperator(operator);
    if (!entry?.bindings) return;
    byId(entry.panelId)?.classList.remove("hidden");
    for (const { key, id } of entry.bindings) {
        const input = byId(id);
        if (!input) continue;
        if (input.type === "checkbox") {
            input.checked = Boolean(config[key]);
        } else {
            input.value = config[key] || entry.defaultConfig[key];
            if (input.tagName === "SELECT") refreshStudioSelectValue(id);
        }
    }
}

function readTemplateControls({ operator, config }) {
    const entry = catalogEntryForOperator(operator);
    for (const { key, id, preserveWhitespace } of entry?.bindings ?? []) {
        const input = byId(id);
        if (!input) continue;
        if (input.type === "checkbox") {
            config[key] = input.checked;
        } else {
            const value = preserveWhitespace ? input.value : input.value.trim();
            config[key] = value || entry.defaultConfig[key];
        }
    }
}

function isControlVisible(control, config) {
    return (!control.visible || control.visible(config))
        && (!control.operations || control.operations.includes(config.operation));
}

function renderConnectorControls(node, panelId) {
    const entry = catalogEntryForOperator(node.operator);
    const controls = entry?.controls ?? entry?.extraControls;
    byId(panelId)?.classList.toggle("hidden", !controls);
    if (controls) renderOperatorControls(node, controls, panelId);
    return Boolean(entry?.controls);
}

function renderOperatorControls(node, controls, panelId) {
    const panel = byId(panelId);
    if (!panel) return;
    panel.replaceChildren();
    panel.classList.remove("hidden");
    const labelFor = key => t(`studio.record.${key}`, key);
    function changed(redraw = false) {
        markDirty();
        renderHeader();
        if (redraw) renderOperatorControls(node, controls, panelId);
    }
    function action(parent, key, callback, disabled = false) {
        const button = document.createElement("button");
        button.type = "button";
        button.className = "sc-btn sc-btn-secondary sc-btn-sm";
        button.textContent = labelFor(key);
        button.disabled = disabled;
        button.addEventListener("click", () => {
            callback();
            changed(true);
        });
        parent.append(button);
    }
    function field(parent, record, control) {
        const { key, type = "text", options } = control;
        const label = document.createElement("label");
        label.className = "block sc-form-label";
        label.textContent = labelFor(control.label ?? key);
        const multiline = type === "jsonText" || type === "sql";
        const input = document.createElement(options ? "select" : multiline ? "textarea" : "input");
        input.dataset.field = key;
        if (control.min != null) input.min = control.min;
        if (control.max != null) input.max = control.max;
        if (options) {
            for (const option of options) {
                const optionLabel = control.optionLabels?.[option];
                input.add(new Option(optionLabel ? labelFor(optionLabel) : option, option));
            }
        } else if (multiline) {
            input.rows = type === "sql" ? 6 : 3;
        } else {
            input.type = ["list", "json"].includes(type) ? "text" : type;
        }
        input.className = type === "checkbox" ? "ml-2" : "sc-input mt-1";
        if (type === "checkbox") input.checked = record[key] === true;
        else if (type === "jsonText" && record[key] != null && typeof record[key] !== "string") {
            input.value = JSON.stringify(record[key], null, 2);
        }
        else if (type === "json") input.value = JSON.stringify(record[key]);
        else if (type === "list") input.value = Array.isArray(record[key]) ? record[key].join(", ") : record[key] ?? "";
        else input.value = record[key] ?? "";
        input.addEventListener(options || type === "checkbox" ? "change" : "input", () => {
            if (type === "number") record[key] = input.value === "" ? null : input.valueAsNumber;
            else if (type === "list") record[key] = input.value.split(",").map(item => item.trim()).filter(Boolean);
            else if (type === "json") {
                record[key] = parseJsonValue(input.value, null);
                input.setCustomValidity(record[key] == null ? labelFor("invalidJson") : "");
                input.classList.toggle("border-red-500", record[key] == null);
            }
            else record[key] = type === "checkbox" ? input.checked : input.value;
            control.onChange?.(record);
            changed(Boolean(options));
        });
        label.append(input);
        parent.append(label);
    }
    for (const control of controls) {
        if (!isControlVisible(control, node.config)) continue;
        if (node.operator === "SPLIT" && control.key === "targetField") {
            const label = document.createElement("label");
            label.className = "block sc-form-label";
            label.textContent = labelFor("splitOutput");
            const mode = document.createElement("select");
            mode.className = "sc-input mt-1";
            mode.add(new Option(labelFor("array"), "array"));
            mode.add(new Option(labelFor("named"), "named"));
            mode.value = Array.isArray(node.config.targetFields) ? "named" : "array";
            mode.addEventListener("change", () => {
                if (mode.value === "named") {
                    node.config.targetFields = [node.config.targetField];
                    delete node.config.targetField;
                } else {
                    node.config.targetField = node.config.targetFields[0] || "parts";
                    delete node.config.targetFields;
                }
                changed(true);
            });
            label.append(mode);
            panel.append(label);
        }
        if (node.operator === "SPLIT" && !(control.key in node.config)) continue;
        const { key, columns } = control;
        if (!columns) {
            field(panel, node.config, control);
            continue;
        }
        const title = document.createElement("div");
        title.className = "sc-form-label";
        title.textContent = labelFor(control.label ?? key);
        panel.append(title);
        const rows = node.config[key];
        rows.forEach((row, index) => {
            const card = document.createElement("div");
            card.className = "studio-repeatable-card space-y-2";
            for (const column of columns) {
                if (isControlVisible(column, row)) field(card, row, column);
            }
            const actions = document.createElement("div");
            actions.className = "flex flex-wrap gap-2";
            const move = offset => rows.splice(index + offset, 0, rows.splice(index, 1)[0]);
            action(actions, "up", () => move(-1), index === 0);
            action(actions, "down", () => move(1), index === rows.length - 1);
            action(actions, "remove", () => rows.splice(index, 1), rows.length === 1);
            card.append(actions);
            panel.append(card);
        });
        action(panel, "add", () => rows.push(Object.fromEntries(columns.map(c => [c.key, c.initial ?? ""]))));
    }
}

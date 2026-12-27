function normalizeSourceSampleData(sampleData) {
    if (!Array.isArray(sampleData) || sampleData.length === 0) {
        return [""];
    }
    return sampleData.map(item => item == null ? "" : String(item));
}

function renderSourceSampleInputs(sampleData) {
    const container = byId("source-sample-list");
    const template = byId("source-sample-item-template");
    if (!container || !template) {
        return;
    }

    container.innerHTML = "";
    const normalizedSamples = normalizeSourceSampleData(sampleData);
    const showRemoveButton = normalizedSamples.length > 1;
    normalizedSamples.forEach(sample => {
        const fragment = template.content.cloneNode(true);
        const input = fragment.querySelector("[data-role='source-sample-input']");
        const removeButton = fragment.querySelector("[data-role='remove-source-sample']");
        if (input) {
            input.value = sample;
        }
        if (removeButton) {
            removeButton.classList.toggle("hidden", !showRemoveButton);
        }
        container.appendChild(fragment);
    });
    refreshStudioIcons();
}

function normalizeRenameMappings(mapping) {
    if (!mapping || typeof mapping !== "object" || Array.isArray(mapping)) {
        return [{ sourceField: "", targetField: "" }];
    }

    const rows = Object.entries(mapping)
        .map(([sourceField, targetField]) => ({
            sourceField: String(sourceField ?? ""),
            targetField: targetField == null ? "" : String(targetField)
        }))
        .filter(item => item.sourceField || item.targetField);
    return rows.length > 0 ? rows : [{ sourceField: "", targetField: "" }];
}

function renderRenameMappingInputs(mapping) {
    renderRenameMappingRows(normalizeRenameMappings(mapping));
}

function normalizePruneFields(fields) {
    if (!Array.isArray(fields) || fields.length === 0) {
        return [{ field: "" }];
    }

    const rows = fields
        .map(field => ({ field: field == null ? "" : String(field).trim() }))
        .filter(item => item.field);
    return rows.length > 0 ? rows : [{ field: "" }];
}

function renderPruneFieldInputs(fields) {
    renderPruneFieldRows(normalizePruneFields(fields));
}

function collectPruneFieldInputs() {
    const container = byId("prune-field-list");
    if (!container) {
        return [];
    }

    return Array.from(container.querySelectorAll("[data-role='prune-field-item']"))
        .map(item => item.querySelector("[data-role='prune-field-name']")?.value?.trim?.() || "")
        .filter(Boolean);
}

function collectPruneFieldRows() {
    const container = byId("prune-field-list");
    if (!container) {
        return [{ field: "" }];
    }

    const rows = Array.from(container.querySelectorAll("[data-role='prune-field-item']"))
        .map(item => ({
            field: item.querySelector("[data-role='prune-field-name']")?.value?.trim?.() || ""
        }));
    return rows.length > 0 ? rows : [{ field: "" }];
}

function collectRenameMappingInputs() {
    const container = byId("rename-mapping-list");
    if (!container) {
        return {};
    }

    return Array.from(container.querySelectorAll("[data-role='rename-mapping-item']"))
        .reduce((mapping, item) => {
            const sourceField = item.querySelector("[data-role='rename-source-field']")?.value?.trim?.() || "";
            const targetField = item.querySelector("[data-role='rename-target-field']")?.value?.trim?.() || "";
            if (!sourceField || !targetField) {
                return mapping;
            }
            mapping[sourceField] = targetField;
            return mapping;
        }, {});
}

function collectRenameMappingRows() {
    const container = byId("rename-mapping-list");
    if (!container) {
        return [{ sourceField: "", targetField: "" }];
    }

    const rows = Array.from(container.querySelectorAll("[data-role='rename-mapping-item']"))
        .map(item => ({
            sourceField: item.querySelector("[data-role='rename-source-field']")?.value?.trim?.() || "",
            targetField: item.querySelector("[data-role='rename-target-field']")?.value?.trim?.() || ""
        }));
    return rows.length > 0 ? rows : [{ sourceField: "", targetField: "" }];
}

function defaultLookupEnrichEntry() {
    return { key: "", value: "", valueType: "STRING" };
}

function lookupEnrichEntryValueType(value) {
    if (typeof value === "boolean") {
        return "BOOLEAN";
    }
    if (typeof value === "number") {
        return "NUMBER";
    }
    if (value != null && typeof value === "object") {
        return "JSON";
    }
    return "STRING";
}

function lookupEnrichEntryDisplayValue(value, valueType) {
    if (value == null) {
        return "";
    }
    if (valueType === "JSON" && typeof value === "object") {
        return JSON.stringify(value);
    }
    return String(value);
}

function lookupEnrichTypedValue(value, valueType) {
    const textValue = String(value ?? "");
    switch (valueType) {
        case "NUMBER": {
            const numberValue = Number(textValue);
            return Number.isFinite(numberValue) ? numberValue : textValue;
        }
        case "BOOLEAN":
            return textValue.trim().toLowerCase() === "true";
        case "JSON":
            return parseJsonValue(textValue, textValue);
        case "STRING":
        default:
            return textValue;
    }
}

function lookupEnrichEntryHasValue(entry) {
    return entry?.value !== undefined && entry?.value !== null && String(entry.value).trim() !== "";
}

function normalizeLookupEnrichEntries(entries) {
    if (!Array.isArray(entries) || entries.length === 0) {
        return [defaultLookupEnrichEntry()];
    }

    const rows = entries
        .map(item => {
            const valueType = String(item?.valueType || lookupEnrichEntryValueType(item?.value) || "STRING");
            return {
                key: item?.key == null ? "" : String(item.key),
                value: lookupEnrichEntryDisplayValue(item?.value, valueType),
                valueType
            };
        })
        .filter(item => item.key || item.value);
    return rows.length > 0 ? rows : [defaultLookupEnrichEntry()];
}

function renderLookupEnrichEntries(entries) {
    const container = byId("lookup-enrich-entry-list");
    const template = byId("lookup-enrich-entry-template");
    if (!container || !template) {
        return;
    }

    container.innerHTML = "";
    const normalizedRows = normalizeLookupEnrichEntries(entries);
    const showRemoveButton = normalizedRows.length > 1;
    normalizedRows.forEach(item => {
        const fragment = template.content.cloneNode(true);
        const keyInput = fragment.querySelector("[data-role='lookup-enrich-entry-key']");
        const valueInput = fragment.querySelector("[data-role='lookup-enrich-entry-value']");
        const typeSelect = fragment.querySelector("[data-role='lookup-enrich-entry-value-type']");
        const removeButton = fragment.querySelector("[data-role='remove-lookup-enrich-entry']");
        if (keyInput) {
            keyInput.value = item.key;
        }
        if (valueInput) {
            valueInput.value = item.value;
        }
        if (typeSelect) {
            typeSelect.value = item.valueType || "STRING";
        }
        if (removeButton) {
            removeButton.classList.toggle("hidden", !showRemoveButton);
        }
        container.appendChild(fragment);
    });
    refreshStudioIcons();
}

function collectLookupEnrichEntries() {
    const container = byId("lookup-enrich-entry-list");
    if (!container) {
        return [defaultLookupEnrichEntry()];
    }

    const rows = Array.from(container.querySelectorAll("[data-role='lookup-enrich-entry-item']"))
        .map(item => ({
            key: item.querySelector("[data-role='lookup-enrich-entry-key']")?.value?.trim?.() || "",
            value: item.querySelector("[data-role='lookup-enrich-entry-value']")?.value?.trim?.() || "",
            valueType: item.querySelector("[data-role='lookup-enrich-entry-value-type']")?.value || "STRING"
        }))
        .filter(item => item.key || item.value);
    return rows.length > 0
        ? rows.map(item => ({ ...item, value: lookupEnrichTypedValue(item.value, item.valueType || "STRING") }))
        : [defaultLookupEnrichEntry()];
}

function defaultLookupJoinField() {
    return { name: "", value: "", valueType: "STRING" };
}

function defaultLookupJoinEntry() {
    return { key: "", fields: [defaultLookupJoinField()] };
}

function lookupJoinFieldValueType(value) {
    if (typeof value === "boolean") {
        return "BOOLEAN";
    }
    if (typeof value === "number") {
        return "NUMBER";
    }
    if (value != null && typeof value === "object") {
        return "JSON";
    }
    return "STRING";
}

function lookupJoinFieldDisplayValue(value, valueType) {
    if (value == null) {
        return "";
    }
    if (valueType === "JSON" && typeof value === "object") {
        return JSON.stringify(value);
    }
    return String(value);
}

function lookupJoinTypedValue(value, valueType) {
    const textValue = String(value ?? "");
    switch (valueType) {
        case "NUMBER": {
            const numberValue = Number(textValue);
            return Number.isFinite(numberValue) ? numberValue : textValue;
        }
        case "BOOLEAN":
            return textValue.trim().toLowerCase() === "true";
        case "JSON":
            return parseJsonValue(textValue, textValue);
        case "STRING":
        default:
            return textValue;
    }
}

function normalizeLookupJoinFields(fields) {
    if (Array.isArray(fields)) {
        const rows = fields
            .map(field => {
                const valueType = String(field?.valueType || lookupJoinFieldValueType(field?.value) || "STRING");
                return {
                    name: field?.name == null ? "" : String(field.name),
                    value: lookupJoinFieldDisplayValue(field?.value, valueType),
                    valueType
                };
            })
            .filter(field => field.name || field.value);
        return rows.length > 0 ? rows : [defaultLookupJoinField()];
    }

    if (fields && typeof fields === "object") {
        const rows = Object.entries(fields).map(([name, value]) => {
            const valueType = lookupJoinFieldValueType(value);
            return {
                name,
                value: lookupJoinFieldDisplayValue(value, valueType),
                valueType
            };
        });
        return rows.length > 0 ? rows : [defaultLookupJoinField()];
    }

    return [defaultLookupJoinField()];
}

function normalizeLookupJoinEntries(entries) {
    if (!Array.isArray(entries) || entries.length === 0) {
        return [defaultLookupJoinEntry()];
    }

    const rows = entries
        .map(item => ({
            key: item?.key == null ? "" : String(item.key),
            fields: normalizeLookupJoinFields(item?.fields)
        }))
        .filter(item => item.key || item.fields.some(field => field.name || field.value));
    return rows.length > 0 ? rows : [defaultLookupJoinEntry()];
}

function renderLookupJoinEntries(entries) {
    const container = byId("lookup-join-entry-list");
    const template = byId("lookup-join-entry-template");
    const fieldTemplate = byId("lookup-join-field-template");
    if (!container || !template || !fieldTemplate) {
        return;
    }

    container.innerHTML = "";
    const normalizedEntries = normalizeLookupJoinEntries(entries);
    const showRemoveEntryButton = normalizedEntries.length > 1;
    normalizedEntries.forEach(entry => {
        const fragment = template.content.cloneNode(true);
        const keyInput = fragment.querySelector("[data-role='lookup-join-entry-key']");
        const fieldList = fragment.querySelector("[data-role='lookup-join-field-list']");
        const removeEntryButton = fragment.querySelector("[data-role='remove-lookup-join-entry']");
        if (keyInput) {
            keyInput.value = entry.key;
        }
        if (removeEntryButton) {
            removeEntryButton.classList.toggle("hidden", !showRemoveEntryButton);
        }
        if (fieldList) {
            const showRemoveFieldButton = entry.fields.length > 1;
            entry.fields.forEach(field => {
                const fieldFragment = fieldTemplate.content.cloneNode(true);
                const nameInput = fieldFragment.querySelector("[data-role='lookup-join-field-name']");
                const valueInput = fieldFragment.querySelector("[data-role='lookup-join-field-value']");
                const typeSelect = fieldFragment.querySelector("[data-role='lookup-join-field-type']");
                const removeFieldButton = fieldFragment.querySelector("[data-role='remove-lookup-join-field']");
                if (nameInput) {
                    nameInput.value = field.name;
                }
                if (valueInput) {
                    valueInput.value = field.value;
                }
                if (typeSelect) {
                    typeSelect.value = field.valueType || "STRING";
                }
                if (removeFieldButton) {
                    removeFieldButton.classList.toggle("hidden", !showRemoveFieldButton);
                }
                fieldList.appendChild(fieldFragment);
            });
        }
        container.appendChild(fragment);
    });
    refreshStudioIcons();
}

function collectLookupJoinEntryRows() {
    const container = byId("lookup-join-entry-list");
    if (!container) {
        return [defaultLookupJoinEntry()];
    }

    const rows = Array.from(container.querySelectorAll("[data-role='lookup-join-entry-item']"))
        .map(item => ({
            key: item.querySelector("[data-role='lookup-join-entry-key']")?.value?.trim?.() || "",
            fields: Array.from(item.querySelectorAll("[data-role='lookup-join-field-item']"))
                .map(fieldItem => ({
                    name: fieldItem.querySelector("[data-role='lookup-join-field-name']")?.value?.trim?.() || "",
                    value: fieldItem.querySelector("[data-role='lookup-join-field-value']")?.value || "",
                    valueType: fieldItem.querySelector("[data-role='lookup-join-field-type']")?.value || "STRING"
                }))
        }))
        .filter(item => item.key || item.fields.some(field => field.name || field.value));
    return rows.length > 0 ? rows : [defaultLookupJoinEntry()];
}

function collectLookupJoinEntries() {
    const rows = collectLookupJoinEntryRows()
        .map(item => {
            const fields = item.fields.reduce((result, field) => {
                if (!field.name) {
                    return result;
                }
                result[field.name] = lookupJoinTypedValue(field.value, field.valueType || "STRING");
                return result;
            }, {});
            return { key: item.key, fields };
        })
        .filter(item => item.key || Object.keys(item.fields).length > 0);
    return rows.length > 0 ? rows : [{ key: "", fields: {} }];
}

function appendLookupJoinEntry() {
    const nextRows = collectLookupJoinEntryRows();
    nextRows.push(defaultLookupJoinEntry());
    renderLookupJoinEntries(nextRows);
}

function removeLookupJoinEntry(index) {
    const nextRows = collectLookupJoinEntryRows().filter((_, rowIndex) => rowIndex !== index);
    renderLookupJoinEntries(nextRows.length > 0 ? nextRows : [defaultLookupJoinEntry()]);
}

function appendLookupJoinField(entryIndex) {
    const nextRows = collectLookupJoinEntryRows();
    const entry = nextRows[entryIndex];
    if (!entry) {
        return;
    }
    entry.fields.push(defaultLookupJoinField());
    renderLookupJoinEntries(nextRows);
}

function removeLookupJoinField(entryIndex, fieldIndex) {
    const nextRows = collectLookupJoinEntryRows();
    const entry = nextRows[entryIndex];
    if (!entry) {
        return;
    }
    entry.fields = entry.fields.filter((_, rowIndex) => rowIndex !== fieldIndex);
    if (entry.fields.length === 0) {
        entry.fields = [defaultLookupJoinField()];
    }
    renderLookupJoinEntries(nextRows);
}

function updateLookupJoinTypeUI(joinType) {
    const isInnerJoin = joinType === "INNER";
    byId("lookup-join-missing-strategy-wrapper")?.classList.toggle("hidden", isInnerJoin);
}

function normalizeDataQualityRules(rules) {
    if (!Array.isArray(rules) || rules.length === 0) {
        return [defaultDataQualityRule()];
    }

    const rows = rules.map(item => ({
        field: item?.field == null ? "" : String(item.field),
        ruleType: item?.ruleType == null ? "NOT_NULL" : String(item.ruleType || "NOT_NULL"),
        valueType: item?.valueType == null ? "STRING" : String(item.valueType || "STRING"),
        min: item?.min == null ? "" : String(item.min),
        max: item?.max == null ? "" : String(item.max),
        minLength: item?.minLength == null ? "" : String(item.minLength),
        maxLength: item?.maxLength == null ? "" : String(item.maxLength),
        enumValues: Array.isArray(item?.enumValues) ? item.enumValues.join(",") : String(item?.enumValues || ""),
        pattern: item?.pattern == null ? "" : String(item.pattern),
        ruleName: String(item?.ruleName ?? ""),
        customMessage: item?.customMessage == null ? "" : String(item.customMessage)
    })).filter(item => item.field || item.ruleType || item.valueType || item.min || item.max || item.minLength || item.maxLength || item.enumValues || item.pattern || item.customMessage);
    return rows.length > 0 ? rows : [defaultDataQualityRule()];
}

function updateDataQualityRuleUI(item) {
    if (!item) {
        return;
    }
    const ruleType = item.querySelector("[data-role='data-quality-rule-kind']")?.value || "NOT_NULL";
    item.querySelector("[data-role='data-quality-value-type-wrapper']")?.classList.toggle("hidden", ruleType !== "TYPE");
    item.querySelector("[data-role='data-quality-range-wrapper']")?.classList.toggle("hidden", ruleType !== "RANGE");
    item.querySelector("[data-role='data-quality-length-wrapper']")?.classList.toggle("hidden", ruleType !== "LENGTH");
    item.querySelector("[data-role='data-quality-enum-wrapper']")?.classList.toggle("hidden", ruleType !== "ENUM");
    item.querySelector("[data-role='data-quality-regex-wrapper']")?.classList.toggle("hidden", ruleType !== "REGEX");
}

function updateDataQualityModeUI(mode) {
    byId("data-quality-error-field-wrapper")?.classList.toggle("hidden", mode !== "MARK_ERROR" && mode !== "DIRTY_PORT");
}

function renderDataQualityRules(rules) {
    const container = byId("data-quality-rule-list");
    const template = byId("data-quality-rule-template");
    if (!container || !template) {
        return;
    }

    container.innerHTML = "";
    const normalizedRules = normalizeDataQualityRules(rules);
    const showRemoveButton = normalizedRules.length > 1;
    normalizedRules.forEach(item => {
        const fragment = template.content.cloneNode(true);
        const fieldInput = fragment.querySelector("[data-role='data-quality-rule-field']");
        const ruleTypeSelect = fragment.querySelector("[data-role='data-quality-rule-kind']");
        const valueTypeSelect = fragment.querySelector("[data-role='data-quality-rule-value-type']");
        const minInput = fragment.querySelector("[data-role='data-quality-rule-min']");
        const maxInput = fragment.querySelector("[data-role='data-quality-rule-max']");
        const minLengthInput = fragment.querySelector("[data-role='data-quality-rule-min-length']");
        const maxLengthInput = fragment.querySelector("[data-role='data-quality-rule-max-length']");
        const enumInput = fragment.querySelector("[data-role='data-quality-rule-enum-values']");
        const patternInput = fragment.querySelector("[data-role='data-quality-rule-pattern']");
        fragment.querySelector("[data-role='data-quality-rule-name']").value = item.ruleName || "";
        const customMessageInput = fragment.querySelector("[data-role='data-quality-rule-message']");
        const removeButton = fragment.querySelector("[data-role='remove-data-quality-rule']");
        if (fieldInput) fieldInput.value = item.field || "";
        if (ruleTypeSelect) ruleTypeSelect.value = item.ruleType || "NOT_NULL";
        if (valueTypeSelect) valueTypeSelect.value = item.valueType || "STRING";
        if (minInput) minInput.value = item.min || "";
        if (maxInput) maxInput.value = item.max || "";
        if (minLengthInput) minLengthInput.value = item.minLength || "";
        if (maxLengthInput) maxLengthInput.value = item.maxLength || "";
        if (enumInput) enumInput.value = item.enumValues || "";
        if (patternInput) patternInput.value = item.pattern || "";
        if (customMessageInput) customMessageInput.value = item.customMessage || "";
        if (removeButton) {
            removeButton.classList.toggle("hidden", !showRemoveButton);
        }
        updateDataQualityRuleUI(fragment.querySelector("[data-role='data-quality-rule-item']"));
        container.appendChild(fragment);
    });
    refreshStudioIcons();
}

function collectDataQualityRules() {
    const container = byId("data-quality-rule-list");
    if (!container) {
        return [defaultDataQualityRule()];
    }

    const rows = Array.from(container.querySelectorAll("[data-role='data-quality-rule-item']"))
        .map(item => ({
            field: item.querySelector("[data-role='data-quality-rule-field']")?.value?.trim?.() || "",
            ruleType: item.querySelector("[data-role='data-quality-rule-kind']")?.value || "NOT_NULL",
            valueType: item.querySelector("[data-role='data-quality-rule-value-type']")?.value || "STRING",
            min: item.querySelector("[data-role='data-quality-rule-min']")?.value?.trim?.() || "",
            max: item.querySelector("[data-role='data-quality-rule-max']")?.value?.trim?.() || "",
            minLength: item.querySelector("[data-role='data-quality-rule-min-length']")?.value?.trim?.() || "",
            maxLength: item.querySelector("[data-role='data-quality-rule-max-length']")?.value?.trim?.() || "",
            enumValues: (item.querySelector("[data-role='data-quality-rule-enum-values']")?.value || "").trim(),
            pattern: item.querySelector("[data-role='data-quality-rule-pattern']")?.value?.trim?.() || "",
            ruleName: item.querySelector("[data-role='data-quality-rule-name']")?.value.trim() || "",
            customMessage: item.querySelector("[data-role='data-quality-rule-message']")?.value?.trim?.() || ""
        }))
        .filter(item => item.field || item.ruleType || item.valueType || item.min || item.max || item.minLength || item.maxLength || item.enumValues || item.pattern || item.customMessage);
    return rows.length > 0 ? rows : [defaultDataQualityRule()];
}

function appendDataQualityRule() {
    const nextRows = collectDataQualityRules();
    nextRows.push(defaultDataQualityRule());
    renderDataQualityRules(nextRows);
}

function removeDataQualityRule(index) {
    const nextRows = collectDataQualityRules().filter((_, rowIndex) => rowIndex !== index);
    renderDataQualityRules(nextRows.length > 0 ? nextRows : [defaultDataQualityRule()]);
}

function defaultTimeDeriveItem() {
    return { outputField: "", type: "DATE", pattern: "" };
}

function normalizeTimeDeriveItems(derivations) {
    if (!Array.isArray(derivations) || derivations.length === 0) {
        return [defaultTimeDeriveItem()];
    }

    const rows = derivations
        .map(item => ({
            outputField: item?.outputField == null ? "" : String(item.outputField).trim(),
            type: item?.type == null ? "DATE" : String(item.type).trim() || "DATE",
            pattern: item?.pattern == null ? "" : String(item.pattern).trim()
        }))
        .filter(item => item.outputField || item.pattern);
    return rows.length > 0 ? rows : [defaultTimeDeriveItem()];
}

function timeDeriveRequiresPattern(type) {
    return type === "FORMAT";
}

function updateTimeDeriveSourceFormatUI(sourceFormat) {
    byId("time-derive-source-pattern-wrapper")?.classList.toggle("hidden", sourceFormat !== "PATTERN");
}

function updateTimeDeriveDerivationUI(item) {
    const type = item.querySelector("[data-role='time-derive-type']")?.value || "DATE";
    item.querySelector("[data-role='time-derive-pattern-wrapper']")?.classList.toggle("hidden", !timeDeriveRequiresPattern(type));
}

function renderTimeDeriveItems(derivations) {
    const container = byId("time-derive-derivation-list");
    const template = byId("time-derive-derivation-template");
    if (!container || !template) {
        return;
    }

    container.innerHTML = "";
    const normalizedItems = normalizeTimeDeriveItems(derivations);
    const showRemoveButton = normalizedItems.length > 1;
    normalizedItems.forEach((item, index) => {
        const fragment = template.content.cloneNode(true);
        const outputFieldInput = fragment.querySelector("[data-role='time-derive-output-field']");
        const typeSelect = fragment.querySelector("[data-role='time-derive-type']");
        const patternInput = fragment.querySelector("[data-role='time-derive-pattern']");
        const moveUpButton = fragment.querySelector("[data-role='move-time-derive-up']");
        const moveDownButton = fragment.querySelector("[data-role='move-time-derive-down']");
        const removeButton = fragment.querySelector("[data-role='remove-time-derive']");
        if (outputFieldInput) {
            outputFieldInput.value = item.outputField;
        }
        if (typeSelect) {
            typeSelect.value = item.type || "DATE";
        }
        if (patternInput) {
            patternInput.value = item.pattern || "";
        }
        if (moveUpButton) {
            moveUpButton.disabled = index === 0;
        }
        if (moveDownButton) {
            moveDownButton.disabled = index === normalizedItems.length - 1;
        }
        if (removeButton) {
            removeButton.classList.toggle("hidden", !showRemoveButton);
        }
        container.appendChild(fragment);
        updateTimeDeriveDerivationUI(container.lastElementChild);
    });
    refreshStudioIcons();
}

function collectTimeDeriveItems() {
    const container = byId("time-derive-derivation-list");
    if (!container) {
        return [defaultTimeDeriveItem()];
    }

    const rows = Array.from(container.querySelectorAll("[data-role='time-derive-derivation-item']"))
        .map(item => {
            const outputField = item.querySelector("[data-role='time-derive-output-field']")?.value?.trim?.() || "";
            const type = item.querySelector("[data-role='time-derive-type']")?.value || "DATE";
            const pattern = item.querySelector("[data-role='time-derive-pattern']")?.value?.trim?.() || "";
            return { outputField, type, pattern: timeDeriveRequiresPattern(type) ? pattern : "" };
        })
        .filter(item => item.outputField || item.pattern);
    return rows.length > 0 ? rows : [defaultTimeDeriveItem()];
}

function appendTimeDeriveItem() {
    const derivations = collectTimeDeriveItems();
    derivations.push(defaultTimeDeriveItem());
    renderTimeDeriveItems(derivations);
}

function removeTimeDeriveItem(index) {
    const derivations = collectTimeDeriveItems().filter((_, itemIndex) => itemIndex !== index);
    renderTimeDeriveItems(derivations.length > 0 ? derivations : [defaultTimeDeriveItem()]);
}

function moveTimeDeriveItem(index, offset) {
    const derivations = collectTimeDeriveItems();
    const nextIndex = index + offset;
    if (nextIndex < 0 || nextIndex >= derivations.length) {
        return;
    }
    const [item] = derivations.splice(index, 1);
    derivations.splice(nextIndex, 0, item);
    renderTimeDeriveItems(derivations);
}

function appendLookupEnrichEntry(key = "", value = "", valueType = "STRING") {
    const nextRows = collectLookupEnrichEntries();
    nextRows.push({ key, value, valueType });
    renderLookupEnrichEntries(nextRows);
}

function removeLookupEnrichEntry(index) {
    const nextRows = collectLookupEnrichEntries().filter((_, rowIndex) => rowIndex !== index);
    renderLookupEnrichEntries(nextRows.length > 0 ? nextRows : [defaultLookupEnrichEntry()]);
}

function appendPruneFieldInput(field = "") {
    const nextRows = collectPruneFieldRows();
    nextRows.push({ field });
    renderPruneFieldRows(nextRows);
}

function removePruneFieldInput(index) {
    const nextRows = collectPruneFieldRows().filter((_, rowIndex) => rowIndex !== index);
    renderPruneFieldRows(nextRows);
}

function renderPruneFieldRows(rows) {
    const container = byId("prune-field-list");
    const template = byId("prune-field-item-template");
    if (!container || !template) {
        return;
    }

    container.innerHTML = "";
    const normalizedRows = Array.isArray(rows) && rows.length > 0 ? rows : [{ field: "" }];
    const showRemoveButton = normalizedRows.length > 1;
    normalizedRows.forEach(item => {
        const fragment = template.content.cloneNode(true);
        const fieldInput = fragment.querySelector("[data-role='prune-field-name']");
        const removeButton = fragment.querySelector("[data-role='remove-prune-field']");
        if (fieldInput) {
            fieldInput.value = item.field;
        }
        if (removeButton) {
            removeButton.classList.toggle("hidden", !showRemoveButton);
        }
        container.appendChild(fragment);
    });
    refreshStudioIcons();
}

function appendRenameMappingInput(sourceField = "", targetField = "") {
    const nextRows = collectRenameMappingRows();
    nextRows.push({ sourceField, targetField });
    renderRenameMappingRows(nextRows);
}

function removeRenameMappingInput(index) {
    const nextRows = collectRenameMappingRows().filter((_, rowIndex) => rowIndex !== index);
    renderRenameMappingRows(nextRows);
}

function renderRenameMappingRows(rows) {
    const container = byId("rename-mapping-list");
    const template = byId("rename-mapping-item-template");
    if (!container || !template) {
        return;
    }

    container.innerHTML = "";
    const normalizedRows = Array.isArray(rows) && rows.length > 0 ? rows : [{ sourceField: "", targetField: "" }];
    const showRemoveButton = normalizedRows.length > 1;
    normalizedRows.forEach(item => {
        const fragment = template.content.cloneNode(true);
        const sourceInput = fragment.querySelector("[data-role='rename-source-field']");
        const targetInput = fragment.querySelector("[data-role='rename-target-field']");
        const removeButton = fragment.querySelector("[data-role='remove-rename-mapping']");
        if (sourceInput) {
            sourceInput.value = item.sourceField;
        }
        if (targetInput) {
            targetInput.value = item.targetField;
        }
        if (removeButton) {
            removeButton.classList.toggle("hidden", !showRemoveButton);
        }
        container.appendChild(fragment);
    });
    refreshStudioIcons();
}

function normalizeAggregateItems(aggregations) {
    if (!Array.isArray(aggregations) || aggregations.length === 0) {
        return [{ function: "COUNT", field: "", outputField: "count" }];
    }

    const rows = aggregations
        .map(item => ({
            function: String(item?.function || "COUNT").toUpperCase(),
            field: item?.field == null ? "" : String(item.field),
            outputField: item?.outputField == null ? "" : String(item.outputField),
            sortField: item?.sortField == null ? "" : String(item.sortField),
            sortDirection: String(item?.sortDirection || "DESC").toUpperCase(),
            limit: item?.limit == null ? 10 : Number(item.limit)
        }))
        .filter(item => item.function || item.field || item.outputField);
    return rows.length > 0 ? rows : [{ function: "COUNT", field: "", outputField: "count" }];
}

function renderAggregateItems(aggregations) {
    renderAggregateRows(normalizeAggregateItems(aggregations));
}

function collectAggregateItems() {
    const container = byId("aggregate-item-list");
    if (!container) {
        return [{ function: "COUNT", field: "", outputField: "count" }];
    }

    const rows = Array.from(container.querySelectorAll("[data-role='aggregate-item']"))
        .map(item => ({
            function: item.querySelector("[data-role='aggregate-function']")?.value || "COUNT",
            field: item.querySelector("[data-role='aggregate-field']")?.value?.trim?.() || "",
            outputField: item.querySelector("[data-role='aggregate-output-field']")?.value?.trim?.() || "",
            sortField: item.querySelector("[data-role='aggregate-sort-field']")?.value?.trim?.() || "",
            sortDirection: item.querySelector("[data-role='aggregate-sort-direction']")?.value || "DESC",
            limit: Number(item.querySelector("[data-role='aggregate-limit']")?.value || 10)
        }))
        .filter(item => item.function || item.field || item.outputField);
    return rows.length > 0 ? rows : [{ function: "COUNT", field: "", outputField: "count" }];
}

function appendAggregateItem() {
    const nextRows = collectAggregateItems();
    nextRows.push({ function: "COUNT", field: "", outputField: "", limit: 10 });
    renderAggregateRows(nextRows);
}

function removeAggregateItem(index) {
    const nextRows = collectAggregateItems().filter((_, rowIndex) => rowIndex !== index);
    renderAggregateRows(nextRows.length > 0 ? nextRows : [{ function: "COUNT", field: "", outputField: "count" }]);
}

function updateAggregateItemVisibility(item) {
    const functionValue = item.querySelector("[data-role='aggregate-function']")?.value || "COUNT";
    const isTopN = functionValue === "TOP_N";
    item.querySelector("[data-role='aggregate-field-wrapper']")?.classList.toggle("hidden", functionValue === "COUNT");
    item.querySelector("[data-role='aggregate-sort-field-wrapper']")?.classList.toggle("hidden", !isTopN);
    item.querySelector("[data-role='aggregate-sort-direction-wrapper']")?.classList.toggle("hidden", !isTopN);
    item.querySelector("[data-role='aggregate-limit-wrapper']")?.classList.toggle("hidden", !isTopN);
}

function renderAggregateRows(rows) {
    const container = byId("aggregate-item-list");
    const template = byId("aggregate-item-template");
    if (!container || !template) {
        return;
    }

    container.innerHTML = "";
    const normalizedRows = normalizeAggregateItems(rows);
    const showRemoveButton = normalizedRows.length > 1;
    normalizedRows.forEach(item => {
        const fragment = template.content.cloneNode(true);
        const functionSelect = fragment.querySelector("[data-role='aggregate-function']");
        const fieldInput = fragment.querySelector("[data-role='aggregate-field']");
        const outputInput = fragment.querySelector("[data-role='aggregate-output-field']");
        const sortFieldInput = fragment.querySelector("[data-role='aggregate-sort-field']");
        const sortDirectionSelect = fragment.querySelector("[data-role='aggregate-sort-direction']");
        const limitInput = fragment.querySelector("[data-role='aggregate-limit']");
        const removeButton = fragment.querySelector("[data-role='remove-aggregate-item']");
        if (functionSelect) {
            functionSelect.value = item.function || "COUNT";
        }
        if (fieldInput) {
            fieldInput.value = item.field || "";
        }
        if (outputInput) {
            outputInput.value = item.outputField || "";
        }
        if (sortFieldInput) {
            sortFieldInput.value = item.sortField || "";
        }
        if (sortDirectionSelect) {
            sortDirectionSelect.value = item.sortDirection || "DESC";
        }
        if (limitInput) {
            limitInput.value = item.limit || 10;
        }
        if (removeButton) {
            removeButton.classList.toggle("hidden", !showRemoveButton);
        }
        container.appendChild(fragment);
        updateAggregateItemVisibility(container.lastElementChild);
    });
    refreshStudioIcons();
}

function collectSourceSampleInputs() {
    const container = byId("source-sample-list");
    if (!container) {
        return [""];
    }

    const values = Array.from(container.querySelectorAll("[data-role='source-sample-input']"))
        .map(input => input.value ?? "");
    return values.length > 0 ? values : [""];
}

function appendSourceSampleInput(value = "") {
    const nextSamples = collectSourceSampleInputs();
    nextSamples.push(value);
    renderSourceSampleInputs(nextSamples);
}

function removeSourceSampleInput(index) {
    const nextSamples = collectSourceSampleInputs().filter((_, sampleIndex) => sampleIndex !== index);
    renderSourceSampleInputs(nextSamples.length > 0 ? nextSamples : [""]);
}

function normalizeRouteItems(routes) {
    if (!Array.isArray(routes) || routes.length === 0) {
        return [{ portId: "matched", condition: "" }];
    }

    const rows = routes
        .map(route => ({
            portId: route?.portId == null ? "" : String(route.portId).trim(),
            condition: route?.condition == null ? "" : String(route.condition).trim()
        }))
        .filter(route => route.portId || route.condition);
    return rows.length > 0 ? rows : [{ portId: "matched", condition: "" }];
}

function renderRouteItems(routes) {
    const container = byId("route-rule-list");
    const template = byId("route-rule-template");
    if (!container || !template) {
        return;
    }

    container.innerHTML = "";
    const normalizedRoutes = normalizeRouteItems(routes);
    const showRemoveButton = normalizedRoutes.length > 1;
    normalizedRoutes.forEach((route, index) => {
        const fragment = template.content.cloneNode(true);
        const portInput = fragment.querySelector("[data-role='route-port-id']");
        const conditionInput = fragment.querySelector("[data-role='route-condition']");
        const moveUpButton = fragment.querySelector("[data-role='move-route-up']");
        const moveDownButton = fragment.querySelector("[data-role='move-route-down']");
        const removeButton = fragment.querySelector("[data-role='remove-route']");
        if (portInput) {
            portInput.value = route.portId;
        }
        if (conditionInput) {
            conditionInput.value = route.condition;
        }
        if (moveUpButton) {
            moveUpButton.disabled = index === 0;
        }
        if (moveDownButton) {
            moveDownButton.disabled = index === normalizedRoutes.length - 1;
        }
        if (removeButton) {
            removeButton.classList.toggle("hidden", !showRemoveButton);
        }
        container.appendChild(fragment);
    });
    refreshStudioIcons();
}

function collectRouteItems() {
    const container = byId("route-rule-list");
    if (!container) {
        return [{ portId: "matched", condition: "" }];
    }

    const rows = Array.from(container.querySelectorAll("[data-role='route-rule-item']"))
        .map(item => ({
            portId: item.querySelector("[data-role='route-port-id']")?.value?.trim?.() || "",
            condition: item.querySelector("[data-role='route-condition']")?.value?.trim?.() || ""
        }))
        .filter(route => route.portId || route.condition);
    return rows.length > 0 ? rows : [{ portId: "matched", condition: "" }];
}

function appendRouteItem() {
    const routes = collectRouteItems();
    routes.push({ portId: "", condition: "" });
    renderRouteItems(routes);
}

function removeRouteItem(index) {
    const routes = collectRouteItems().filter((_, routeIndex) => routeIndex !== index);
    renderRouteItems(routes.length > 0 ? routes : [{ portId: "matched", condition: "" }]);
}

function moveRouteItem(index, offset) {
    const routes = collectRouteItems();
    const nextIndex = index + offset;
    if (nextIndex < 0 || nextIndex >= routes.length) {
        return;
    }
    const [route] = routes.splice(index, 1);
    routes.splice(nextIndex, 0, route);
    renderRouteItems(routes);
}

function defaultMaskHashRule() {
    return { sourceField: "", targetField: "", action: "MASK", algorithm: "SHA256", salt: "", maskChar: "*", keepFirst: 3, keepLast: 4 };
}

function normalizeMaskHashAction(action) {
    return action === "HASH" ? "HASH" : "MASK";
}

function normalizeMaskHashRules(rules) {
    if (!Array.isArray(rules) || rules.length === 0) {
        return [defaultMaskHashRule()];
    }

    const rows = rules
        .map(rule => ({
            sourceField: rule?.sourceField == null ? "" : String(rule.sourceField).trim(),
            targetField: rule?.targetField == null ? "" : String(rule.targetField).trim(),
            action: normalizeMaskHashAction(rule?.action),
            algorithm: rule?.algorithm == null ? "SHA256" : String(rule.algorithm).trim() || "SHA256",
            salt: rule?.salt == null ? "" : String(rule.salt),
            maskChar: rule?.maskChar == null ? "*" : String(rule.maskChar || "*").slice(0, 1),
            keepFirst: rule?.keepFirst == null ? 3 : rule.keepFirst,
            keepLast: rule?.keepLast == null ? 4 : rule.keepLast
        }))
        .filter(rule => rule.sourceField || rule.targetField);
    return rows.length > 0 ? rows : [defaultMaskHashRule()];
}

function updateMaskHashActionUI(item) {
    const action = item.querySelector("[data-role='mask-hash-action']")?.value || "MASK";
    item.querySelector("[data-role='mask-hash-mask-fields']")?.classList.toggle("hidden", action !== "MASK");
    item.querySelector("[data-role='mask-hash-hash-fields']")?.classList.toggle("hidden", action !== "HASH");
}

function renderMaskHashRules(rules) {
    const container = byId("mask-hash-rule-list");
    const template = byId("mask-hash-rule-template");
    if (!container || !template) {
        return;
    }

    container.innerHTML = "";
    const normalizedRules = normalizeMaskHashRules(rules);
    const showRemoveButton = normalizedRules.length > 1;
    normalizedRules.forEach((rule, index) => {
        const fragment = template.content.cloneNode(true);
        const sourceFieldInput = fragment.querySelector("[data-role='mask-hash-source-field']");
        const targetFieldInput = fragment.querySelector("[data-role='mask-hash-target-field']");
        const actionSelect = fragment.querySelector("[data-role='mask-hash-action']");
        const maskCharInput = fragment.querySelector("[data-role='mask-hash-mask-char']");
        const keepFirstInput = fragment.querySelector("[data-role='mask-hash-keep-first']");
        const keepLastInput = fragment.querySelector("[data-role='mask-hash-keep-last']");
        const algorithmSelect = fragment.querySelector("[data-role='mask-hash-algorithm']");
        const saltInput = fragment.querySelector("[data-role='mask-hash-salt']");
        const moveUpButton = fragment.querySelector("[data-role='move-mask-hash-up']");
        const moveDownButton = fragment.querySelector("[data-role='move-mask-hash-down']");
        const removeButton = fragment.querySelector("[data-role='remove-mask-hash']");
        if (sourceFieldInput) {
            sourceFieldInput.value = rule.sourceField;
        }
        if (targetFieldInput) {
            targetFieldInput.value = rule.targetField;
        }
        if (actionSelect) {
            actionSelect.value = rule.action;
        }
        if (maskCharInput) {
            maskCharInput.value = rule.maskChar || "*";
        }
        if (keepFirstInput) {
            keepFirstInput.value = rule.keepFirst;
        }
        if (keepLastInput) {
            keepLastInput.value = rule.keepLast;
        }
        if (algorithmSelect) {
            algorithmSelect.value = rule.algorithm || "SHA256";
        }
        if (saltInput) {
            saltInput.value = rule.salt || "";
        }
        if (moveUpButton) {
            moveUpButton.disabled = index === 0;
        }
        if (moveDownButton) {
            moveDownButton.disabled = index === normalizedRules.length - 1;
        }
        if (removeButton) {
            removeButton.classList.toggle("hidden", !showRemoveButton);
        }
        container.appendChild(fragment);
        updateMaskHashActionUI(container.lastElementChild);
    });
    refreshStudioIcons();
}

function collectMaskHashRules() {
    const container = byId("mask-hash-rule-list");
    if (!container) {
        return [defaultMaskHashRule()];
    }

    const rows = Array.from(container.querySelectorAll("[data-role='mask-hash-rule-item']"))
        .map(item => {
            const sourceField = item.querySelector("[data-role='mask-hash-source-field']")?.value?.trim?.() || "";
            const targetField = item.querySelector("[data-role='mask-hash-target-field']")?.value?.trim?.() || "";
            const action = normalizeMaskHashAction(item.querySelector("[data-role='mask-hash-action']")?.value || "MASK");
            const algorithm = item.querySelector("[data-role='mask-hash-algorithm']")?.value || "SHA256";
            const salt = item.querySelector("[data-role='mask-hash-salt']")?.value || "";
            const maskChar = item.querySelector("[data-role='mask-hash-mask-char']")?.value || "";
            const keepFirstValue = item.querySelector("[data-role='mask-hash-keep-first']")?.value?.trim?.() || "";
            const keepLastValue = item.querySelector("[data-role='mask-hash-keep-last']")?.value?.trim?.() || "";
            if (action === "HASH") {
                return { sourceField, targetField, action, algorithm, salt };
            }
            return {
                sourceField,
                targetField,
                action,
                maskChar,
                keepFirst: keepFirstValue === "" ? "" : Number(keepFirstValue),
                keepLast: keepLastValue === "" ? "" : Number(keepLastValue)
            };
        })
        .filter(rule => rule.sourceField || rule.targetField);
    return rows.length > 0 ? rows : [defaultMaskHashRule()];
}

function appendMaskHashRule() {
    const rules = collectMaskHashRules();
    rules.push(defaultMaskHashRule());
    renderMaskHashRules(rules);
}

function removeMaskHashRule(index) {
    const rules = collectMaskHashRules().filter((_, ruleIndex) => ruleIndex !== index);
    renderMaskHashRules(rules.length > 0 ? rules : [defaultMaskHashRule()]);
}

function moveMaskHashRule(index, offset) {
    const rules = collectMaskHashRules();
    const nextIndex = index + offset;
    if (nextIndex < 0 || nextIndex >= rules.length) {
        return;
    }
    const [rule] = rules.splice(index, 1);
    rules.splice(nextIndex, 0, rule);
    renderMaskHashRules(rules);
}

function caseValueMode(item) {
    if (item?.valueMode) {
        return item.valueMode;
    }
    return Object.prototype.hasOwnProperty.call(item || {}, "expression") ? "EXPRESSION" : "VALUE";
}

function normalizeCaseWhenItems(cases) {
    if (!Array.isArray(cases) || cases.length === 0) {
        return [{ condition: "", valueMode: "VALUE", value: "", expression: "" }];
    }

    const rows = cases
        .map(item => ({
            condition: item?.condition == null ? "" : String(item.condition).trim(),
            valueMode: caseValueMode(item),
            value: item?.value == null ? "" : String(item.value),
            expression: item?.expression == null ? "" : String(item.expression).trim()
        }))
        .filter(item => item.condition || item.value || item.expression);
    return rows.length > 0 ? rows : [{ condition: "", valueMode: "VALUE", value: "", expression: "" }];
}

function updateCaseWhenValueModeUI(item) {
    const mode = item.querySelector("[data-role='case-when-value-mode']")?.value || "VALUE";
    item.querySelector("[data-role='case-when-value-wrapper']")?.classList.toggle("hidden", mode !== "VALUE");
    item.querySelector("[data-role='case-when-expression-wrapper']")?.classList.toggle("hidden", mode !== "EXPRESSION");
}

function renderCaseWhenItems(cases) {
    const container = byId("case-when-rule-list");
    const template = byId("case-when-rule-template");
    if (!container || !template) {
        return;
    }

    container.innerHTML = "";
    const normalizedCases = normalizeCaseWhenItems(cases);
    const showRemoveButton = normalizedCases.length > 1;
    normalizedCases.forEach((item, index) => {
        const fragment = template.content.cloneNode(true);
        const conditionInput = fragment.querySelector("[data-role='case-when-condition']");
        const modeSelect = fragment.querySelector("[data-role='case-when-value-mode']");
        const valueInput = fragment.querySelector("[data-role='case-when-value']");
        const expressionInput = fragment.querySelector("[data-role='case-when-expression']");
        const moveUpButton = fragment.querySelector("[data-role='move-case-when-up']");
        const moveDownButton = fragment.querySelector("[data-role='move-case-when-down']");
        const removeButton = fragment.querySelector("[data-role='remove-case-when']");
        if (conditionInput) {
            conditionInput.value = item.condition;
        }
        if (modeSelect) {
            modeSelect.value = item.valueMode || "VALUE";
        }
        if (valueInput) {
            valueInput.value = item.value || "";
        }
        if (expressionInput) {
            expressionInput.value = item.expression || "";
        }
        if (moveUpButton) {
            moveUpButton.disabled = index === 0;
        }
        if (moveDownButton) {
            moveDownButton.disabled = index === normalizedCases.length - 1;
        }
        if (removeButton) {
            removeButton.classList.toggle("hidden", !showRemoveButton);
        }
        container.appendChild(fragment);
        updateCaseWhenValueModeUI(container.lastElementChild);
    });
    refreshStudioIcons();
}

function collectCaseWhenItems() {
    const container = byId("case-when-rule-list");
    if (!container) {
        return [{ condition: "", value: "" }];
    }

    const rows = Array.from(container.querySelectorAll("[data-role='case-when-rule-item']"))
        .map(item => {
            const condition = item.querySelector("[data-role='case-when-condition']")?.value?.trim?.() || "";
            const valueMode = item.querySelector("[data-role='case-when-value-mode']")?.value || "VALUE";
            const value = item.querySelector("[data-role='case-when-value']")?.value || "";
            const expression = item.querySelector("[data-role='case-when-expression']")?.value?.trim?.() || "";
            return valueMode === "EXPRESSION"
                    ? { condition, expression }
                    : { condition, value };
        })
        .filter(item => item.condition || item.value || item.expression);
    return rows.length > 0 ? rows : [{ condition: "", value: "" }];
}

function appendCaseWhenItem() {
    const cases = collectCaseWhenItems();
    cases.push({ condition: "", value: "" });
    renderCaseWhenItems(cases);
}

function removeCaseWhenItem(index) {
    const cases = collectCaseWhenItems().filter((_, caseIndex) => caseIndex !== index);
    renderCaseWhenItems(cases.length > 0 ? cases : [{ condition: "", value: "" }]);
}

function moveCaseWhenItem(index, offset) {
    const cases = collectCaseWhenItems();
    const nextIndex = index + offset;
    if (nextIndex < 0 || nextIndex >= cases.length) {
        return;
    }
    const [item] = cases.splice(index, 1);
    cases.splice(nextIndex, 0, item);
    renderCaseWhenItems(cases);
}

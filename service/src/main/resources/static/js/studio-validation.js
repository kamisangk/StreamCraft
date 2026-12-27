function isPositiveNumber(value) {
    const numericValue = Number(value);
    return Number.isFinite(numericValue) && numericValue > 0;
}

function isNonNegativeNumber(value) {
    const numericValue = Number(value);
    return Number.isFinite(numericValue) && numericValue >= 0;
}

function isIntegerNumber(value) {
    const numericValue = Number(value);
    return Number.isInteger(numericValue);
}

function validateAggregateConfig(node) {
    const config = node.config || {};
    const nodeName = nodeDisplayTitle(node);
    if (config.mode === "GROUPED" && (!Array.isArray(config.groupBy) || config.groupBy.length === 0)) {
        return { ok: false, message: t("studio.validation.aggregate.groupByRequired", "{0}: grouped aggregates require at least one group-by field.", [nodeName]) };
    }
    if (!Array.isArray(config.aggregations) || config.aggregations.length === 0) {
        return { ok: false, message: t("studio.validation.aggregate.aggregationsRequired", "{0}: add at least one aggregation.", [nodeName]) };
    }

    for (const aggregation of config.aggregations) {
        if (!aggregation.outputField) {
            return { ok: false, message: t("studio.validation.aggregate.outputFieldRequired", "{0}: every aggregation needs an output field.", [nodeName]) };
        }
        if (aggregation.function !== "COUNT" && !aggregation.field) {
            return { ok: false, message: t("studio.validation.aggregate.aggregationFieldRequired", "{0}: {1} requires an input field.", [nodeName, aggregation.function || "AGGREGATION"]) };
        }
        if (aggregation.function === "TOP_N" && !isPositiveNumber(aggregation.limit || 10)) {
            return { ok: false, message: t("studio.validation.aggregate.limitPositive", "{0}: TOP_N limit must be greater than 0.", [nodeName]) };
        }
    }

    if (config.windowType === "COUNT" && !isPositiveNumber(config.countWindowSize)) {
        return { ok: false, message: t("studio.validation.aggregate.countWindowSizePositive", "{0}: count window size must be greater than 0.", [nodeName]) };
    }
    if (config.windowType === "COUNT" && !isIntegerNumber(config.countWindowSize)) {
        return { ok: false, message: t("studio.validation.aggregate.countWindowSizeInteger", "{0}: count window size must be a valid integer.", [nodeName]) };
    }
    if (config.windowType !== "COUNT" && !isPositiveNumber(config.windowSize)) {
        return { ok: false, message: t("studio.validation.aggregate.windowSizePositive", "{0}: time window size must be greater than 0.", [nodeName]) };
    }
    if (config.windowType !== "COUNT" && !isIntegerNumber(config.windowSize)) {
        return { ok: false, message: t("studio.validation.aggregate.windowSizeInteger", "{0}: time window size must be a valid integer.", [nodeName]) };
    }
    if (config.windowType === "SLIDING_TIME" && !isPositiveNumber(config.windowSlide)) {
        return { ok: false, message: t("studio.validation.aggregate.windowSlidePositive", "{0}: sliding window interval must be greater than 0.", [nodeName]) };
    }
    if (config.windowType === "SLIDING_TIME" && !isIntegerNumber(config.windowSlide)) {
        return { ok: false, message: t("studio.validation.aggregate.windowSlideInteger", "{0}: sliding window interval must be a valid integer.", [nodeName]) };
    }
    if (config.windowType === "SLIDING_TIME" && Number(config.windowSlide) > Number(config.windowSize)) {
        return { ok: false, message: t("studio.validation.aggregate.windowSlideMaxWindowSize", "{0}: sliding window interval must be less than or equal to the window size.", [nodeName]) };
    }
    if (config.timeMode === "EVENT_TIME" && config.windowType !== "COUNT" && !isNonNegativeNumber(config.watermarkDelay)) {
        return { ok: false, message: t("studio.validation.aggregate.watermarkDelayNonNegative", "{0}: watermark delay must be greater than or equal to 0.", [nodeName]) };
    }
    if (config.timeMode === "EVENT_TIME" && config.windowType !== "COUNT" && !isIntegerNumber(config.watermarkDelay)) {
        return { ok: false, message: t("studio.validation.aggregate.watermarkDelayInteger", "{0}: watermark delay must be a valid integer.", [nodeName]) };
    }

    return { ok: true };
}

function validateDeduplicateConfig(node) {
    const config = node.config || {};
    const nodeName = nodeDisplayTitle(node);
    if (!Array.isArray(config.keyFields) || config.keyFields.length === 0) {
        return { ok: false, message: t("studio.validation.deduplicate.keyFieldsRequired", "{0}: add at least one deduplicate key field.", [nodeName]) };
    }
    const timeMode = config.timeMode || "PROCESSING_TIME";
    if (!["PROCESSING_TIME", "EVENT_TIME"].includes(timeMode)) {
        return { ok: false, message: t("studio.validation.deduplicate.timeModeUnsupported", "{0}: time mode must be PROCESSING_TIME or EVENT_TIME.", [nodeName]) };
    }
    if (timeMode === "PROCESSING_TIME") {
        if (!isPositiveNumber(config.ttlSeconds)) {
            return { ok: false, message: t("studio.validation.deduplicate.ttlSecondsPositive", "{0}: TTL seconds must be greater than 0.", [nodeName]) };
        }
        if (!isIntegerNumber(config.ttlSeconds)) {
            return { ok: false, message: t("studio.validation.deduplicate.ttlSecondsInteger", "{0}: TTL seconds must be a valid integer.", [nodeName]) };
        }
        if (!["FIRST", "LAST"].includes(config.keepStrategy || "FIRST")) {
            return { ok: false, message: t("studio.validation.deduplicate.keepStrategyUnsupported", "{0}: processing-time keep strategy must be FIRST or LAST.", [nodeName]) };
        }
    } else {
        if (!String(config.eventTimeField || "").trim()) {
            return { ok: false, message: t("studio.validation.deduplicate.eventTimeFieldRequired", "{0}: event time field is required.", [nodeName]) };
        }
        if (!isPositiveNumber(config.windowSeconds)) {
            return { ok: false, message: t("studio.validation.deduplicate.windowSecondsPositive", "{0}: window seconds must be greater than 0.", [nodeName]) };
        }
        if (!isIntegerNumber(config.windowSeconds)) {
            return { ok: false, message: t("studio.validation.deduplicate.windowSecondsInteger", "{0}: window seconds must be a valid integer.", [nodeName]) };
        }
        if (!isNonNegativeNumber(config.watermarkDelaySeconds)) {
            return { ok: false, message: t("studio.validation.deduplicate.watermarkDelaySecondsNonNegative", "{0}: watermark delay seconds must be greater than or equal to 0.", [nodeName]) };
        }
        if (!isIntegerNumber(config.watermarkDelaySeconds)) {
            return { ok: false, message: t("studio.validation.deduplicate.watermarkDelaySecondsInteger", "{0}: watermark delay seconds must be a valid integer.", [nodeName]) };
        }
        if (!["FIRST", "LAST", "EVENT_TIME_LATEST"].includes(config.keepStrategy || "EVENT_TIME_LATEST")) {
            return { ok: false, message: t("studio.validation.deduplicate.keepStrategyUnsupported", "{0}: event-time keep strategy must be FIRST, LAST, or EVENT_TIME_LATEST.", [nodeName]) };
        }
        if (!["DISCARD", "FAIL"].includes(config.lateDataStrategy || "DISCARD")) {
            return { ok: false, message: t("studio.validation.deduplicate.lateDataStrategyUnsupported", "{0}: late data strategy must be DISCARD or FAIL.", [nodeName]) };
        }
    }
    if ((config.duplicateStrategy || "DISCARD") !== "DISCARD") {
        return { ok: false, message: t("studio.validation.deduplicate.duplicateStrategyUnsupported", "{0}: duplicate strategy must be DISCARD.", [nodeName]) };
    }
    return { ok: true };
}

function validateTimeDeriveConfig(node) {
    const config = node.config || {};
    const nodeName = nodeDisplayTitle(node);
    if (!String(config.sourceField || "").trim()) {
        return { ok: false, message: t("studio.validation.timeDerive.sourceFieldRequired", "{0}: source field is required.", [nodeName]) };
    }
    if ((config.sourceFormat || "AUTO") === "PATTERN" && !String(config.sourcePattern || "").trim()) {
        return { ok: false, message: t("studio.validation.timeDerive.patternRequired", "{0}: pattern is required for PATTERN source format and FORMAT derivations.", [nodeName]) };
    }
    if (!Array.isArray(config.derivations) || config.derivations.length === 0) {
        return { ok: false, message: t("studio.validation.timeDerive.derivationsRequired", "{0}: add at least one derivation.", [nodeName]) };
    }
    const seenFields = new Set();
    for (const derivation of config.derivations) {
        const outputField = String(derivation?.outputField || "").trim();
        if (!outputField) {
            return { ok: false, message: t("studio.validation.timeDerive.outputFieldRequired", "{0}: every derivation needs an output field.", [nodeName]) };
        }
        if (seenFields.has(outputField)) {
            return { ok: false, message: t("studio.validation.timeDerive.duplicateOutputField", "{0}: derived output fields must be unique.", [nodeName]) };
        }
        seenFields.add(outputField);
        if (timeDeriveRequiresPattern(derivation?.type || "DATE") && !String(derivation?.pattern || "").trim()) {
            return { ok: false, message: t("studio.validation.timeDerive.patternRequired", "{0}: pattern is required for PATTERN source format and FORMAT derivations.", [nodeName]) };
        }
    }
    return { ok: true };
}

function validateMaskHashConfig(node) {
    const config = node.config || {};
    const nodeName = nodeDisplayTitle(node);
    if (!Array.isArray(config.rules) || config.rules.length === 0) {
        return { ok: false, message: t("studio.validation.maskHash.rulesRequired", "{0}: add at least one mask/hash rule.", [nodeName]) };
    }
    for (const rule of config.rules) {
        if (!String(rule?.sourceField || "").trim()) {
            return { ok: false, message: t("studio.validation.maskHash.sourceFieldRequired", "{0}: every rule needs a source field.", [nodeName]) };
        }
        if (!String(rule?.targetField || "").trim()) {
            return { ok: false, message: t("studio.validation.maskHash.targetFieldRequired", "{0}: every rule needs a target field.", [nodeName]) };
        }
        if (rule.action === "HASH") {
            if (!String(rule?.algorithm || "").trim()) {
                return { ok: false, message: t("studio.validation.maskHash.algorithmRequired", "{0}: hash rules need an algorithm.", [nodeName]) };
            }
            continue;
        }
        if (!String(rule?.maskChar || "").trim()) {
            return { ok: false, message: t("studio.validation.maskHash.maskCharRequired", "{0}: mask rules need a mask character.", [nodeName]) };
        }
        if (!isNonNegativeNumber(rule.keepFirst) || !isIntegerNumber(rule.keepFirst) || String(rule.keepFirst ?? "").trim() === "") {
            return { ok: false, message: t("studio.validation.maskHash.keepFirstNonNegative", "{0}: keep first must be a non-negative integer.", [nodeName]) };
        }
        if (!isNonNegativeNumber(rule.keepLast) || !isIntegerNumber(rule.keepLast) || String(rule.keepLast ?? "").trim() === "") {
            return { ok: false, message: t("studio.validation.maskHash.keepLastNonNegative", "{0}: keep last must be a non-negative integer.", [nodeName]) };
        }
    }
    return { ok: true };
}

function validateCaseWhenConfig(node) {
    const config = node.config || {};
    const nodeName = nodeDisplayTitle(node);
    if (!String(config.targetField || "").trim()) {
        return { ok: false, message: t("studio.validation.caseWhen.targetFieldRequired", "{0}: target field is required.", [nodeName]) };
    }
    if (!Array.isArray(config.cases) || config.cases.length === 0) {
        return { ok: false, message: t("studio.validation.caseWhen.casesRequired", "{0}: add at least one case.", [nodeName]) };
    }
    if (config.cases.some(item => !String(item?.condition || "").trim())) {
        return { ok: false, message: t("studio.validation.caseWhen.conditionRequired", "{0}: every case needs a condition.", [nodeName]) };
    }
    for (const item of config.cases) {
        if (caseValueMode(item) === "EXPRESSION") {
            if (!String(item?.expression || "").trim()) {
                return { ok: false, message: t("studio.validation.caseWhen.valueRequired", "{0}: every case needs an output value or expression.", [nodeName]) };
            }
        } else if (!String(item?.value || "").trim()) {
            return { ok: false, message: t("studio.validation.caseWhen.valueRequired", "{0}: every case needs an output value or expression.", [nodeName]) };
        }
    }
    if ((config.defaultMode || "NONE") === "VALUE" && !String(config.defaultValue || "").trim()) {
        return { ok: false, message: t("studio.validation.caseWhen.defaultValueRequired", "{0}: default output value is required.", [nodeName]) };
    }
    if ((config.defaultMode || "NONE") === "EXPRESSION" && !String(config.defaultExpression || "").trim()) {
        return { ok: false, message: t("studio.validation.caseWhen.defaultValueRequired", "{0}: default output expression is required.", [nodeName]) };
    }
    return { ok: true };
}

function validateRouteConfig(node) {
    const config = node.config || {};
    const nodeName = nodeDisplayTitle(node);
    const routePortPattern = /^[A-Za-z0-9_-]+$/;
    if (!Array.isArray(config.routes) || config.routes.length === 0) {
        return { ok: false, message: t("studio.validation.route.routesRequired", "{0}: add at least one route.", [nodeName]) };
    }
    const seenPorts = new Set();
    for (const route of config.routes) {
        const portId = String(route?.portId || "").trim();
        const condition = String(route?.condition || "").trim();
        if (!portId || !condition) {
            return { ok: false, message: t("studio.validation.route.routeRequired", "{0}: every route needs a port and condition.", [nodeName]) };
        }
        if (!routePortPattern.test(portId)) {
            return { ok: false, message: t("studio.validation.route.invalidPortId", "{0}: route port can contain only letters, numbers, underscores, and hyphens.", [nodeName]) };
        }
        if (seenPorts.has(portId)) {
            return { ok: false, message: t("studio.validation.route.duplicatePortId", "{0}: route output ports must be unique.", [nodeName]) };
        }
        seenPorts.add(portId);
    }
    if (config.includeUnmatched !== false) {
        const unmatchedPort = String(config.unmatchedPort || "unmatched").trim();
        if (!routePortPattern.test(unmatchedPort)) {
            return { ok: false, message: t("studio.validation.route.invalidPortId", "{0}: route port can contain only letters, numbers, underscores, and hyphens.", [nodeName]) };
        }
        if (seenPorts.has(unmatchedPort)) {
            return { ok: false, message: t("studio.validation.route.duplicatePortId", "{0}: route output ports must be unique.", [nodeName]) };
        }
    }
    return { ok: true };
}

function validateLookupEnrichConfig(node) {
    const config = node.config || {};
    const nodeName = nodeDisplayTitle(node);
    if (!String(config.sourceField || "").trim()) {
        return { ok: false, message: t("studio.validation.lookupEnrich.sourceFieldRequired", "{0}: source field is required.", [nodeName]) };
    }
    if (!String(config.targetField || "").trim()) {
        return { ok: false, message: t("studio.validation.lookupEnrich.targetFieldRequired", "{0}: target field is required.", [nodeName]) };
    }
    if (!Array.isArray(config.entries) || config.entries.length === 0) {
        return { ok: false, message: t("studio.validation.lookupEnrich.entriesRequired", "{0}: add at least one lookup entry.", [nodeName]) };
    }

    const seenKeys = new Set();
    for (const entry of config.entries) {
        const key = String(entry?.key || "").trim();
        if (!key || !lookupEnrichEntryHasValue(entry)) {
            return { ok: false, message: t("studio.validation.lookupEnrich.entryRequired", "{0}: each lookup entry needs both key and value.", [nodeName]) };
        }
        if (seenKeys.has(key)) {
            return { ok: false, message: t("studio.validation.lookupEnrich.duplicateKey", "{0}: lookup keys must be unique.", [nodeName]) };
        }
        seenKeys.add(key);
    }
    return { ok: true };
}

function validateLookupJoinConfig(node) {
    const config = node.config || {};
    const nodeName = nodeDisplayTitle(node);
    if (!String(config.sourceField || "").trim()) {
        return { ok: false, message: t("studio.validation.lookupJoin.sourceFieldRequired", "{0}: source field is required.", [nodeName]) };
    }
    if (!String(config.targetField || "").trim()) {
        return { ok: false, message: t("studio.validation.lookupJoin.targetFieldRequired", "{0}: target field is required.", [nodeName]) };
    }
    if (!Array.isArray(config.entries) || config.entries.length === 0) {
        return { ok: false, message: t("studio.validation.lookupJoin.entriesRequired", "{0}: add at least one lookup join entry.", [nodeName]) };
    }
    const keys = new Set();
    for (const entry of config.entries) {
        const key = String(entry?.key || "").trim();
        const fields = entry?.fields;
        if (!key || !fields || typeof fields !== "object" || Array.isArray(fields) || Object.keys(fields).length === 0) {
            return { ok: false, message: t("studio.validation.lookupJoin.entryRequired", "{0}: each lookup join entry needs key and fields.", [nodeName]) };
        }
        if (keys.has(key)) {
            return { ok: false, message: t("studio.validation.lookupJoin.duplicateKey", "{0}: lookup join keys must be unique.", [nodeName]) };
        }
        keys.add(key);
    }
    return { ok: true };
}

function validateStreamJoinConfig(node, definition = null) {
    const config = node.config || {};
    const nodeName = nodeDisplayTitle(node);
    if (!String(config.leftKeyField || "").trim()) {
        return { ok: false, message: t("studio.validation.streamJoin.leftKeyFieldRequired", "{0}: left key field is required.", [nodeName]) };
    }
    if (!String(config.rightKeyField || "").trim()) {
        return { ok: false, message: t("studio.validation.streamJoin.rightKeyFieldRequired", "{0}: right key field is required.", [nodeName]) };
    }
    if (!String(config.targetField || "").trim()) {
        return { ok: false, message: t("studio.validation.streamJoin.targetFieldRequired", "{0}: target field is required.", [nodeName]) };
    }
    if (!isNonNegativeNumber(config.windowBefore) || !isIntegerNumber(config.windowBefore)) {
        return { ok: false, message: t("studio.validation.streamJoin.windowBeforeNonNegative", "{0}: left join window must be a non-negative integer.", [nodeName]) };
    }
    if (!isNonNegativeNumber(config.windowAfter) || !isIntegerNumber(config.windowAfter)) {
        return { ok: false, message: t("studio.validation.streamJoin.windowAfterNonNegative", "{0}: right join window must be a non-negative integer.", [nodeName]) };
    }
    if (Number(config.windowBefore || 0) === 0 && Number(config.windowAfter || 0) === 0) {
        return { ok: false, message: t("studio.validation.streamJoin.windowRangeRequired", "{0}: configure a non-zero join window.", [nodeName]) };
    }
    if (!isNonNegativeNumber(config.watermarkDelay) || !isIntegerNumber(config.watermarkDelay)) {
        return { ok: false, message: t("studio.validation.streamJoin.watermarkDelayNonNegative", "{0}: watermark delay must be a non-negative integer.", [nodeName]) };
    }
    if (definition) {
        const incomingPorts = new Set((definition.edges || [])
            .filter(edge => edge.targetNodeId === node.id)
            .map(edge => edge.targetPortId));
        if (!incomingPorts.has("left") || !incomingPorts.has("right")) {
            return { ok: false, message: t("studio.validation.streamJoin.inputPortsRequired", "{0}: connect both left and right inputs.", [nodeName]) };
        }
    }
    return { ok: true };
}

function validateFlattenConfig(node) {
    const config = node.config || {};
    const nodeName = nodeDisplayTitle(node);
    if (!String(config.sourceField || "").trim()) {
        return { ok: false, message: t("studio.validation.flatten.sourceFieldRequired", "{0}: source field is required.", [nodeName]) };
    }
    if (!String(config.delimiter || "").trim()) {
        return { ok: false, message: t("studio.validation.flatten.delimiterRequired", "{0}: delimiter is required.", [nodeName]) };
    }
    return { ok: true };
}

function validateExplodeConfig(node) {
    const config = node.config || {};
    const nodeName = nodeDisplayTitle(node);
    if (!String(config.sourceField || "").trim()) {
        return { ok: false, message: t("studio.validation.explode.sourceFieldRequired", "{0}: source field is required.", [nodeName]) };
    }
    if (!String(config.targetField || "").trim()) {
        return { ok: false, message: t("studio.validation.explode.targetFieldRequired", "{0}: target field is required.", [nodeName]) };
    }
    return { ok: true };
}

function validateHdfsFileSourceConfig(node) {
    const config = node.config || {};
    const nodeName = nodeDisplayTitle(node);
    if (!String(config["fs.defaultFS"] || "").trim()) {
        return { ok: false, message: t("studio.validation.hdfsFileSource.defaultFsRequired", "{0}: default FS is required.", [nodeName]) };
    }
    if (!String(config.path || "").trim()) {
        return { ok: false, message: t("studio.validation.hdfsFileSource.pathRequired", "{0}: path is required.", [nodeName]) };
    }
    if (!String(config.file_format_type || "").trim()) {
        return { ok: false, message: t("studio.validation.hdfsFileSource.fileFormatRequired", "{0}: file format is required.", [nodeName]) };
    }
    if (config.readMode === "INCREMENTAL" && !isPositiveNumber(config.pollIntervalMillis)) {
        return { ok: false, message: t("studio.validation.hdfsFileSource.pollIntervalPositive", "{0}: poll interval must be greater than 0.", [nodeName]) };
    }
    if (!isNonNegativeNumber(config.maxPolls ?? 0) || !isIntegerNumber(config.maxPolls ?? 0)) {
        return { ok: false, message: t("studio.validation.hdfsFileSource.maxPollsNonNegative", "{0}: max polls must be a non-negative integer.", [nodeName]) };
    }
    if (!isNonNegativeNumber(config.skip_header_row_number ?? 0)
            || !isIntegerNumber(config.skip_header_row_number ?? 0)) {
        return { ok: false, message: t("studio.validation.hdfsFileSource.skipHeaderNonNegative", "{0}: skipped header rows must be a non-negative integer.", [nodeName]) };
    }
    if (config.schema && (typeof config.schema !== "object" || Array.isArray(config.schema))) {
        return { ok: false, message: t("studio.validation.hdfsFileSource.schemaObject", "{0}: schema must be a JSON object.", [nodeName]) };
    }
    for (const pattern of [config.file_filter_pattern, config.file_exclude_pattern]) {
        if (!pattern) continue;
        try {
            new RegExp(pattern);
        } catch (error) {
            return { ok: false, message: t("studio.validation.hdfsFileSource.fileFilterPattern", "{0}: file filter pattern is invalid.", [nodeName]) };
        }
    }
    return { ok: true };
}

function validateHdfsFileSinkConfig(node) {
    const config = node.config || {};
    const nodeName = nodeDisplayTitle(node);
    if (!String(config["fs.defaultFS"] || "").trim()) {
        return { ok: false, message: t("studio.validation.hdfsFileSink.defaultFsRequired", "{0}: default FS is required.", [nodeName]) };
    }
    if (!String(config.path || "").trim()) {
        return { ok: false, message: t("studio.validation.hdfsFileSink.pathRequired", "{0}: path is required.", [nodeName]) };
    }
    if (!String(config.file_format_type || "").trim()) {
        return { ok: false, message: t("studio.validation.hdfsFileSink.fileFormatRequired", "{0}: file format is required.", [nodeName]) };
    }
    if (!isPositiveNumber(config.batch_size ?? 1000)
            || !isIntegerNumber(config.batch_size ?? 1000)) {
        return { ok: false, message: t("studio.validation.hdfsFileSink.batchSizePositive", "{0}: batch size must be a positive integer.", [nodeName]) };
    }
    if (!isPositiveNumber(config.flushIntervalMillis ?? 5000)
            || !isIntegerNumber(config.flushIntervalMillis ?? 5000)) {
        return { ok: false, message: t("studio.validation.hdfsFileSink.flushIntervalPositive", "{0}: flush interval must be a positive integer.", [nodeName]) };
    }
    return { ok: true };
}

function validateAggregateConfigs(definition) {
    const aggregateNodes = (definition.nodes || []).filter(node => node.operator === "AGGREGATE");
    for (const node of aggregateNodes) {
        const validation = validateAggregateConfig(node);
        if (!validation.ok) {
            return validation;
        }
    }
    return { ok: true };
}

function validateDeduplicateConfigs(definition) {
    const deduplicateNodes = (definition.nodes || []).filter(node => node.operator === "DEDUPLICATE");
    for (const node of deduplicateNodes) {
        const validation = validateDeduplicateConfig(node);
        if (!validation.ok) {
            return validation;
        }
    }
    return { ok: true };
}

function validateRenameConfig(node) {
    const config = node.config || {};
    const mapping = config.mapping;
    const nodeName = nodeDisplayTitle(node);
    if (!mapping || typeof mapping !== "object" || Array.isArray(mapping) || Object.keys(mapping).length === 0) {
        return { ok: false, message: t("studio.validation.rename.mappingRequired", "{0}: add at least one field mapping.", [nodeName]) };
    }

    for (const [sourceField, targetField] of Object.entries(mapping)) {
        if (!String(sourceField || "").trim()) {
            return { ok: false, message: t("studio.validation.rename.sourceFieldRequired", "{0}: every mapping needs an input field.", [nodeName]) };
        }
        if (!String(targetField || "").trim()) {
            return { ok: false, message: t("studio.validation.rename.targetFieldRequired", "{0}: every mapping needs an output field.", [nodeName]) };
        }
    }
    return { ok: true };
}

function validateRenameConfigs(definition) {
    const validators = {
        RENAME: validateRenameConfig
    };
    for (const node of definition.nodes || []) {
        const validator = validators[node.operator];
        if (!validator) {
            continue;
        }
        const validation = validator(node);
        if (!validation.ok) {
            return validation;
        }
    }
    return { ok: true };
}

function validateDataQualityConfig(node) {
    const config = node.config || {};
    const nodeName = nodeDisplayTitle(node);
    if (!Array.isArray(config.rules) || config.rules.length === 0) {
        return { ok: false, message: t("studio.validation.dataQuality.rulesRequired", "{0}: add at least one validation rule.", [nodeName]) };
    }

    for (const rule of config.rules) {
        const field = String(rule?.field || "").trim();
        if (!field) {
            return { ok: false, message: t("studio.validation.dataQuality.ruleFieldRequired", "{0}: each rule needs a field name.", [nodeName]) };
        }
        const ruleType = String(rule?.ruleType || "").trim();
        if (!ruleType) {
            return { ok: false, message: t("studio.validation.dataQuality.ruleTypeRequired", "{0}: each rule needs a rule type.", [nodeName]) };
        }

        if (ruleType === "TYPE" && !String(rule?.valueType || "").trim()) {
            return { ok: false, message: t("studio.validation.dataQuality.valueTypeRequired", "{0}: type rules need a value type.", [nodeName]) };
        }
        if (ruleType === "RANGE" && rule?.min === undefined && rule?.max === undefined) {
            return { ok: false, message: t("studio.validation.dataQuality.rangeRequired", "{0}: range rules need min or max.", [nodeName]) };
        }
        if (ruleType === "LENGTH" && rule?.minLength === undefined && rule?.maxLength === undefined) {
            return { ok: false, message: t("studio.validation.dataQuality.lengthRequired", "{0}: length rules need min length or max length.", [nodeName]) };
        }
        if (ruleType === "ENUM" && (!Array.isArray(rule?.enumValues) || rule.enumValues.length === 0)) {
            return { ok: false, message: t("studio.validation.dataQuality.enumRequired", "{0}: enum rules need allowed values.", [nodeName]) };
        }
        if (ruleType === "REGEX" && !String(rule?.pattern || "").trim()) {
            return { ok: false, message: t("studio.validation.dataQuality.patternRequired", "{0}: regex rules need a pattern.", [nodeName]) };
        }
        if (ruleType === "REGEX" && rule?.pattern) {
            try {
                new RegExp(rule.pattern);
            } catch (error) {
                return { ok: false, message: t("studio.validation.dataQuality.invalidPattern", "{0}: rule pattern is invalid.", [nodeName]) };
            }
        }
    }
    return { ok: true };
}

function validateLookupEnrichConfigs(definition) {
    const lookupEnrichNodes = (definition.nodes || []).filter(node => node.operator === "LOOKUP_ENRICH");
    for (const node of lookupEnrichNodes) {
        const validation = validateLookupEnrichConfig(node);
        if (!validation.ok) {
            return validation;
        }
    }
    return { ok: true };
}

function validateLookupJoinConfigs(definition) {
    const lookupJoinNodes = (definition.nodes || []).filter(node => node.operator === "LOOKUP_JOIN");
    for (const node of lookupJoinNodes) {
        const validation = validateLookupJoinConfig(node);
        if (!validation.ok) {
            return validation;
        }
    }
    return { ok: true };
}

function validateStreamJoinConfigs(definition) {
    const streamJoinNodes = (definition.nodes || []).filter(node => node.operator === "STREAM_JOIN");
    for (const node of streamJoinNodes) {
        const validation = validateStreamJoinConfig(node, definition);
        if (!validation.ok) {
            return validation;
        }
    }
    return { ok: true };
}

function validateFlattenConfigs(definition) {
    const flattenNodes = (definition.nodes || []).filter(node => node.operator === "FLATTEN");
    for (const node of flattenNodes) {
        const validation = validateFlattenConfig(node);
        if (!validation.ok) {
            return validation;
        }
    }
    return { ok: true };
}

function validateExplodeConfigs(definition) {
    const explodeNodes = (definition.nodes || []).filter(node => node.operator === "EXPLODE");
    for (const node of explodeNodes) {
        const validation = validateExplodeConfig(node);
        if (!validation.ok) {
            return validation;
        }
    }
    return { ok: true };
}

function validateDataQualityConfigs(definition) {
    const dataQualityNodes = (definition.nodes || []).filter(node => node.operator === "DATA_QUALITY");
    for (const node of dataQualityNodes) {
        const validation = validateDataQualityConfig(node);
        if (!validation.ok) {
            return validation;
        }
    }
    return { ok: true };
}

function validateSecondBatchTransformConfigs(definition) {
    const validators = {
        TIME_DERIVE: validateTimeDeriveConfig,
        MASK_HASH: validateMaskHashConfig,
        CASE_WHEN: validateCaseWhenConfig,
        ROUTE: validateRouteConfig
    };
    for (const node of definition.nodes || []) {
        const validator = validators[node.operator];
        if (!validator) {
            continue;
        }
        const validation = validator(node);
        if (!validation.ok) {
            return validation;
        }
    }
    return { ok: true };
}

function validateHdfsFileSourceConfigs(definition) {
    const nodes = (definition.nodes || []).filter(node => node.operator === "HDFS_FILE_SOURCE");
    for (const node of nodes) {
        const validation = validateHdfsFileSourceConfig(node);
        if (!validation.ok) {
            return validation;
        }
    }
    return { ok: true };
}

function validateHdfsFileSinkConfigs(definition) {
    const nodes = (definition.nodes || []).filter(node => node.operator === "HDFS_FILE_SINK");
    for (const node of nodes) {
        const validation = validateHdfsFileSinkConfig(node);
        if (!validation.ok) {
            return validation;
        }
    }
    return { ok: true };
}

function influxDbSplitError(config, name) {
    const measurements = influxDbMeasurements(config);
    if (measurements.length) {
        if (new Set(measurements).size !== measurements.length || measurements.some(value => !/^[A-Za-z_][A-Za-z0-9_.-]*$/.test(value))) {
            return t("studio.validation.splitMeasurements", "{0}: enter distinct measurement names.", [name]);
        }
        return null;
    }
    if (config.splitCount <= 1) return null;
    const field = config.splitField ?? (config.timestampField || config.cursorField);
    if (!field) {
        return t("pipeline.validation.influxDbSource.splitFieldRequired", "Enter the InfluxDB partition field.");
    }
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(field)) {
        return t("pipeline.validation.influxDbSource.invalidField", "Invalid InfluxDB {0}: {1}", ["splitField", field]);
    }
    if (!Number.isSafeInteger(Number(config.splitOverlapMillis ?? 0)) || config.splitOverlapMillis < 0) {
        return t("studio.validation.splitOverlap", "{0}: enter a non-negative integer for range overlap.", [name]);
    }
    const bounds = [config.splitStart, config.splitEnd];
    if (config.cursorType === "LONG") {
        if (validLongRange(bounds, config.splitCount)) return null;
    } else if (config.cursorType === "TIMESTAMP") {
        const [start, end] = bounds.map(Date.parse);
        const hasTimeZone = bounds.every(value => /T.+(Z|[+-][0-9]{2}:[0-9]{2})$/i.test(value));
        if (hasTimeZone && end - start >= config.splitCount) return null;
    }
    return t("pipeline.validation.influxDbSource.splitRange", "Check the InfluxDB range bounds and partition count.");
}

function validJdbcRange(config) {
    const { splitColumn, splitLowerBound: lower, splitUpperBound: upper, cursorType } = config;
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(splitColumn || "") || !String(lower ?? "").trim() || !String(upper ?? "").trim()) {
        return false;
    }
    if (cursorType === "DOUBLE") {
        return Number.isFinite(Number(lower)) && Number.isFinite(Number(upper)) && Number(lower) < Number(upper);
    }
    return cursorType === "LONG" && validLongRange([lower, upper], config.splitCount);
}

function validLongRange([lower, upper], count) {
    if (!/^[+-]?[0-9]+$/.test(lower) || !/^[+-]?[0-9]+$/.test(upper)) {
        return false;
    }
    // Partition bounds are strings so 64-bit IDs survive the browser round trip.
    const start = BigInt(lower);
    const end = BigInt(upper);
    return start >= -9223372036854775808n && end <= 9223372036854775807n && end - start >= BigInt(count);
}

function jdbcOptionsError(config, name) {
    for (const key of ["connectionProperties", "fieldMappings"]) {
        const raw = config[key];
        if (raw == null || (typeof raw === "string" && !raw.trim())) continue;
        const options = typeof raw === "string" ? parseJsonValue(raw, null) : raw;
        const invalid = !options || typeof options !== "object" || Array.isArray(options)
            || Object.entries(options).some(([field, value]) => {
                if (key === "fieldMappings") {
                    return !config.fields?.includes(field) || typeof value !== "string" || !value.trim()
                        || value.trim().split(".").some(part => !part);
                }
                return !field || field !== field.trim() || /^(user|username|password)$/i.test(field)
                    || !["string", "number", "boolean"].includes(typeof value);
            });
        if (invalid) return t("studio.validation.jdbcObject", "{0}: check the JSON object for {1}.",
            [name, t(`studio.record.${key}`, key)]);
    }
    if (["UPSERT", "UPDATE", "DELETE"].includes(config.writeMode)) {
        const keys = config.keyFields ?? config.primaryKeys;
        if (!keys?.length || keys.some(key => !config.fields?.includes(key))
                || (config.writeMode !== "DELETE" && !config.fields.some(field => !keys.includes(field)))) {
            return t("studio.validation.jdbcKeys", "{0}: check key columns and write columns for {1}.", [name, config.writeMode]);
        }
    }
    return null;
}

function validateSaveDefinition(definition) {
    if (!state.pipelineMeta.name) {
        return { ok: false, message: t("studio.validation.nameRequired", "Enter a pipeline name first.") };
    }
    if (!Array.isArray(definition.nodes) || definition.nodes.length === 0) {
        return { ok: false, message: t("studio.validation.nodeRequired", "Add at least one node before saving.") };
    }

    for (const { operator, config, name } of definition.nodes) {
        const entry = catalogEntryForOperator(operator);
        for (const control of entry?.controls ?? entry?.extraControls ?? []) {
            if (control.min == null || (control.visible && !control.visible(config))) continue;
            const value = config[control.key];
            if (control.optional && value == null) continue;
            const max = control.max ?? 2147483647;
            if (!Number.isInteger(value) || value < control.min || value > max) {
                return { ok: false, message: t("studio.validation.integerRange", "{0}: {1} must be an integer from {2} to {3}.",
                    [name, t(`studio.record.${control.label ?? control.key}`, control.key), control.min, max]) };
            }
        }
        if (operator === "PUT" && ["NUMBER", "BOOLEAN", "JSON"].includes(config.valueType)
                && !String(config.value).includes("${")) {
            const parsed = parseJsonValue(config.value, undefined);
            if (parsed === undefined || (config.valueType === "NUMBER" && !Number.isFinite(parsed))
                    || (config.valueType === "BOOLEAN" && typeof parsed !== "boolean")) {
                return { ok: false, message: t("studio.validation.putValueType",
                    "{0}: enter a valid {1} value.", [name, config.valueType]) };
            }
        }
        if (operator === "HTTP_SOURCE" || operator === "HTTP_SINK") {
            const raw = config.retryStatusCodes;
            if (raw != null && !(typeof raw === "string" && !raw.trim())) {
                const codes = typeof raw === "string" ? parseJsonValue(raw, null) : raw;
                if (!Array.isArray(codes) || codes.some(code => !Number.isInteger(code) || code < 400 || code > 599)) {
                    return { ok: false, message: t("studio.validation.httpRetryCodes",
                        "{0}: enter a JSON array of HTTP status codes from 400 to 599.", [name]) };
                }
            }
            if (operator === "HTTP_SINK" && config.batchSize > 1 && config.idempotencyKeyField?.trim()) {
                return { ok: false, message: t("studio.validation.httpBatchKey",
                    "{0}: set batch size to 1 to use an idempotency key field.", [name]) };
            }
        }
        if (operator === "MYSQL_CDC_SOURCE" && (!config.includeOperations?.length
                || config.includeOperations.some(op => !/^[rcud]$/i.test(op)))) {
            return { ok: false, message: t("pipeline.validation.mysqlCdcSource.invalidField",
                "MySQL CDC Source config {0} is invalid.", ["includeOperations"]) };
        }
        if (["JDBC_SOURCE", "ELASTICSEARCH_SOURCE", "INFLUXDB_SOURCE"].includes(operator)) {
            const count = Number(config.splitCount ?? 1);
            if (!Number.isInteger(count) || count < 1 || count > 2147483647) {
                return { ok: false, message: t("studio.validation.splitCount", "{0}: partition count must be a positive integer.", [name]) };
            }
        }
        if (operator === "INFLUXDB_SOURCE" && config.readMode === "FULL") {
            const error = influxDbSplitError(config, name);
            if (error) return { ok: false, message: error };
        }
        if (/^(JDBC|MYSQL|POSTGRESQL)_(SOURCE|SINK)$/.test(operator)) {
            const error = jdbcOptionsError(config, name);
            if (error) return { ok: false, message: error };
        }
        if (operator === "JDBC_SOURCE" && config.splitCount > 1 && !validJdbcRange(config)) {
            return { ok: false, message: t("studio.validation.jdbcRange", "{0}: check the partition column and numeric bounds.", [name]) };
        }
        if (operator === "ELASTICSEARCH_SOURCE") {
            const required = [config.cursorField, config.idField, config.timestampField].filter(Boolean);
            const excluded = Array.isArray(config.excludeFields) ? config.excludeFields : splitTopics(config.excludeFields || "");
            if (excluded.some(field => required.some(key => key === field || key.startsWith(`${field}.`)))) {
                return { ok: false, message: t("studio.validation.excludedSourceField",
                    "{0}: keep the cursor, ID and timestamp fields in the source.", [name]) };
            }
        }
        if (operator === "ELASTICSEARCH_SINK" && ["UPDATE", "UPSERT", "DELETE"].includes(config.writeMode)
                && !config.primaryKeys?.length) {
            return { ok: false, message: t("pipeline.validation.elasticsearchSink.required",
                "Elasticsearch Sink config {0} is required.", ["primaryKeys"]) };
        }
        if (operator === "KAFKA_SINK" && config.transactionTimeoutMs != null) {
            const timeout = config.transactionTimeoutMs;
            if (!Number.isInteger(timeout) || timeout < 1 || timeout > 2147483647) {
                return { ok: false, message: t("pipeline.validation.kafkaSink.transactionTimeout.positive",
                    "Kafka Sink transactionTimeoutMs must be a positive 32-bit integer.") };
            }
        }
    }

    const hdfsFileSourceValidation = validateHdfsFileSourceConfigs(definition);
    if (!hdfsFileSourceValidation.ok) {
        return hdfsFileSourceValidation;
    }

    const hdfsFileSinkValidation = validateHdfsFileSinkConfigs(definition);
    if (!hdfsFileSinkValidation.ok) {
        return hdfsFileSinkValidation;
    }

    const aggregateValidation = validateAggregateConfigs(definition);
    if (!aggregateValidation.ok) {
        return aggregateValidation;
    }

    const deduplicateValidation = validateDeduplicateConfigs(definition);
    if (!deduplicateValidation.ok) {
        return deduplicateValidation;
    }

    const renameValidation = validateRenameConfigs(definition);
    if (!renameValidation.ok) {
        return renameValidation;
    }

    const lookupEnrichValidation = validateLookupEnrichConfigs(definition);
    if (!lookupEnrichValidation.ok) {
        return lookupEnrichValidation;
    }

    const lookupJoinValidation = validateLookupJoinConfigs(definition);
    if (!lookupJoinValidation.ok) {
        return lookupJoinValidation;
    }

    const streamJoinValidation = validateStreamJoinConfigs(definition);
    if (!streamJoinValidation.ok) {
        return streamJoinValidation;
    }

    const flattenValidation = validateFlattenConfigs(definition);
    if (!flattenValidation.ok) {
        return flattenValidation;
    }

    const explodeValidation = validateExplodeConfigs(definition);
    if (!explodeValidation.ok) {
        return explodeValidation;
    }

    const dataQualityValidation = validateDataQualityConfigs(definition);
    if (!dataQualityValidation.ok) {
        return dataQualityValidation;
    }

    const secondBatchValidation = validateSecondBatchTransformConfigs(definition);
    if (!secondBatchValidation.ok) {
        return secondBatchValidation;
    }

    return { ok: true };
}

function validateRunnableGraph(definition) {
    if (!Array.isArray(definition.edges) || definition.edges.length === 0) {
        return { ok: false, message: t("studio.validation.edgeRequired", "Create at least one connection before running.") };
    }

    const nodeById = new Map(definition.nodes.map(node => [node.id, node]));
    const incoming = new Map(definition.nodes.map(node => [node.id, 0]));
    const outgoing = new Map(definition.nodes.map(node => [node.id, 0]));
    const adjacency = new Map(definition.nodes.map(node => [node.id, []]));

    for (const edge of definition.edges) {
        const sourceNode = nodeById.get(edge.sourceNodeId);
        const targetNode = nodeById.get(edge.targetNodeId);
        if (!sourceNode || !targetNode) {
            return { ok: false, message: t("studio.validation.unknownEdgeNode", "A connection references an unknown node.") };
        }
        if (edge.sourceNodeId === edge.targetNodeId) {
            return { ok: false, message: t("studio.validation.selfEdge", "A node cannot connect to itself.") };
        }
        if (!edge.sourcePortId || !edge.targetPortId) {
            return { ok: false, message: t("studio.validation.edgePortRequired", "Every connection must declare both port identifiers.") };
        }
        if (!PORT_CONTRACT.isOutputPortDeclared(sourceNode, edge.sourcePortId)
            || !PORT_CONTRACT.isInputPortDeclared(targetNode, edge.targetPortId)) {
            return { ok: false, message: t("studio.validation.edgePortUnsupported", "A connection uses a port that is not declared by its node.") };
        }

        incoming.set(edge.targetNodeId, (incoming.get(edge.targetNodeId) || 0) + 1);
        outgoing.set(edge.sourceNodeId, (outgoing.get(edge.sourceNodeId) || 0) + 1);
        adjacency.get(edge.sourceNodeId).push(edge.targetNodeId);
    }

    const isolatedNode = definition.nodes.find(node => (incoming.get(node.id) || 0) === 0 && (outgoing.get(node.id) || 0) === 0);
    if (isolatedNode) {
        return { ok: false, message: t("studio.validation.isolatedNode", "Disconnected node exists: {0}", [isolatedNode.name]) };
    }

    const hasSource = definition.nodes.some(node => node.type === "SOURCE");
    const hasSink = definition.nodes.some(node => node.type === "SINK");
    if (!hasSource || !hasSink) {
        return { ok: false, message: t("studio.validation.sourceSinkRequired", "At least one Source and one Sink are required before running.") };
    }

    const invalidSourceInput = definition.nodes.find(node => node.type === "SOURCE" && (incoming.get(node.id) || 0) > 0);
    if (invalidSourceInput) {
        return { ok: false, message: t("studio.validation.sourceHasInput", "Source nodes cannot have upstream input: {0}", [invalidSourceInput.name]) };
    }

    const invalidNodeInput = definition.nodes.find(node => node.type !== "SOURCE" && (incoming.get(node.id) || 0) === 0);
    if (invalidNodeInput) {
        return { ok: false, message: t("studio.validation.nonSourceMissingInput", "Non-Source nodes must have upstream input: {0}", [invalidNodeInput.name]) };
    }

    const invalidSinkOutput = definition.nodes.find(node => node.type === "SINK" && (outgoing.get(node.id) || 0) > 0);
    if (invalidSinkOutput) {
        return { ok: false, message: t("studio.validation.sinkHasOutput", "Sink nodes cannot continue output: {0}", [invalidSinkOutput.name]) };
    }

    const invalidTerminal = definition.nodes.find(node => (outgoing.get(node.id) || 0) === 0 && node.type !== "SINK");
    if (invalidTerminal) {
        return { ok: false, message: t("studio.validation.terminalMustBeSink", "Terminal nodes must be Sinks: {0}", [invalidTerminal.name]) };
    }

    const indegree = new Map(definition.nodes.map(node => [node.id, incoming.get(node.id) || 0]));
    const queue = [...indegree.entries()].filter(([, value]) => value === 0).map(([nodeId]) => nodeId);
    let visited = 0;

    while (queue.length > 0) {
        const current = queue.shift();
        visited += 1;
        for (const next of adjacency.get(current)) {
            const nextIndegree = indegree.get(next) - 1;
            indegree.set(next, nextIndegree);
            if (nextIndegree === 0) {
                queue.push(next);
            }
        }
    }

    if (visited !== definition.nodes.length) {
        return { ok: false, message: t("studio.validation.acyclicDag", "The pipeline topology must be an acyclic DAG.") };
    }

    return { ok: true };
}

function canRunDefinition(definition) {
    const saveValidation = validateSaveDefinition(definition);
    if (!saveValidation.ok) {
        return { ok: false, reason: saveValidation.message };
    }

    if (!state.runtimeTarget) {
        return { ok: false, reason: t("studio.validation.runtimeTargetRequired", "Configure the Flink runtime target before running.") };
    }

    const graphValidation = validateRunnableGraph(definition);
    if (!graphValidation.ok) {
        return { ok: false, reason: graphValidation.message };
    }

    const unsupported = definition.nodes.filter(node => !catalogEntryForOperator(node.operator)?.runnableInRuntime);
    if (unsupported.length > 0) {
        return {
            ok: false,
            reason: t("studio.validation.unsupportedRuntimeOperators", "The current topology contains operators not wired into runtime yet: {0}", [unsupported.map(node => node.name).join(", ")])
        };
    }

    return { ok: true };
}

function canPreviewDefinition(definition) {
    const saveValidation = validateSaveDefinition(definition);
    if (!saveValidation.ok) {
        return { ok: false, reason: saveValidation.message };
    }

    const graphValidation = validateRunnableGraph(definition);
    if (!graphValidation.ok) {
        return { ok: false, reason: graphValidation.message };
    }

    const unsupportedSource = definition.nodes.find(node =>
        node.type === "SOURCE" && false);
    if (unsupportedSource) {
        return { ok: false, reason: t("studio.validation.previewSampleRequired", "Preview requires the input operator to enable sample data: {0}", [nodeDisplayTitle(unsupportedSource)]) };
    }

    return { ok: true };
}

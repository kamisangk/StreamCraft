function inferPutValueMode(value) {
    const text = String(value || "");
    if (/^\$\{[^{}]+}$/.test(text)) {
        return "FIELD_REFERENCE";
    }
    return text.includes("${") ? "TEMPLATE" : "LITERAL";
}

function putReferenceField(value) {
    const match = String(value || "").match(/^\$\{([^{}]+)}$/);
    return match ? match[1] : "";
}

function putStoredValue(valueMode, literalValue, referenceField, template) {
    if (valueMode === "FIELD_REFERENCE") {
        return referenceField ? `\${${referenceField}}` : "";
    }
    if (valueMode === "TEMPLATE") {
        return template || "";
    }
    return literalValue || "";
}

function updatePutValueModeUI(valueMode) {
    byId("put-literal-value-wrapper")?.classList.toggle("hidden", valueMode !== "LITERAL");
    byId("put-reference-field-wrapper")?.classList.toggle("hidden", valueMode !== "FIELD_REFERENCE");
    byId("put-template-wrapper")?.classList.toggle("hidden", valueMode !== "TEMPLATE");
}

function inferCastOutputMode(inputField, outputField) {
    const input = String(inputField || "").trim();
    const output = String(outputField || "").trim();
    return !output || output === input ? "OVERWRITE" : "NEW_FIELD";
}

function castStoredOutputField(inputField, outputMode, outputField) {
    if (outputMode === "NEW_FIELD") {
        return String(outputField || "").trim();
    }
    return String(inputField || "").trim();
}

function updateCastOutputModeUI(outputMode) {
    byId("cast-output-field-wrapper")?.classList.toggle("hidden", outputMode !== "NEW_FIELD");
}

function updateDeduplicateTimeModeUI(timeMode) {
    const isEventTime = timeMode === "EVENT_TIME";
    byId("deduplicate-processing-time-section")?.classList.toggle("hidden", isEventTime);
    byId("deduplicate-event-time-section")?.classList.toggle("hidden", !isEventTime);
    const keepStrategy = byId("deduplicate-keep-strategy");
    const eventTimeLatest = keepStrategy?.querySelector("option[value='EVENT_TIME_LATEST']");
    if (eventTimeLatest) {
        eventTimeLatest.disabled = !isEventTime;
    }
    if (!isEventTime && keepStrategy?.value === "EVENT_TIME_LATEST") {
        keepStrategy.value = "FIRST";
        refreshStudioSelectValue("deduplicate-keep-strategy");
    }
}

function updateSinkFormatUI(format) {
    byId("sink-message-field-wrapper")?.classList.toggle("hidden", format !== "TEXT");
}

function updateKafkaDeliveryGuaranteeUI(deliveryGuarantee) {
    byId("sink-transaction-timeout-wrapper").classList.toggle("hidden", deliveryGuarantee !== "EXACTLY_ONCE");
    const hintKey = deliveryGuarantee === "NONE"
            ? "studio.hint.deliveryGuarantee.none"
            : deliveryGuarantee === "AT_LEAST_ONCE"
                    ? "studio.hint.deliveryGuarantee.atLeastOnce"
                    : "studio.hint.deliveryGuarantee.exactlyOnce";
    const hint = byId("sink-delivery-guarantee-hint");
    if (hint) {
        hint.textContent = t(hintKey, "Exactly-Once uses Flink checkpoints and Kafka transactions; consumers should use isolation.level=read_committed.");
    }
}

function updateSinkConfigSections(operator) {
    const mysql = operator === "MYSQL_SINK";
    byId("kafka-sink-config-section")?.classList.toggle("hidden", operator !== "KAFKA_SINK");
    byId("jdbc-sink-config-section")?.classList.toggle("hidden", operator !== "JDBC_SINK" && !mysql);
    byId("jdbc-sink-driver-field")?.classList.toggle("hidden", mysql);
    byId("jdbc-sink-table-path-field")?.classList.toggle("hidden", mysql);
    byId("mysql-sink-table-fields")?.classList.toggle("hidden", !mysql);
    const urlInput = byId("jdbc-sink-url");
    if (urlInput) {
        urlInput.placeholder = mysql ? "jdbc:mysql://localhost:3306/shop" : "jdbc:postgresql://127.0.0.1:5432/dw";
    }
    byId("elasticsearch-sink-config-section")?.classList.toggle("hidden", operator !== "ELASTICSEARCH_SINK");
    byId("influxdb-sink-config-section")?.classList.toggle("hidden", operator !== "INFLUXDB_SINK");
    byId("hdfs-file-sink-config-section")?.classList.toggle("hidden", operator !== "HDFS_FILE_SINK");
}

function updateJdbcSinkWriteModeUI(writeMode) {
    byId("jdbc-sink-key-fields-wrapper")?.classList.toggle("hidden", writeMode === "INSERT");
}

function updateHdfsFileSinkFilenameUI(customFilename) {
    byId("hdfs-file-sink-filename-config")?.classList.toggle("hidden", !customFilename);
}

function updateSourceConfigSections(operator) {
    const mysql = operator === "MYSQL_SOURCE";
    const managedDriver = mysql || operator === "POSTGRESQL_SOURCE";
    byId("kafka-config-section")?.classList.toggle("hidden", operator !== "KAFKA_SOURCE");
    byId("jdbc-config-section")?.classList.toggle("hidden", operator !== "JDBC_SOURCE" && !managedDriver);
    byId("jdbc-driver-field")?.classList.toggle("hidden", managedDriver);
    if (byId("jdbc-url")) {
        byId("jdbc-url").placeholder = mysql ? "jdbc:mysql://localhost:3306/shop" : "jdbc:postgresql://127.0.0.1:5432/dw";
        byId("jdbc-table-path").placeholder = mysql ? "shop.orders" : "public.orders";
        byId("jdbc-query").placeholder = mysql ? "select id, updated_at, amount from shop.orders" : "select id, updated_at, amount from public.orders";
    }
    byId("elasticsearch-config-section")?.classList.toggle("hidden", operator !== "ELASTICSEARCH_SOURCE");
    byId("influxdb-config-section")?.classList.toggle("hidden", operator !== "INFLUXDB_SOURCE");
    byId("hdfs-file-config-section")?.classList.toggle("hidden", operator !== "HDFS_FILE_SOURCE");
}

function updateJdbcReadModeUI(readMode) {
    byId("jdbc-incremental-config")?.classList.toggle("hidden", readMode !== "INCREMENTAL");
    const jdbc = findNodeById(state.selectedNodeId)?.operator === "JDBC_SOURCE";
    byId("mysql-source-partitions").classList.toggle("hidden", readMode !== "FULL");
    byId("jdbc-split-type-wrapper").classList.toggle("hidden", !jdbc);
    byId("mysql-source-partition-range")?.classList.toggle("hidden", Number(byId("mysql-source-partition-num")?.value) <= 1);
}

function updateElasticsearchReadModeUI(readMode) {
    byId("elasticsearch-incremental-config")?.classList.toggle("hidden", readMode !== "INCREMENTAL");
}

function influxDbMeasurements(config) {
    const measurements = splitTopics(config.splitMeasurements);
    return measurements.length ? measurements : splitTopics(config.measurements);
}

function fillInfluxDbSplits(config) {
    byId("influxdb-split-measurements").value = influxDbMeasurements(config).join(", ");
    byId("influxdb-split-count").value = config.splitCount ?? 1;
    byId("influxdb-split-field").value = config.splitField || config.timestampField || config.cursorField || "time";
    byId("influxdb-split-type").value = config.cursorType === "LONG" ? "LONG" : "TIMESTAMP";
    byId("influxdb-split-start").value = config.splitStart ?? "";
    byId("influxdb-split-end").value = config.splitEnd ?? "";
    byId("influxdb-split-overlap").value = config.splitOverlapMillis ?? 0;
}

function readInfluxDbSplits(config) {
    const full = config.readMode === "FULL";
    config.splitMeasurements = full ? splitTopics(byId("influxdb-split-measurements").value) : [];
    delete config.measurements;
    config.splitCount = full && !config.splitMeasurements.length ? Number(byId("influxdb-split-count").value || 1) : 1;
    const range = config.splitCount > 1;
    if (range) {
        config.cursorType = byId("influxdb-split-type").value;
    }
    config.splitField = range ? byId("influxdb-split-field").value.trim() : "";
    config.splitStart = range ? byId("influxdb-split-start").value.trim() : "";
    config.splitEnd = range ? byId("influxdb-split-end").value.trim() : "";
    config.splitOverlapMillis = range ? Number(byId("influxdb-split-overlap").value || 0) : 0;
}

function updateInfluxDbReadModeUI(readMode) {
    byId("influxdb-split-config").classList.toggle("hidden", readMode !== "FULL");
    const measurements = splitTopics(byId("influxdb-split-measurements").value);
    byId("influxdb-range-config").classList.toggle("hidden", measurements.length > 0);
    byId("influxdb-split-range").classList.toggle("hidden", Number(byId("influxdb-split-count").value) <= 1);
    const timestamp = byId("influxdb-split-type").value === "TIMESTAMP";
    byId("influxdb-split-start").placeholder = timestamp ? "2026-01-01T00:00:00Z" : "0";
    byId("influxdb-split-end").placeholder = timestamp ? "2026-01-02T00:00:00Z" : "1000000000";
    byId("influxdb-incremental-config")?.classList.toggle("hidden", readMode !== "INCREMENTAL");
}

function updateHdfsFileReadModeUI(readMode) {
    byId("hdfs-file-incremental-config")?.classList.toggle("hidden", readMode !== "INCREMENTAL");
}

function updateElasticsearchAuthUI(authType) {
    byId("elasticsearch-basic-auth")?.classList.toggle("hidden", authType !== "BASIC");
    byId("elasticsearch-api-key-auth")?.classList.toggle("hidden", authType !== "API_KEY");
}

function updateDeserializeFormatUI(format) {
    byId("deserialize-field-names-wrapper")?.classList.toggle("hidden", format !== "CSV");
    byId("deserialize-delimiter-wrapper")?.classList.toggle("hidden", format !== "CSV");
}

function updateSerializeFormatUI(format) {
    byId("serialize-delimiter-wrapper")?.classList.toggle("hidden", format !== "CSV");
}

function updateAggregateConfigUI(mode, windowType, timeMode) {
    const isGrouped = mode === "GROUPED";
    const isCountWindow = windowType === "COUNT";
    const isSlidingTime = windowType === "SLIDING_TIME";
    const isEventTime = timeMode === "EVENT_TIME";
    byId("aggregate-group-by-wrapper")?.classList.toggle("hidden", !isGrouped);
    byId("aggregate-time-window-config")?.classList.toggle("hidden", isCountWindow);
    byId("aggregate-count-window-config")?.classList.toggle("hidden", !isCountWindow);
    byId("aggregate-window-slide-wrapper")?.classList.toggle("hidden", !isSlidingTime);
    byId("aggregate-event-time-config")?.classList.toggle("hidden", !isEventTime || isCountWindow);
    byId("aggregate-watermark-delay-wrapper")?.classList.toggle("hidden", !isEventTime || isCountWindow);
    updateAggregateOutputModeUI(byId("aggregate-output-mode")?.value || "NESTED");
}

function updateAggregateOutputModeUI(outputMode) {
    byId("aggregate-flat-output-config")?.classList.toggle("hidden", outputMode !== "FLAT");
}

function updateRouteConfigUI(includeUnmatched) {
    byId("route-unmatched-port-wrapper")?.classList.toggle("hidden", !includeUnmatched);
}

function updateCaseWhenDefaultModeUI(defaultMode) {
    byId("case-when-default-value-wrapper")?.classList.toggle("hidden", defaultMode !== "VALUE");
    byId("case-when-default-expression-wrapper")?.classList.toggle("hidden", defaultMode !== "EXPRESSION");
}

function updateSourceAuthUI(authType) {
    const showCredentials = authType !== "NONE";
    byId("source-auth-credentials")?.classList.toggle("hidden", !showCredentials);
    byId("source-scram-mechanism-wrapper")?.classList.toggle("hidden", authType !== "SASL_SCRAM");
}

function updateKafkaCommitModeUI(commitOnCheckpoint) {
    byId("source-commit-on-checkpoint-warning")?.classList.toggle("hidden", commitOnCheckpoint);
}

function updateSinkAuthUI(authType) {
    const showCredentials = authType !== "NONE";
    byId("sink-auth-credentials")?.classList.toggle("hidden", !showCredentials);
    byId("sink-scram-mechanism-wrapper")?.classList.toggle("hidden", authType !== "SASL_SCRAM");
}

function updateElasticsearchSinkAuthUI(authType) {
    byId("elasticsearch-sink-basic-auth")?.classList.toggle("hidden", authType !== "BASIC");
    byId("elasticsearch-sink-api-key-auth")?.classList.toggle("hidden", authType !== "API_KEY");
    byId("elasticsearch-sink-api-key-encoded-auth")?.classList.toggle("hidden", authType !== "API_KEY_ENCODED");
}

function readKafkaAuthConfig(authTypeSelectId, usernameInputId, passwordInputId, scramSelectId) {
    const authType = byId(authTypeSelectId)?.value || "NONE";
    const username = byId(usernameInputId)?.value?.trim?.() || "";
    const password = byId(passwordInputId)?.value || "";
    const scramMechanism = byId(scramSelectId)?.value || "";

    if (authType === "NONE") {
        return { authType, username: "", password: "", scramMechanism: "" };
    }
    if (authType === "SASL_PLAIN") {
        return { authType, username, password, scramMechanism: "" };
    }
    return { authType, username, password, scramMechanism };
}

// Controls edit the selected node directly, including ordered, repeatable mapping rows.

function syncSelectedNodeConfigFromInspector() {
    const selectedNode = findNodeById(state.selectedNodeId);
    if (!selectedNode) {
        return;
    }

    selectedNode.displayName = byId("node-display-name")?.value?.trim?.() || "";

    if (selectedNode.type === "SOURCE") {
        selectedNode.config.sampleData = collectSourceSampleInputs();
        if (catalogEntryForOperator(selectedNode.operator)?.controls) return;
        if (["JDBC_SOURCE", "MYSQL_SOURCE", "POSTGRESQL_SOURCE"].includes(selectedNode.operator)) {
            selectedNode.config.url = byId("jdbc-url")?.value?.trim?.() || "";
            if (selectedNode.operator === "JDBC_SOURCE") {
                selectedNode.config.driver = byId("jdbc-driver")?.value?.trim?.() || "";
            }
            selectedNode.config.username = byId("jdbc-username")?.value?.trim?.() || "";
            selectedNode.config.password = byId("jdbc-password")?.value || "";
            selectedNode.config.query = byId("jdbc-query")?.value?.trim?.() || "";
            selectedNode.config.tablePath = byId("jdbc-table-path")?.value?.trim?.() || "";
            selectedNode.config.readMode = byId("jdbc-read-mode")?.value || "FULL";
            selectedNode.config.cursorField = byId("jdbc-cursor-field")?.value?.trim?.() || "";
            selectedNode.config.cursorType = byId("jdbc-cursor-type")?.value || "STRING";
            selectedNode.config.initialCursorValue = byId("jdbc-initial-cursor-value")?.value?.trim?.() || "";
            selectedNode.config.pollIntervalMillis = Number(byId("jdbc-poll-interval-millis")?.value || 5000);
            selectedNode.config.fetchSize = Number(byId("jdbc-fetch-size")?.value || 1000);
            selectedNode.config.maxPolls = Number(byId("jdbc-max-polls")?.value || 0);
            selectedNode.config.idField = byId("jdbc-id-field")?.value?.trim?.() || "";
            selectedNode.config.timestampField = byId("jdbc-timestamp-field")?.value?.trim?.() || "";
            const jdbc = selectedNode.operator === "JDBC_SOURCE";
            const count = selectedNode.config.readMode === "FULL" ? Number(byId("mysql-source-partition-num").value || 1) : 1;
            selectedNode.config[jdbc ? "splitCount" : "partitionNum"] = count;
            selectedNode.config[jdbc ? "splitColumn" : "partitionColumn"] = byId("mysql-source-partition-column").value.trim();
            selectedNode.config[jdbc ? "splitLowerBound" : "partitionLowerBound"] = byId("mysql-source-partition-lower-bound").value.trim();
            selectedNode.config[jdbc ? "splitUpperBound" : "partitionUpperBound"] = byId("mysql-source-partition-upper-bound").value.trim();
            if (jdbc && count > 1) {
                selectedNode.config.cursorType = byId("jdbc-split-type").value;
            }
            selectedNode.config.format = "JSON";
        } else if (selectedNode.operator === "ELASTICSEARCH_SOURCE") {
            selectedNode.config.hosts = splitTopics(byId("elasticsearch-hosts")?.value || "");
            selectedNode.config.index = byId("elasticsearch-index")?.value?.trim?.() || "";
            selectedNode.config.source = splitTopics(byId("elasticsearch-source-fields")?.value || "");
            selectedNode.config.query = parseJsonValue(byId("elasticsearch-query")?.value || "{}", {});
            selectedNode.config.readMode = byId("elasticsearch-read-mode")?.value || "FULL";
            selectedNode.config.cursorField = byId("elasticsearch-cursor-field")?.value?.trim?.() || "";
            selectedNode.config.cursorType = byId("elasticsearch-cursor-type")?.value || "STRING";
            selectedNode.config.initialCursorValue = byId("elasticsearch-initial-cursor-value")?.value?.trim?.() || "";
            selectedNode.config.pollIntervalMillis = Number(byId("elasticsearch-poll-interval-millis")?.value || 5000);
            selectedNode.config.splitCount = Number(byId("elasticsearch-split-count").value || 1);
            selectedNode.config.scrollSize = Number(byId("elasticsearch-scroll-size")?.value || 100);
            selectedNode.config.scrollTime = byId("elasticsearch-scroll-time")?.value?.trim?.() || "1m";
            selectedNode.config.maxPolls = Number(byId("elasticsearch-max-polls")?.value || 0);
            selectedNode.config.idField = byId("elasticsearch-id-field")?.value?.trim?.() || "";
            selectedNode.config.timestampField = byId("elasticsearch-timestamp-field")?.value?.trim?.() || "";
            selectedNode.config.authType = byId("elasticsearch-auth-type")?.value || "NONE";
            selectedNode.config.username = selectedNode.config.authType === "BASIC"
                ? byId("elasticsearch-username")?.value?.trim?.() || ""
                : "";
            selectedNode.config.password = selectedNode.config.authType === "BASIC"
                ? byId("elasticsearch-password")?.value || ""
                : "";
            selectedNode.config.apiKey = selectedNode.config.authType === "API_KEY"
                ? byId("elasticsearch-api-key")?.value?.trim?.() || ""
                : "";
            selectedNode.config.format = "JSON";
        } else if (selectedNode.operator === "INFLUXDB_SOURCE") {
            selectedNode.config.url = byId("influxdb-url")?.value?.trim?.() || "";
            selectedNode.config.database = byId("influxdb-database")?.value?.trim?.() || "";
            selectedNode.config.sql = byId("influxdb-sql")?.value?.trim?.() || "";
            selectedNode.config.schema = parseJsonValue(byId("influxdb-schema")?.value || "{}", {});
            selectedNode.config.epoch = byId("influxdb-epoch")?.value?.trim?.() || "ms";
            selectedNode.config.queryTimeoutSeconds = Number(byId("influxdb-query-timeout-seconds")?.value || 30);
            selectedNode.config.connectTimeoutMillis = Number(byId("influxdb-connect-timeout-millis")?.value || 10000);
            selectedNode.config.readMode = byId("influxdb-read-mode")?.value || "FULL";
            selectedNode.config.cursorField = byId("influxdb-cursor-field")?.value?.trim?.() || "";
            selectedNode.config.cursorType = byId("influxdb-cursor-type")?.value || "STRING";
            readInfluxDbSplits(selectedNode.config);
            selectedNode.config.initialCursorValue = byId("influxdb-initial-cursor-value")?.value?.trim?.() || "";
            selectedNode.config.pollIntervalMillis = Number(byId("influxdb-poll-interval-millis")?.value || 5000);
            selectedNode.config.maxPolls = Number(byId("influxdb-max-polls")?.value || 0);
            selectedNode.config.idField = byId("influxdb-id-field")?.value?.trim?.() || "";
            selectedNode.config.timestampField = byId("influxdb-timestamp-field")?.value?.trim?.() || "";
            selectedNode.config.username = byId("influxdb-username")?.value?.trim?.() || "";
            selectedNode.config.password = byId("influxdb-password")?.value || "";
            selectedNode.config.format = "JSON";
        } else if (selectedNode.operator === "HDFS_FILE_SOURCE") {
            selectedNode.config["fs.defaultFS"] = byId("hdfs-file-default-fs")?.value?.trim?.() || "";
            selectedNode.config.path = byId("hdfs-file-path")?.value?.trim?.() || "";
            selectedNode.config.file_format_type = byId("hdfs-file-format-type")?.value || "JSON";
            selectedNode.config.schema = parseJsonValue(byId("hdfs-file-schema")?.value || "{}", {});
            selectedNode.config.read_columns = splitTopics(byId("hdfs-file-read-columns")?.value || "");
            selectedNode.config.field_delimiter = byId("hdfs-file-field-delimiter")?.value || "\\001";
            selectedNode.config.row_delimiter = byId("hdfs-file-row-delimiter")?.value || "\\n";
            selectedNode.config.skip_header_row_number = Number(byId("hdfs-file-skip-header-row-number")?.value || 0);
            selectedNode.config.csv_use_header_line = Boolean(byId("hdfs-file-csv-use-header-line")?.checked);
            selectedNode.config.encoding = byId("hdfs-file-encoding")?.value?.trim?.() || "UTF-8";
            selectedNode.config.compress_codec = byId("hdfs-file-compress-codec")?.value?.trim?.() || "none";
            selectedNode.config.parse_partition_from_path = Boolean(byId("hdfs-file-parse-partition-from-path")?.checked);
            selectedNode.config.file_filter_pattern = byId("hdfs-file-filter-pattern")?.value?.trim?.() || "";
            selectedNode.config.readMode = byId("hdfs-file-read-mode")?.value || "FULL";
            selectedNode.config.pollIntervalMillis = Number(byId("hdfs-file-poll-interval-millis")?.value || 5000);
            selectedNode.config.maxPolls = Number(byId("hdfs-file-max-polls")?.value || 0);
            selectedNode.config.idField = byId("hdfs-file-id-field")?.value?.trim?.() || "";
            selectedNode.config.timestampField = byId("hdfs-file-timestamp-field")?.value?.trim?.() || "";
            selectedNode.config.hdfs_site_path = byId("hdfs-file-hdfs-site-path")?.value?.trim?.() || "";
            selectedNode.config.kerberos_principal = byId("hdfs-file-kerberos-principal")?.value?.trim?.() || "";
            selectedNode.config.kerberos_keytab_path = byId("hdfs-file-kerberos-keytab-path")?.value?.trim?.() || "";
            selectedNode.config.format = selectedNode.config.file_format_type;
        } else {
            selectedNode.config.bootstrapServers = byId("source-bootstrap-servers")?.value?.trim?.() || "";
            selectedNode.config.topics = splitTopics(byId("source-topics")?.value || "");
            selectedNode.config.groupId = byId("source-group-id")?.value?.trim?.() || "";
            selectedNode.config.consumeMode = byId("source-consume-mode")?.value || "earliest";
            selectedNode.config.commitOnCheckpoint = Boolean(byId("source-commit-on-checkpoint")?.checked);
            const authConfig = readKafkaAuthConfig(
                "source-auth-type",
                "source-auth-username",
                "source-auth-password",
                "source-scram-mechanism"
            );
            Object.assign(selectedNode.config, authConfig);
            selectedNode.config.format = byId("source-format")?.value || "JSON";
        }
    } else if (selectedNode.type === "TRANSFORMER") {
        switch (selectedNode.operator) {
            case "PUT":
                selectedNode.config.field = byId("put-field")?.value?.trim?.() || "";
                selectedNode.config.valueMode = byId("put-value-mode")?.value || "LITERAL";
                selectedNode.config.referenceField = byId("put-reference-field")?.value?.trim?.() || "";
                selectedNode.config.template = byId("put-template-value")?.value || "";
                selectedNode.config.value = putStoredValue(selectedNode.config.valueMode,
                        byId("put-literal-value")?.value?.trim?.() || "",
                        selectedNode.config.referenceField,
                        selectedNode.config.template);
                break;
            case "PRUNE":
                selectedNode.config.fields = collectPruneFieldInputs();
                break;
            case "RENAME":
                selectedNode.config.mapping = collectRenameMappingInputs();
                break;
            case "DESERIALIZE":
                selectedNode.config.field = byId("deserialize-field")?.value?.trim?.() || "";
                selectedNode.config.targetField = byId("deserialize-target-field")?.value?.trim?.() || "";
                selectedNode.config.format = byId("deserialize-format")?.value || "JSON";
                selectedNode.config.fieldNames = splitTopics(byId("deserialize-field-names")?.value || "");
                selectedNode.config.delimiter = byId("deserialize-delimiter")?.value || ",";
                break;
            case "SERIALIZE":
                selectedNode.config.sourceFields = splitTopics(byId("serialize-source-fields")?.value || "");
                selectedNode.config.targetField = byId("serialize-target-field")?.value?.trim?.() || "";
                selectedNode.config.format = byId("serialize-format")?.value || "JSON";
                selectedNode.config.delimiter = byId("serialize-delimiter")?.value || ",";
                break;
            case "FILTER":
                selectedNode.config.condition = byId("filter-condition")?.value?.trim?.() || "";
                break;
            case "GROK":
                selectedNode.config.inputField = byId("grok-input-field")?.value?.trim?.() || "";
                selectedNode.config.outputField = byId("grok-output-field")?.value?.trim?.() || "";
                selectedNode.config.pattern = byId("grok-pattern")?.value || "";
                break;
            case "CAST":
                selectedNode.config.inputField = byId("cast-input-field")?.value?.trim?.() || "";
                selectedNode.config.outputMode = byId("cast-output-mode")?.value || "OVERWRITE";
                selectedNode.config.outputField = castStoredOutputField(
                        selectedNode.config.inputField,
                        selectedNode.config.outputMode,
                        byId("cast-output-field")?.value?.trim?.() || "");
                selectedNode.config.targetType = byId("cast-target-type")?.value || "STRING";
                break;
            case "EVAL":
                selectedNode.config.targetField = byId("eval-target-field")?.value?.trim?.() || "";
                selectedNode.config.expression = byId("eval-expression")?.value?.trim?.() || "";
                selectedNode.config.outputMode = byId("eval-output-mode")?.value || "OVERWRITE";
                selectedNode.config.errorStrategy = byId("eval-error-strategy")?.value || "KEEP_ORIGINAL";
                break;
            case "DEDUPLICATE":
                selectedNode.config.keyFields = splitTopics(byId("deduplicate-key-fields")?.value || "");
                selectedNode.config.timeMode = byId("deduplicate-time-mode")?.value || "PROCESSING_TIME";
                selectedNode.config.ttlSeconds = Number(byId("deduplicate-ttl-seconds")?.value || 3600);
                selectedNode.config.eventTimeField = byId("deduplicate-event-time-field")?.value?.trim?.() || "";
                selectedNode.config.windowSeconds = Number(byId("deduplicate-window-seconds")?.value || 300);
                selectedNode.config.watermarkDelaySeconds = Number(byId("deduplicate-watermark-delay-seconds")?.value || 30);
                selectedNode.config.keepStrategy = byId("deduplicate-keep-strategy")?.value || "FIRST";
                selectedNode.config.lateDataStrategy = byId("deduplicate-late-data-strategy")?.value || "DISCARD";
                selectedNode.config.duplicateStrategy = byId("deduplicate-duplicate-strategy")?.value || "DISCARD";
                break;
            case "LOOKUP_ENRICH":
                selectedNode.config.sourceField = byId("lookup-enrich-source-field")?.value?.trim?.() || "";
                selectedNode.config.targetField = byId("lookup-enrich-target-field")?.value?.trim?.() || "";
                selectedNode.config.entries = collectLookupEnrichEntries();
                selectedNode.config.missingStrategy = byId("lookup-enrich-missing-strategy")?.value || "KEEP_ORIGINAL";
                selectedNode.config.overwriteTargetField = Boolean(byId("lookup-enrich-overwrite-target-field")?.checked);
                break;
            case "LOOKUP_JOIN":
                selectedNode.config.sourceField = byId("lookup-join-source-field")?.value?.trim?.() || "";
                selectedNode.config.targetField = byId("lookup-join-target-field")?.value?.trim?.() || "";
                selectedNode.config.joinType = byId("lookup-join-type")?.value || "LEFT";
                selectedNode.config.missingStrategy = byId("lookup-join-missing-strategy")?.value || "KEEP_ORIGINAL";
                selectedNode.config.overwriteTargetField = Boolean(byId("lookup-join-overwrite-target-field")?.checked);
                selectedNode.config.entries = collectLookupJoinEntries();
                break;
            case "STREAM_JOIN":
                selectedNode.config.leftKeyField = byId("stream-join-left-key-field")?.value?.trim?.() || "";
                selectedNode.config.rightKeyField = byId("stream-join-right-key-field")?.value?.trim?.() || "";
                selectedNode.config.targetField = byId("stream-join-target-field")?.value?.trim?.() || "";
                selectedNode.config.joinType = byId("stream-join-type")?.value || "LEFT";
                selectedNode.config.missingStrategy = byId("stream-join-missing-strategy")?.value || "KEEP_ORIGINAL";
                selectedNode.config.overwriteTargetField = Boolean(byId("stream-join-overwrite-target-field")?.checked);
                selectedNode.config.timeMode = byId("stream-join-time-mode")?.value || "PROCESSING_TIME";
                selectedNode.config.timeUnit = byId("stream-join-time-unit")?.value || "SECONDS";
                selectedNode.config.windowBefore = Number(byId("stream-join-window-before")?.value || 60);
                selectedNode.config.windowAfter = Number(byId("stream-join-window-after")?.value || 60);
                selectedNode.config.watermarkDelay = Number(byId("stream-join-watermark-delay")?.value || 30);
                selectedNode.config.lateDataStrategy = byId("stream-join-late-data-strategy")?.value || "DROP";
                break;
            case "FLATTEN":
                selectedNode.config.sourceField = byId("flatten-source-field")?.value?.trim?.() || "";
                selectedNode.config.targetPrefix = byId("flatten-target-prefix")?.value?.trim?.() || "";
                selectedNode.config.delimiter = byId("flatten-delimiter")?.value || "_";
                selectedNode.config.removeSourceField = Boolean(byId("flatten-remove-source-field")?.checked);
                break;
            case "EXPLODE":
                selectedNode.config.sourceField = byId("explode-source-field")?.value?.trim?.() || "";
                selectedNode.config.targetField = byId("explode-target-field")?.value?.trim?.() || "";
                selectedNode.config.keepEmpty = Boolean(byId("explode-keep-empty")?.checked);
                break;
            case "DATA_QUALITY":
                selectedNode.config.mode = byId("data-quality-mode")?.value || "DIRTY_PORT";
                selectedNode.config.errorField = byId("data-quality-error-field")?.value?.trim?.() || "_streamcraft_quality_errors";
                selectedNode.config.rules = collectDataQualityRules().map(rule => {
                    const nextRule = {
                        field: rule.field,
                        ruleType: rule.ruleType || "NOT_NULL",
                        ruleName: rule.ruleName,
                        customMessage: rule.customMessage || ""
                    };
                    if (rule.ruleType === "TYPE") {
                        nextRule.valueType = rule.valueType || "STRING";
                    }
                    if (rule.ruleType === "RANGE") {
                        if (rule.min !== "") nextRule.min = Number(rule.min);
                        if (rule.max !== "") nextRule.max = Number(rule.max);
                    }
                    if (rule.ruleType === "LENGTH") {
                        if (rule.minLength !== "") nextRule.minLength = Number(rule.minLength);
                        if (rule.maxLength !== "") nextRule.maxLength = Number(rule.maxLength);
                    }
                    if (rule.ruleType === "ENUM") {
                        nextRule.enumValues = splitTopics(rule.enumValues || "");
                    }
                    if (rule.ruleType === "REGEX") {
                        nextRule.pattern = rule.pattern || "";
                    }
                    return nextRule;
                });
                break;
            case "TIME_DERIVE":
                selectedNode.config.sourceField = byId("time-derive-source-field")?.value?.trim?.() || "";
                selectedNode.config.sourceFormat = byId("time-derive-source-format")?.value || "AUTO";
                selectedNode.config.sourcePattern = byId("time-derive-source-pattern")?.value?.trim?.() || "";
                selectedNode.config.sourceTimeZone = byId("time-derive-source-time-zone")?.value?.trim?.() || "UTC";
                selectedNode.config.outputTimeZone = byId("time-derive-output-time-zone")?.value?.trim?.() || "UTC";
                selectedNode.config.parseErrorStrategy = byId("time-derive-parse-error-strategy")?.value || "KEEP_ORIGINAL";
                selectedNode.config.derivations = collectTimeDeriveItems();
                break;
            case "MASK_HASH":
                selectedNode.config.rules = collectMaskHashRules();
                break;
            case "CASE_WHEN":
                selectedNode.config.targetField = byId("case-when-target-field")?.value?.trim?.() || "";
                selectedNode.config.cases = collectCaseWhenItems();
                const caseWhenDefaultMode = byId("case-when-default-mode")?.value || "NONE";
                selectedNode.config.defaultMode = caseWhenDefaultMode;
                selectedNode.config.defaultValue = caseWhenDefaultMode === "VALUE" ? byId("case-when-default-value")?.value || "" : "";
                selectedNode.config.defaultExpression = caseWhenDefaultMode === "EXPRESSION" ? byId("case-when-default-expression")?.value?.trim?.() || "" : "";
                break;
            case "ROUTE":
                selectedNode.config.matchMode = byId("route-match-mode")?.value || "FIRST_MATCH";
                selectedNode.config.includeUnmatched = Boolean(byId("route-include-unmatched")?.checked);
                selectedNode.config.unmatchedPort = byId("route-unmatched-port")?.value?.trim?.() || "unmatched";
                selectedNode.config.routes = collectRouteItems();
                break;
            case "AGGREGATE":
                selectedNode.config.mode = byId("aggregate-mode")?.value || "GLOBAL";
                selectedNode.config.groupBy = splitTopics(byId("aggregate-group-by")?.value || "");
                selectedNode.config.windowType = byId("aggregate-window-type")?.value || "TUMBLING_TIME";
                selectedNode.config.timeMode = byId("aggregate-time-mode")?.value || "PROCESSING_TIME";
                selectedNode.config.timeUnit = byId("aggregate-time-unit")?.value || "SECONDS";
                selectedNode.config.windowSize = Number(byId("aggregate-window-size")?.value || 60);
                selectedNode.config.windowSlide = Number(byId("aggregate-window-slide")?.value || 10);
                selectedNode.config.watermarkDelay = Number(byId("aggregate-watermark-delay")?.value || 30);
                selectedNode.config.eventTimeField = byId("aggregate-event-time-field")?.value?.trim?.() || "";
                selectedNode.config.eventTimeUnit = byId("aggregate-event-time-unit")?.value || "MILLISECONDS";
                selectedNode.config.outputMode = byId("aggregate-output-mode")?.value || "NESTED";
                selectedNode.config.windowStartField = byId("aggregate-window-start-field")?.value?.trim?.() || "windowStart";
                selectedNode.config.windowEndField = byId("aggregate-window-end-field")?.value?.trim?.() || "windowEnd";
                selectedNode.config.countWindowSize = Number(byId("aggregate-count-window-size")?.value || 100);
                selectedNode.config.aggregations = collectAggregateItems();
                break;
            case "CUSTOM_CODE":
                selectedNode.config.language = "JAVA";
                selectedNode.config.compilePattern = "SOURCE_CODE";
                selectedNode.config.className = byId("custom-code-class-name")?.value?.trim?.() || "";
                selectedNode.config.sourceCode = byId("custom-code-source")?.value || "";
                selectedNode.config.errorStrategy = byId("custom-code-error-strategy")?.value || "KEEP_ORIGINAL";
                break;
            default:
                break;
        }
        selectedNode.config.note = byId("transform-note")?.value?.trim?.() || "";
    } else if (selectedNode.type === "SINK") {
        if (catalogEntryForOperator(selectedNode.operator)?.controls) return;
        if (selectedNode.operator === "MYSQL_SINK") {
            selectedNode.config.url = byId("jdbc-sink-url")?.value.trim() || "";
            selectedNode.config.username = byId("jdbc-sink-username")?.value.trim() || "";
            selectedNode.config.password = byId("jdbc-sink-password")?.value || "";
            selectedNode.config.database = byId("mysql-sink-database")?.value.trim() || "";
            selectedNode.config.table = byId("mysql-sink-table")?.value.trim() || "";
            selectedNode.config.writeMode = byId("jdbc-sink-write-mode").value;
            selectedNode.config.enableUpsert = selectedNode.config.writeMode === "UPSERT";
            selectedNode.config.fields = splitTopics(byId("jdbc-sink-fields")?.value || "");
            selectedNode.config.primaryKeys = splitTopics(byId("jdbc-sink-key-fields")?.value || "");
            selectedNode.config.batchSize = Number(byId("jdbc-sink-batch-size")?.value || 1000);
            selectedNode.config.batchIntervalMs = Number(byId("jdbc-sink-flush-interval-millis")?.value || 5000);
        } else if (selectedNode.operator === "JDBC_SINK") {
            selectedNode.config.url = byId("jdbc-sink-url")?.value?.trim?.() || "";
            selectedNode.config.driver = byId("jdbc-sink-driver")?.value?.trim?.() || "";
            selectedNode.config.username = byId("jdbc-sink-username")?.value?.trim?.() || "";
            selectedNode.config.password = byId("jdbc-sink-password")?.value || "";
            selectedNode.config.tablePath = byId("jdbc-sink-table-path")?.value?.trim?.() || "";
            selectedNode.config.writeMode = byId("jdbc-sink-write-mode")?.value || "INSERT";
            if ("enableUpsert" in selectedNode.config) selectedNode.config.enableUpsert = selectedNode.config.writeMode === "UPSERT";
            selectedNode.config.fields = splitTopics(byId("jdbc-sink-fields")?.value || "");
            selectedNode.config.keyFields = splitTopics(byId("jdbc-sink-key-fields")?.value || "");
            selectedNode.config.batchSize = Number(byId("jdbc-sink-batch-size")?.value || 500);
            selectedNode.config.flushIntervalMillis = Number(byId("jdbc-sink-flush-interval-millis")?.value || 5000);
        } else if (selectedNode.operator === "ELASTICSEARCH_SINK") {
            selectedNode.config.hosts = splitTopics(byId("elasticsearch-sink-hosts")?.value || "");
            selectedNode.config.index = byId("elasticsearch-sink-index")?.value?.trim?.() || "";
            selectedNode.config.indexType = byId("elasticsearch-sink-index-type")?.value?.trim?.() || "";
            selectedNode.config.primaryKeys = splitTopics(byId("elasticsearch-sink-primary-keys")?.value || "");
            selectedNode.config.keyDelimiter = byId("elasticsearch-sink-key-delimiter")?.value || "_";
            selectedNode.config.fields = splitTopics(byId("elasticsearch-sink-fields")?.value || "");
            selectedNode.config.maxBatchSize = Number(byId("elasticsearch-sink-max-batch-size")?.value || 10);
            selectedNode.config.flushIntervalMillis = Number(byId("elasticsearch-sink-flush-interval-millis")?.value || 5000);
            selectedNode.config.maxRetryCount = Number(byId("elasticsearch-sink-max-retry-count")?.value || 3);
            selectedNode.config.authType = byId("elasticsearch-sink-auth-type")?.value || "NONE";
            selectedNode.config.username = selectedNode.config.authType === "BASIC"
                ? byId("elasticsearch-sink-username")?.value?.trim?.() || ""
                : "";
            selectedNode.config.password = selectedNode.config.authType === "BASIC"
                ? byId("elasticsearch-sink-password")?.value || ""
                : "";
            selectedNode.config.apiKeyId = selectedNode.config.authType === "API_KEY"
                ? byId("elasticsearch-sink-api-key-id")?.value?.trim?.() || ""
                : "";
            selectedNode.config.apiKey = selectedNode.config.authType === "API_KEY"
                ? byId("elasticsearch-sink-api-key")?.value?.trim?.() || ""
                : "";
            selectedNode.config.apiKeyEncoded = selectedNode.config.authType === "API_KEY_ENCODED"
                ? byId("elasticsearch-sink-api-key-encoded")?.value?.trim?.() || ""
                : "";
        } else if (selectedNode.operator === "INFLUXDB_SINK") {
            selectedNode.config.url = byId("influxdb-sink-url")?.value?.trim?.() || "";
            selectedNode.config.database = byId("influxdb-sink-database")?.value?.trim?.() || "";
            selectedNode.config.measurement = byId("influxdb-sink-measurement")?.value?.trim?.() || "";
            selectedNode.config.keyTime = byId("influxdb-sink-key-time")?.value?.trim?.() || "time";
            selectedNode.config.keyTags = splitTopics(byId("influxdb-sink-key-tags")?.value || "");
            selectedNode.config.fields = splitTopics(byId("influxdb-sink-fields")?.value || "");
            selectedNode.config.batchSize = Number(byId("influxdb-sink-batch-size")?.value || 100);
            selectedNode.config.maxRetries = Number(byId("influxdb-sink-max-retries")?.value || 3);
            selectedNode.config.retryBackoffMultiplierMillis = Number(byId("influxdb-sink-retry-backoff-multiplier-millis")?.value || 100);
            selectedNode.config.maxRetryBackoffMillis = Number(byId("influxdb-sink-max-retry-backoff-millis")?.value || 1000);
            selectedNode.config.connectTimeoutMillis = Number(byId("influxdb-sink-connect-timeout-millis")?.value || 10000);
            selectedNode.config.flushIntervalMillis = Number(byId("influxdb-sink-flush-interval-millis")?.value || 5000);
            selectedNode.config.precision = byId("influxdb-sink-precision")?.value || "ms";
            selectedNode.config.username = byId("influxdb-sink-username")?.value?.trim?.() || "";
            selectedNode.config.password = byId("influxdb-sink-password")?.value || "";
        } else if (selectedNode.operator === "HDFS_FILE_SINK") {
            selectedNode.config["fs.defaultFS"] = byId("hdfs-file-sink-default-fs")?.value?.trim?.() || "";
            selectedNode.config.path = byId("hdfs-file-sink-path")?.value?.trim?.() || "";
            selectedNode.config.tmp_path = byId("hdfs-file-sink-tmp-path")?.value?.trim?.() || "";
            selectedNode.config.file_format_type = byId("hdfs-file-sink-format-type")?.value || "JSON";
            selectedNode.config.sink_columns = splitTopics(byId("hdfs-file-sink-columns")?.value || "");
            selectedNode.config.partition_by = splitTopics(byId("hdfs-file-sink-partition-by")?.value || "");
            selectedNode.config.partition_dir_expression = byId("hdfs-file-sink-partition-dir-expression")?.value?.trim?.() || "";
            selectedNode.config.is_partition_field_write_in_file = Boolean(byId("hdfs-file-sink-partition-field-write-in-file")?.checked);
            selectedNode.config.custom_filename = Boolean(byId("hdfs-file-sink-custom-filename")?.checked);
            selectedNode.config.file_name_expression = byId("hdfs-file-sink-file-name-expression")?.value?.trim?.() || "part-${now}";
            selectedNode.config.filename_time_format = byId("hdfs-file-sink-filename-time-format")?.value?.trim?.() || "yyyyMMddHHmmss";
            selectedNode.config.batch_size = Number(byId("hdfs-file-sink-batch-size")?.value || 1000);
            selectedNode.config.flushIntervalMillis = Number(byId("hdfs-file-sink-flush-interval-millis")?.value || 5000);
            selectedNode.config.field_delimiter = byId("hdfs-file-sink-field-delimiter")?.value || "\\001";
            selectedNode.config.row_delimiter = byId("hdfs-file-sink-row-delimiter")?.value || "\\n";
            selectedNode.config.csv_use_header_line = Boolean(byId("hdfs-file-sink-csv-use-header-line")?.checked);
            selectedNode.config.encoding = byId("hdfs-file-sink-encoding")?.value?.trim?.() || "UTF-8";
            selectedNode.config.compress_codec = byId("hdfs-file-sink-compress-codec")?.value?.trim?.() || "none";
            selectedNode.config.hdfs_site_path = byId("hdfs-file-sink-hdfs-site-path")?.value?.trim?.() || "";
            selectedNode.config.kerberos_principal = byId("hdfs-file-sink-kerberos-principal")?.value?.trim?.() || "";
            selectedNode.config.kerberos_keytab_path = byId("hdfs-file-sink-kerberos-keytab-path")?.value?.trim?.() || "";
        } else {
            selectedNode.config.bootstrapServers = byId("sink-bootstrap-servers")?.value?.trim?.() || "";
            selectedNode.config.topic = byId("sink-topic")?.value?.trim?.() || "";
            selectedNode.config.deliveryGuarantee = byId("sink-delivery-guarantee")?.value || "AT_LEAST_ONCE";
            if (selectedNode.config.deliveryGuarantee === "EXACTLY_ONCE") {
                selectedNode.config.transactionTimeoutMs = Number(byId("sink-transaction-timeout-ms").value || 600000);
            } else {
                delete selectedNode.config.transactionTimeoutMs;
            }
            const authConfig = readKafkaAuthConfig(
                "sink-auth-type",
                "sink-auth-username",
                "sink-auth-password",
                "sink-scram-mechanism"
            );
            Object.assign(selectedNode.config, authConfig);
            selectedNode.config.format = byId("sink-format")?.value || "JSON";
            selectedNode.config.messageField = byId("sink-message-field")?.value?.trim?.() || "_streamcraft_message";
        }
    }
}

function fillMetaForm() {
    if (byId("pipeline-name")) {
        byId("pipeline-name").value = state.pipelineMeta.name || "";
    }
    if (byId("pipeline-description")) {
        byId("pipeline-description").value = state.pipelineMeta.description || "";
    }
    updateRuntimeResourceControls();
}

function fillInspectorFromSelectedNode() {
    const selectedNode = findNodeById(state.selectedNodeId);
    if (!selectedNode) {
        return;
    }

    if (byId("node-display-name")) {
        byId("node-display-name").value = selectedNode.displayName || "";
    }

    if (selectedNode.type === "SOURCE") {
        renderSourceSampleInputs(selectedNode.config.sampleData || [""]);
        updateSourceConfigSections(selectedNode.operator);
        if (renderConnectorControls(selectedNode, "record-source-config")) return;
        if (byId("source-bootstrap-servers")) {
            byId("source-bootstrap-servers").value = selectedNode.config.bootstrapServers || "";
        }
        if (byId("source-topics")) {
            byId("source-topics").value = (selectedNode.config.topics || []).join(",");
        }
        if (byId("source-group-id")) {
            byId("source-group-id").value = selectedNode.config.groupId || "";
        }
        if (byId("source-consume-mode")) {
            byId("source-consume-mode").value = selectedNode.config.consumeMode || "earliest";
            refreshStudioSelectValue("source-consume-mode");
        }
        if (byId("source-commit-on-checkpoint")) {
            byId("source-commit-on-checkpoint").checked = selectedNode.config.commitOnCheckpoint ?? true;
            updateKafkaCommitModeUI(byId("source-commit-on-checkpoint").checked);
        }
        if (byId("source-auth-type")) {
            byId("source-auth-type").value = selectedNode.config.authType || "NONE";
            refreshStudioSelectValue("source-auth-type");
        }
        if (byId("source-auth-username")) {
            byId("source-auth-username").value = selectedNode.config.username || "";
        }
        if (byId("source-auth-password")) {
            byId("source-auth-password").value = selectedNode.config.password || "";
        }
        if (byId("source-scram-mechanism")) {
            byId("source-scram-mechanism").value = selectedNode.config.scramMechanism || "SCRAM-SHA-512";
            refreshStudioSelectValue("source-scram-mechanism");
        }
        if (byId("source-format")) {
            byId("source-format").value = selectedNode.config.format || "JSON";
            refreshStudioSelectValue("source-format");
        }
        if (byId("jdbc-url")) {
            byId("jdbc-url").value = selectedNode.config.url || "";
        }
        if (byId("jdbc-driver")) {
            byId("jdbc-driver").value = selectedNode.config.driver || "";
        }
        if (byId("jdbc-username")) {
            byId("jdbc-username").value = selectedNode.config.username || "";
        }
        if (byId("jdbc-password")) {
            byId("jdbc-password").value = selectedNode.config.password || "";
        }
        if (byId("jdbc-query")) {
            byId("jdbc-query").value = selectedNode.config.query || "";
        }
        if (byId("jdbc-table-path")) {
            byId("jdbc-table-path").value = selectedNode.config.tablePath || "";
        }
        if (byId("jdbc-read-mode")) {
            byId("jdbc-read-mode").value = selectedNode.config.readMode || "FULL";
            refreshStudioSelectValue("jdbc-read-mode");
        }
        if (byId("jdbc-cursor-field")) {
            byId("jdbc-cursor-field").value = selectedNode.config.cursorField || "";
        }
        if (byId("jdbc-cursor-type")) {
            byId("jdbc-cursor-type").value = selectedNode.config.cursorType || "STRING";
            refreshStudioSelectValue("jdbc-cursor-type");
        }
        if (byId("jdbc-initial-cursor-value")) {
            byId("jdbc-initial-cursor-value").value = selectedNode.config.initialCursorValue || "";
        }
        if (byId("jdbc-poll-interval-millis")) {
            byId("jdbc-poll-interval-millis").value = selectedNode.config.pollIntervalMillis || 5000;
        }
        if (byId("jdbc-fetch-size")) {
            byId("jdbc-fetch-size").value = selectedNode.config.fetchSize || 1000;
        }
        if (byId("jdbc-max-polls")) {
            byId("jdbc-max-polls").value = selectedNode.config.maxPolls || 0;
        }
        if (byId("jdbc-id-field")) {
            byId("jdbc-id-field").value = selectedNode.config.idField || "";
        }
        if (byId("jdbc-timestamp-field")) {
            byId("jdbc-timestamp-field").value = selectedNode.config.timestampField || "";
        }
        if (["JDBC_SOURCE", "MYSQL_SOURCE", "POSTGRESQL_SOURCE"].includes(selectedNode.operator)) {
            const jdbc = selectedNode.operator === "JDBC_SOURCE";
            const config = selectedNode.config;
            byId("mysql-source-partition-num").value = (jdbc ? config.splitCount : config.partitionNum) ?? 1;
            byId("mysql-source-partition-column").value = (jdbc ? config.splitColumn : config.partitionColumn) ?? "";
            byId("mysql-source-partition-lower-bound").value = (jdbc ? config.splitLowerBound : config.partitionLowerBound) ?? "";
            byId("mysql-source-partition-upper-bound").value = (jdbc ? config.splitUpperBound : config.partitionUpperBound) ?? "";
            byId("jdbc-split-type").value = config.cursorType === "DOUBLE" ? "DOUBLE" : "LONG";
        }
        if (byId("elasticsearch-hosts")) {
            byId("elasticsearch-hosts").value = (selectedNode.config.hosts || []).join(",");
        }
        if (byId("elasticsearch-index")) {
            byId("elasticsearch-index").value = selectedNode.config.index || "";
        }
        if (byId("elasticsearch-source-fields")) {
            byId("elasticsearch-source-fields").value = (selectedNode.config.source || []).join(",");
        }
        if (byId("elasticsearch-query")) {
            byId("elasticsearch-query").value = JSON.stringify(selectedNode.config.query || {}, null, 2);
        }
        if (byId("elasticsearch-read-mode")) {
            byId("elasticsearch-read-mode").value = selectedNode.config.readMode || "FULL";
            refreshStudioSelectValue("elasticsearch-read-mode");
        }
        if (byId("elasticsearch-cursor-field")) {
            byId("elasticsearch-cursor-field").value = selectedNode.config.cursorField || "";
        }
        if (byId("elasticsearch-cursor-type")) {
            byId("elasticsearch-cursor-type").value = selectedNode.config.cursorType || "STRING";
            refreshStudioSelectValue("elasticsearch-cursor-type");
        }
        if (byId("elasticsearch-initial-cursor-value")) {
            byId("elasticsearch-initial-cursor-value").value = selectedNode.config.initialCursorValue || "";
        }
        if (byId("elasticsearch-poll-interval-millis")) {
            byId("elasticsearch-poll-interval-millis").value = selectedNode.config.pollIntervalMillis || 5000;
        }
        byId("elasticsearch-split-count").value = selectedNode.config.splitCount ?? 1;
        if (byId("elasticsearch-scroll-size")) {
            byId("elasticsearch-scroll-size").value = selectedNode.config.scrollSize || 100;
        }
        if (byId("elasticsearch-scroll-time")) {
            byId("elasticsearch-scroll-time").value = selectedNode.config.scrollTime || "1m";
        }
        if (byId("elasticsearch-max-polls")) {
            byId("elasticsearch-max-polls").value = selectedNode.config.maxPolls || 0;
        }
        if (byId("elasticsearch-id-field")) {
            byId("elasticsearch-id-field").value = selectedNode.config.idField || "";
        }
        if (byId("elasticsearch-timestamp-field")) {
            byId("elasticsearch-timestamp-field").value = selectedNode.config.timestampField || "";
        }
        if (byId("elasticsearch-auth-type")) {
            byId("elasticsearch-auth-type").value = selectedNode.config.authType || "NONE";
            refreshStudioSelectValue("elasticsearch-auth-type");
        }
        if (byId("elasticsearch-username")) {
            byId("elasticsearch-username").value = selectedNode.config.username || "";
        }
        if (byId("elasticsearch-password")) {
            byId("elasticsearch-password").value = selectedNode.config.password || "";
        }
        if (byId("elasticsearch-api-key")) {
            byId("elasticsearch-api-key").value = selectedNode.config.apiKey || "";
        }
        if (byId("influxdb-url")) {
            byId("influxdb-url").value = selectedNode.config.url || "";
        }
        if (byId("influxdb-database")) {
            byId("influxdb-database").value = selectedNode.config.database || "";
        }
        if (byId("influxdb-sql")) {
            byId("influxdb-sql").value = selectedNode.config.sql || "";
        }
        if (byId("influxdb-schema")) {
            byId("influxdb-schema").value = JSON.stringify(selectedNode.config.schema || {}, null, 2);
        }
        if (byId("influxdb-epoch")) {
            byId("influxdb-epoch").value = selectedNode.config.epoch || "ms";
            refreshStudioSelectValue("influxdb-epoch");
        }
        if (byId("influxdb-query-timeout-seconds")) {
            byId("influxdb-query-timeout-seconds").value = selectedNode.config.queryTimeoutSeconds || 30;
        }
        if (byId("influxdb-connect-timeout-millis")) {
            byId("influxdb-connect-timeout-millis").value = selectedNode.config.connectTimeoutMillis || 10000;
        }
        if (selectedNode.operator === "INFLUXDB_SOURCE") {
            fillInfluxDbSplits(selectedNode.config);
        }
        if (byId("influxdb-read-mode")) {
            byId("influxdb-read-mode").value = selectedNode.config.readMode || "FULL";
            refreshStudioSelectValue("influxdb-read-mode");
        }
        if (byId("influxdb-cursor-field")) {
            byId("influxdb-cursor-field").value = selectedNode.config.cursorField || "";
        }
        if (byId("influxdb-cursor-type")) {
            byId("influxdb-cursor-type").value = selectedNode.config.cursorType || "STRING";
            refreshStudioSelectValue("influxdb-cursor-type");
        }
        if (byId("influxdb-initial-cursor-value")) {
            byId("influxdb-initial-cursor-value").value = selectedNode.config.initialCursorValue || "";
        }
        if (byId("influxdb-poll-interval-millis")) {
            byId("influxdb-poll-interval-millis").value = selectedNode.config.pollIntervalMillis || 5000;
        }
        if (byId("influxdb-max-polls")) {
            byId("influxdb-max-polls").value = selectedNode.config.maxPolls || 0;
        }
        if (byId("influxdb-id-field")) {
            byId("influxdb-id-field").value = selectedNode.config.idField || "";
        }
        if (byId("influxdb-timestamp-field")) {
            byId("influxdb-timestamp-field").value = selectedNode.config.timestampField || "";
        }
        if (byId("influxdb-username")) {
            byId("influxdb-username").value = selectedNode.config.username || "";
        }
        if (byId("influxdb-password")) {
            byId("influxdb-password").value = selectedNode.config.password || "";
        }
        if (byId("hdfs-file-default-fs")) {
            byId("hdfs-file-default-fs").value = selectedNode.config["fs.defaultFS"] || "";
        }
        if (byId("hdfs-file-path")) {
            byId("hdfs-file-path").value = selectedNode.config.path || "";
        }
        if (byId("hdfs-file-format-type")) {
            byId("hdfs-file-format-type").value = selectedNode.config.file_format_type || "JSON";
            refreshStudioSelectValue("hdfs-file-format-type");
        }
        if (byId("hdfs-file-schema")) {
            byId("hdfs-file-schema").value = JSON.stringify(selectedNode.config.schema || {}, null, 2);
        }
        if (byId("hdfs-file-read-columns")) {
            byId("hdfs-file-read-columns").value = (selectedNode.config.read_columns || []).join(",");
        }
        if (byId("hdfs-file-read-mode")) {
            byId("hdfs-file-read-mode").value = selectedNode.config.readMode || "FULL";
            refreshStudioSelectValue("hdfs-file-read-mode");
        }
        if (byId("hdfs-file-poll-interval-millis")) {
            byId("hdfs-file-poll-interval-millis").value = selectedNode.config.pollIntervalMillis || 5000;
        }
        if (byId("hdfs-file-max-polls")) {
            byId("hdfs-file-max-polls").value = selectedNode.config.maxPolls || 0;
        }
        if (byId("hdfs-file-filter-pattern")) {
            byId("hdfs-file-filter-pattern").value = selectedNode.config.file_filter_pattern || "";
        }
        if (byId("hdfs-file-parse-partition-from-path")) {
            byId("hdfs-file-parse-partition-from-path").checked = Boolean(selectedNode.config.parse_partition_from_path);
        }
        if (byId("hdfs-file-field-delimiter")) {
            byId("hdfs-file-field-delimiter").value = selectedNode.config.field_delimiter || "\\001";
        }
        if (byId("hdfs-file-row-delimiter")) {
            byId("hdfs-file-row-delimiter").value = selectedNode.config.row_delimiter || "\\n";
        }
        if (byId("hdfs-file-skip-header-row-number")) {
            byId("hdfs-file-skip-header-row-number").value = selectedNode.config.skip_header_row_number ?? 0;
        }
        if (byId("hdfs-file-csv-use-header-line")) {
            byId("hdfs-file-csv-use-header-line").checked = Boolean(selectedNode.config.csv_use_header_line);
        }
        if (byId("hdfs-file-encoding")) {
            byId("hdfs-file-encoding").value = selectedNode.config.encoding || "UTF-8";
        }
        if (byId("hdfs-file-compress-codec")) {
            byId("hdfs-file-compress-codec").value = selectedNode.config.compress_codec || "none";
        }
        if (byId("hdfs-file-id-field")) {
            byId("hdfs-file-id-field").value = selectedNode.config.idField || "";
        }
        if (byId("hdfs-file-timestamp-field")) {
            byId("hdfs-file-timestamp-field").value = selectedNode.config.timestampField || "";
        }
        if (byId("hdfs-file-hdfs-site-path")) {
            byId("hdfs-file-hdfs-site-path").value = selectedNode.config.hdfs_site_path || "";
        }
        if (byId("hdfs-file-kerberos-principal")) {
            byId("hdfs-file-kerberos-principal").value = selectedNode.config.kerberos_principal || "";
        }
        if (byId("hdfs-file-kerberos-keytab-path")) {
            byId("hdfs-file-kerberos-keytab-path").value = selectedNode.config.kerberos_keytab_path || "";
        }
        updateJdbcReadModeUI(selectedNode.config.readMode || "FULL");
        updateElasticsearchReadModeUI(selectedNode.config.readMode || "FULL");
        updateInfluxDbReadModeUI(selectedNode.config.readMode || "FULL");
        updateHdfsFileReadModeUI(selectedNode.config.readMode || "FULL");
        updateElasticsearchAuthUI(selectedNode.config.authType || "NONE");
        updateSourceAuthUI(selectedNode.config.authType || "NONE");
    } else if (selectedNode.type === "TRANSFORMER") {
        document.querySelectorAll(".transform-specific-config").forEach(element => {
            element.classList.add("hidden");
        });

        renderConnectorControls(selectedNode, "record-transform-config");
        switch (selectedNode.operator) {
            case "PUT":
                byId("put-config")?.classList.remove("hidden");
                if (byId("put-field")) {
                    byId("put-field").value = selectedNode.config.field || "";
                }
                const putValueMode = selectedNode.config.valueMode || inferPutValueMode(selectedNode.config.value || "");
                if (byId("put-value-mode")) {
                    byId("put-value-mode").value = putValueMode;
                    refreshStudioSelectValue("put-value-mode");
                }
                if (byId("put-literal-value")) {
                    byId("put-literal-value").value = putValueMode === "LITERAL" ? selectedNode.config.value || "" : "";
                }
                if (byId("put-reference-field")) {
                    byId("put-reference-field").value = selectedNode.config.referenceField || putReferenceField(selectedNode.config.value || "");
                }
                if (byId("put-template-value")) {
                    byId("put-template-value").value = selectedNode.config.template || selectedNode.config.value || "";
                }
                updatePutValueModeUI(putValueMode);
                break;
            case "PRUNE":
                byId("prune-config")?.classList.remove("hidden");
                renderPruneFieldInputs(selectedNode.config.fields || []);
                break;
            case "RENAME":
                byId("rename-config")?.classList.remove("hidden");
                renderRenameMappingInputs(selectedNode.config.mapping || {});
                break;
            case "DESERIALIZE":
                byId("deserialize-config")?.classList.remove("hidden");
                if (byId("deserialize-field")) {
                    byId("deserialize-field").value = selectedNode.config.field || "";
                }
                if (byId("deserialize-target-field")) {
                    byId("deserialize-target-field").value = selectedNode.config.targetField || "";
                }
                if (byId("deserialize-format")) {
                    byId("deserialize-format").value = selectedNode.config.format || "JSON";
                    refreshStudioSelectValue("deserialize-format");
                }
                if (byId("deserialize-field-names")) {
                    byId("deserialize-field-names").value = (selectedNode.config.fieldNames || []).join(",");
                }
                if (byId("deserialize-delimiter")) {
                    byId("deserialize-delimiter").value = selectedNode.config.delimiter || ",";
                }
                updateDeserializeFormatUI(selectedNode.config.format || "JSON");
                break;
            case "SERIALIZE":
                byId("serialize-config")?.classList.remove("hidden");
                if (byId("serialize-source-fields")) {
                    byId("serialize-source-fields").value = (selectedNode.config.sourceFields || []).join(",");
                }
                if (byId("serialize-target-field")) {
                    byId("serialize-target-field").value = selectedNode.config.targetField || "";
                }
                if (byId("serialize-format")) {
                    byId("serialize-format").value = selectedNode.config.format || "JSON";
                    refreshStudioSelectValue("serialize-format");
                }
                if (byId("serialize-delimiter")) {
                    byId("serialize-delimiter").value = selectedNode.config.delimiter || ",";
                }
                updateSerializeFormatUI(selectedNode.config.format || "JSON");
                break;
            case "FILTER":
                byId("filter-config")?.classList.remove("hidden");
                if (byId("filter-condition")) {
                    byId("filter-condition").value = selectedNode.config.condition || "";
                }
                break;
            case "GROK":
                byId("grok-config")?.classList.remove("hidden");
                if (byId("grok-input-field")) {
                    byId("grok-input-field").value = selectedNode.config.inputField || "";
                }
                if (byId("grok-output-field")) {
                    byId("grok-output-field").value = selectedNode.config.outputField || "";
                }
                if (byId("grok-pattern")) {
                    byId("grok-pattern").value = selectedNode.config.pattern || "";
                }
                break;
            case "CAST":
                byId("cast-config")?.classList.remove("hidden");
                if (byId("cast-input-field")) {
                    byId("cast-input-field").value = selectedNode.config.inputField || "";
                }
                const castOutputMode = selectedNode.config.outputMode || inferCastOutputMode(
                        selectedNode.config.inputField || "",
                        selectedNode.config.outputField || "");
                if (byId("cast-output-mode")) {
                    byId("cast-output-mode").value = castOutputMode;
                    refreshStudioSelectValue("cast-output-mode");
                }
                if (byId("cast-output-field")) {
                    byId("cast-output-field").value = castOutputMode === "NEW_FIELD" ? selectedNode.config.outputField || "" : "";
                }
                if (byId("cast-target-type")) {
                    byId("cast-target-type").value = selectedNode.config.targetType || "STRING";
                    refreshStudioSelectValue("cast-target-type");
                }
                updateCastOutputModeUI(castOutputMode);
                break;
            case "EVAL":
                byId("eval-config")?.classList.remove("hidden");
                if (byId("eval-target-field")) {
                    byId("eval-target-field").value = selectedNode.config.targetField || "";
                }
                if (byId("eval-expression")) {
                    byId("eval-expression").value = selectedNode.config.expression || "";
                }
                if (byId("eval-output-mode")) {
                    byId("eval-output-mode").value = selectedNode.config.outputMode || "OVERWRITE";
                    refreshStudioSelectValue("eval-output-mode");
                }
                if (byId("eval-error-strategy")) {
                    byId("eval-error-strategy").value = selectedNode.config.errorStrategy || "KEEP_ORIGINAL";
                    refreshStudioSelectValue("eval-error-strategy");
                }
                break;
            case "DEDUPLICATE":
                byId("deduplicate-config")?.classList.remove("hidden");
                if (byId("deduplicate-key-fields")) {
                    byId("deduplicate-key-fields").value = (selectedNode.config.keyFields || []).join(",");
                }
                if (byId("deduplicate-time-mode")) {
                    byId("deduplicate-time-mode").value = selectedNode.config.timeMode || "PROCESSING_TIME";
                    refreshStudioSelectValue("deduplicate-time-mode");
                }
                if (byId("deduplicate-ttl-seconds")) {
                    byId("deduplicate-ttl-seconds").value = selectedNode.config.ttlSeconds || 3600;
                }
                if (byId("deduplicate-event-time-field")) {
                    byId("deduplicate-event-time-field").value = selectedNode.config.eventTimeField || "";
                }
                if (byId("deduplicate-window-seconds")) {
                    byId("deduplicate-window-seconds").value = selectedNode.config.windowSeconds || 300;
                }
                if (byId("deduplicate-watermark-delay-seconds")) {
                    byId("deduplicate-watermark-delay-seconds").value = selectedNode.config.watermarkDelaySeconds ?? 30;
                }
                if (byId("deduplicate-keep-strategy")) {
                    byId("deduplicate-keep-strategy").value = selectedNode.config.keepStrategy || "FIRST";
                    refreshStudioSelectValue("deduplicate-keep-strategy");
                }
                if (byId("deduplicate-late-data-strategy")) {
                    byId("deduplicate-late-data-strategy").value = selectedNode.config.lateDataStrategy || "DISCARD";
                    refreshStudioSelectValue("deduplicate-late-data-strategy");
                }
                if (byId("deduplicate-duplicate-strategy")) {
                    byId("deduplicate-duplicate-strategy").value = selectedNode.config.duplicateStrategy || "DISCARD";
                    refreshStudioSelectValue("deduplicate-duplicate-strategy");
                }
                updateDeduplicateTimeModeUI(selectedNode.config.timeMode || "PROCESSING_TIME");
                break;
            case "LOOKUP_ENRICH":
                byId("lookup-enrich-config")?.classList.remove("hidden");
                if (byId("lookup-enrich-source-field")) {
                    byId("lookup-enrich-source-field").value = selectedNode.config.sourceField || "";
                }
                if (byId("lookup-enrich-target-field")) {
                    byId("lookup-enrich-target-field").value = selectedNode.config.targetField || "";
                }
                if (byId("lookup-enrich-missing-strategy")) {
                    byId("lookup-enrich-missing-strategy").value = selectedNode.config.missingStrategy || "KEEP_ORIGINAL";
                    refreshStudioSelectValue("lookup-enrich-missing-strategy");
                }
                if (byId("lookup-enrich-overwrite-target-field")) {
                    byId("lookup-enrich-overwrite-target-field").checked = Boolean(selectedNode.config.overwriteTargetField);
                }
                renderLookupEnrichEntries(selectedNode.config.entries || []);
                break;
            case "LOOKUP_JOIN":
                byId("lookup-join-config")?.classList.remove("hidden");
                if (byId("lookup-join-source-field")) {
                    byId("lookup-join-source-field").value = selectedNode.config.sourceField || "";
                }
                if (byId("lookup-join-target-field")) {
                    byId("lookup-join-target-field").value = selectedNode.config.targetField || "";
                }
                if (byId("lookup-join-type")) {
                    byId("lookup-join-type").value = selectedNode.config.joinType || "LEFT";
                    refreshStudioSelectValue("lookup-join-type");
                }
                if (byId("lookup-join-missing-strategy")) {
                    byId("lookup-join-missing-strategy").value = selectedNode.config.missingStrategy || "KEEP_ORIGINAL";
                    refreshStudioSelectValue("lookup-join-missing-strategy");
                }
                if (byId("lookup-join-overwrite-target-field")) {
                    byId("lookup-join-overwrite-target-field").checked = Boolean(selectedNode.config.overwriteTargetField);
                }
                renderLookupJoinEntries(selectedNode.config.entries || []);
                updateLookupJoinTypeUI(selectedNode.config.joinType || "LEFT");
                break;
            case "STREAM_JOIN":
                byId("stream-join-config")?.classList.remove("hidden");
                if (byId("stream-join-left-key-field")) {
                    byId("stream-join-left-key-field").value = selectedNode.config.leftKeyField || "";
                }
                if (byId("stream-join-right-key-field")) {
                    byId("stream-join-right-key-field").value = selectedNode.config.rightKeyField || "";
                }
                if (byId("stream-join-target-field")) {
                    byId("stream-join-target-field").value = selectedNode.config.targetField || "";
                }
                if (byId("stream-join-type")) {
                    byId("stream-join-type").value = selectedNode.config.joinType || "LEFT";
                    refreshStudioSelectValue("stream-join-type");
                }
                if (byId("stream-join-missing-strategy")) {
                    byId("stream-join-missing-strategy").value = selectedNode.config.missingStrategy || "KEEP_ORIGINAL";
                    refreshStudioSelectValue("stream-join-missing-strategy");
                }
                if (byId("stream-join-overwrite-target-field")) {
                    byId("stream-join-overwrite-target-field").checked = Boolean(selectedNode.config.overwriteTargetField);
                }
                if (byId("stream-join-time-mode")) {
                    byId("stream-join-time-mode").value = selectedNode.config.timeMode || "PROCESSING_TIME";
                    refreshStudioSelectValue("stream-join-time-mode");
                }
                if (byId("stream-join-time-unit")) {
                    byId("stream-join-time-unit").value = selectedNode.config.timeUnit || "SECONDS";
                    refreshStudioSelectValue("stream-join-time-unit");
                }
                if (byId("stream-join-window-before")) {
                    byId("stream-join-window-before").value = selectedNode.config.windowBefore ?? 60;
                }
                if (byId("stream-join-window-after")) {
                    byId("stream-join-window-after").value = selectedNode.config.windowAfter ?? 60;
                }
                if (byId("stream-join-watermark-delay")) {
                    byId("stream-join-watermark-delay").value = selectedNode.config.watermarkDelay ?? 30;
                }
                if (byId("stream-join-late-data-strategy")) {
                    byId("stream-join-late-data-strategy").value = selectedNode.config.lateDataStrategy || "DROP";
                }
                updateStreamJoinConfigUI(selectedNode.config.joinType || "LEFT", selectedNode.config.timeMode || "PROCESSING_TIME");
                break;
            case "FLATTEN":
                byId("flatten-config")?.classList.remove("hidden");
                if (byId("flatten-source-field")) {
                    byId("flatten-source-field").value = selectedNode.config.sourceField || "";
                }
                if (byId("flatten-target-prefix")) {
                    byId("flatten-target-prefix").value = selectedNode.config.targetPrefix || "";
                }
                if (byId("flatten-delimiter")) {
                    byId("flatten-delimiter").value = selectedNode.config.delimiter || "_";
                }
                if (byId("flatten-remove-source-field")) {
                    byId("flatten-remove-source-field").checked = Boolean(selectedNode.config.removeSourceField);
                }
                break;
            case "EXPLODE":
                byId("explode-config")?.classList.remove("hidden");
                if (byId("explode-source-field")) {
                    byId("explode-source-field").value = selectedNode.config.sourceField || "";
                }
                if (byId("explode-target-field")) {
                    byId("explode-target-field").value = selectedNode.config.targetField || "";
                }
                if (byId("explode-keep-empty")) {
                    byId("explode-keep-empty").checked = Boolean(selectedNode.config.keepEmpty);
                }
                break;
            case "DATA_QUALITY":
                byId("data-quality-config")?.classList.remove("hidden");
                if (byId("data-quality-mode")) {
                    byId("data-quality-mode").value = selectedNode.config.mode || "DIRTY_PORT";
                    refreshStudioSelectValue("data-quality-mode");
                }
                updateDataQualityModeUI(selectedNode.config.mode || "DIRTY_PORT");
                if (byId("data-quality-error-field")) {
                    byId("data-quality-error-field").value = selectedNode.config.errorField || "_streamcraft_quality_errors";
                }
                renderDataQualityRules(selectedNode.config.rules || []);
                break;
            case "TIME_DERIVE":
                byId("time-derive-config")?.classList.remove("hidden");
                if (byId("time-derive-source-field")) {
                    byId("time-derive-source-field").value = selectedNode.config.sourceField || "";
                }
                if (byId("time-derive-source-format")) {
                    byId("time-derive-source-format").value = selectedNode.config.sourceFormat || "AUTO";
                    refreshStudioSelectValue("time-derive-source-format");
                }
                if (byId("time-derive-source-pattern")) {
                    byId("time-derive-source-pattern").value = selectedNode.config.sourcePattern || "";
                }
                if (byId("time-derive-source-time-zone")) {
                    byId("time-derive-source-time-zone").value = selectedNode.config.sourceTimeZone || "UTC";
                }
                if (byId("time-derive-output-time-zone")) {
                    byId("time-derive-output-time-zone").value = selectedNode.config.outputTimeZone || "UTC";
                }
                if (byId("time-derive-parse-error-strategy")) {
                    byId("time-derive-parse-error-strategy").value = selectedNode.config.parseErrorStrategy || "KEEP_ORIGINAL";
                    refreshStudioSelectValue("time-derive-parse-error-strategy");
                }
                renderTimeDeriveItems(selectedNode.config.derivations || []);
                updateTimeDeriveSourceFormatUI(selectedNode.config.sourceFormat || "AUTO");
                break;
            case "MASK_HASH":
                byId("mask-hash-config")?.classList.remove("hidden");
                renderMaskHashRules(selectedNode.config.rules || []);
                break;
            case "CASE_WHEN":
                byId("case-when-config")?.classList.remove("hidden");
                if (byId("case-when-target-field")) {
                    byId("case-when-target-field").value = selectedNode.config.targetField || "";
                }
                renderCaseWhenItems(selectedNode.config.cases || []);
                if (byId("case-when-default-mode")) {
                    byId("case-when-default-mode").value = selectedNode.config.defaultMode || "NONE";
                    refreshStudioSelectValue("case-when-default-mode");
                }
                if (byId("case-when-default-value")) {
                    byId("case-when-default-value").value = selectedNode.config.defaultValue || "";
                }
                if (byId("case-when-default-expression")) {
                    byId("case-when-default-expression").value = selectedNode.config.defaultExpression || "";
                }
                updateCaseWhenDefaultModeUI(selectedNode.config.defaultMode || "NONE");
                break;
            case "ROUTE":
                byId("route-config")?.classList.remove("hidden");
                if (byId("route-match-mode")) {
                    byId("route-match-mode").value = selectedNode.config.matchMode || "FIRST_MATCH";
                    refreshStudioSelectValue("route-match-mode");
                }
                if (byId("route-include-unmatched")) {
                    byId("route-include-unmatched").checked = selectedNode.config.includeUnmatched !== false;
                }
                if (byId("route-unmatched-port")) {
                    byId("route-unmatched-port").value = selectedNode.config.unmatchedPort || "unmatched";
                }
                renderRouteItems(selectedNode.config.routes || []);
                updateRouteConfigUI(selectedNode.config.includeUnmatched !== false);
                break;
            case "AGGREGATE":
                byId("aggregate-config")?.classList.remove("hidden");
                if (byId("aggregate-mode")) {
                    byId("aggregate-mode").value = selectedNode.config.mode || "GLOBAL";
                    refreshStudioSelectValue("aggregate-mode");
                }
                if (byId("aggregate-group-by")) {
                    byId("aggregate-group-by").value = (selectedNode.config.groupBy || []).join(",");
                }
                if (byId("aggregate-window-type")) {
                    byId("aggregate-window-type").value = selectedNode.config.windowType || "TUMBLING_TIME";
                    refreshStudioSelectValue("aggregate-window-type");
                }
                if (byId("aggregate-time-mode")) {
                    byId("aggregate-time-mode").value = selectedNode.config.timeMode || "PROCESSING_TIME";
                    refreshStudioSelectValue("aggregate-time-mode");
                }
                if (byId("aggregate-time-unit")) {
                    byId("aggregate-time-unit").value = selectedNode.config.timeUnit || "SECONDS";
                    refreshStudioSelectValue("aggregate-time-unit");
                }
                if (byId("aggregate-window-size")) {
                    byId("aggregate-window-size").value = selectedNode.config.windowSize || 60;
                }
                if (byId("aggregate-window-slide")) {
                    byId("aggregate-window-slide").value = selectedNode.config.windowSlide || 10;
                }
                if (byId("aggregate-watermark-delay")) {
                    byId("aggregate-watermark-delay").value = selectedNode.config.watermarkDelay ?? 30;
                }
                if (byId("aggregate-event-time-field")) {
                    byId("aggregate-event-time-field").value = selectedNode.config.eventTimeField || "";
                }
                if (byId("aggregate-event-time-unit")) {
                    byId("aggregate-event-time-unit").value = selectedNode.config.eventTimeUnit || "MILLISECONDS";
                }
                if (byId("aggregate-output-mode")) {
                    byId("aggregate-output-mode").value = selectedNode.config.outputMode || "NESTED";
                    refreshStudioSelectValue("aggregate-output-mode");
                }
                if (byId("aggregate-window-start-field")) {
                    byId("aggregate-window-start-field").value = selectedNode.config.windowStartField || "windowStart";
                }
                if (byId("aggregate-window-end-field")) {
                    byId("aggregate-window-end-field").value = selectedNode.config.windowEndField || "windowEnd";
                }
                if (byId("aggregate-count-window-size")) {
                    byId("aggregate-count-window-size").value = selectedNode.config.countWindowSize || 100;
                }
                renderAggregateItems(selectedNode.config.aggregations || []);
                updateAggregateConfigUI(selectedNode.config.mode || "GLOBAL", selectedNode.config.windowType || "TUMBLING_TIME", selectedNode.config.timeMode || "PROCESSING_TIME");
                break;
            case "CUSTOM_CODE":
                byId("custom-code-config")?.classList.remove("hidden");
                if (byId("custom-code-class-name")) {
                    byId("custom-code-class-name").value = selectedNode.config.className || "";
                }
                if (byId("custom-code-source")) {
                    byId("custom-code-source").value = selectedNode.config.sourceCode || "";
                }
                if (byId("custom-code-error-strategy")) {
                    byId("custom-code-error-strategy").value = selectedNode.config.errorStrategy || "KEEP_ORIGINAL";
                    refreshStudioSelectValue("custom-code-error-strategy");
                }
                break;
            default:
                break;
        }

        if (byId("transform-note")) {
            byId("transform-note").value = selectedNode.config.note || "";
        }
    } else if (selectedNode.type === "SINK") {
        updateSinkConfigSections(selectedNode.operator);
        if (renderConnectorControls(selectedNode, "record-sink-config")) return;
        const mysqlSink = selectedNode.operator === "MYSQL_SINK";
        if (byId("sink-bootstrap-servers")) {
            byId("sink-bootstrap-servers").value = selectedNode.config.bootstrapServers || "";
        }
        if (byId("sink-topic")) {
            byId("sink-topic").value = selectedNode.config.topic || "";
        }
        byId("sink-transaction-timeout-ms").value = selectedNode.config.transactionTimeoutMs ?? 600000;
        if (byId("sink-delivery-guarantee")) {
            byId("sink-delivery-guarantee").value = selectedNode.config.deliveryGuarantee || "AT_LEAST_ONCE";
            refreshStudioSelectValue("sink-delivery-guarantee");
        }
        if (byId("sink-auth-type")) {
            byId("sink-auth-type").value = selectedNode.config.authType || "NONE";
            refreshStudioSelectValue("sink-auth-type");
        }
        if (byId("sink-auth-username")) {
            byId("sink-auth-username").value = selectedNode.config.username || "";
        }
        if (byId("sink-auth-password")) {
            byId("sink-auth-password").value = selectedNode.config.password || "";
        }
        if (byId("sink-scram-mechanism")) {
            byId("sink-scram-mechanism").value = selectedNode.config.scramMechanism || "SCRAM-SHA-512";
            refreshStudioSelectValue("sink-scram-mechanism");
        }
        if (byId("sink-format")) {
            byId("sink-format").value = selectedNode.config.format || "JSON";
            refreshStudioSelectValue("sink-format");
        }
        if (byId("sink-message-field")) {
            byId("sink-message-field").value = selectedNode.config.messageField || "_streamcraft_message";
        }
        if (byId("jdbc-sink-url")) {
            byId("jdbc-sink-url").value = selectedNode.config.url || "";
        }
        if (byId("jdbc-sink-driver")) {
            byId("jdbc-sink-driver").value = selectedNode.config.driver || "";
        }
        if (byId("jdbc-sink-username")) {
            byId("jdbc-sink-username").value = selectedNode.config.username || "";
        }
        if (byId("jdbc-sink-password")) {
            byId("jdbc-sink-password").value = selectedNode.config.password || "";
        }
        if (byId("jdbc-sink-table-path")) {
            byId("jdbc-sink-table-path").value = selectedNode.config.tablePath || "";
        }
        if (byId("jdbc-sink-write-mode")) {
            byId("jdbc-sink-write-mode").value = selectedNode.config.writeMode || "INSERT";
            refreshStudioSelectValue("jdbc-sink-write-mode");
        }
        if (byId("jdbc-sink-fields")) {
            byId("jdbc-sink-fields").value = (selectedNode.config.fields || []).join(",");
        }
        if (byId("jdbc-sink-key-fields")) {
            byId("jdbc-sink-key-fields").value = ((mysqlSink ? selectedNode.config.primaryKeys : selectedNode.config.keyFields) || []).join(",");
        }
        if (byId("jdbc-sink-batch-size")) {
            byId("jdbc-sink-batch-size").value = selectedNode.config.batchSize || (mysqlSink ? 1000 : 500);
        }
        if (byId("jdbc-sink-flush-interval-millis")) {
            byId("jdbc-sink-flush-interval-millis").value = (mysqlSink ? selectedNode.config.batchIntervalMs : selectedNode.config.flushIntervalMillis) ?? 5000;
        }
        if (mysqlSink) {
            byId("mysql-sink-database").value = selectedNode.config.database || "";
            byId("mysql-sink-table").value = selectedNode.config.table || "";
        }
        if (byId("elasticsearch-sink-hosts")) {
            byId("elasticsearch-sink-hosts").value = (selectedNode.config.hosts || []).join(",");
        }
        if (byId("elasticsearch-sink-index")) {
            byId("elasticsearch-sink-index").value = selectedNode.config.index || "";
        }
        if (byId("elasticsearch-sink-index-type")) {
            byId("elasticsearch-sink-index-type").value = selectedNode.config.indexType || "";
        }
        if (byId("elasticsearch-sink-primary-keys")) {
            byId("elasticsearch-sink-primary-keys").value = (selectedNode.config.primaryKeys || []).join(",");
        }
        if (byId("elasticsearch-sink-key-delimiter")) {
            byId("elasticsearch-sink-key-delimiter").value = selectedNode.config.keyDelimiter || "_";
        }
        if (byId("elasticsearch-sink-fields")) {
            byId("elasticsearch-sink-fields").value = (selectedNode.config.fields || []).join(",");
        }
        if (byId("elasticsearch-sink-max-batch-size")) {
            byId("elasticsearch-sink-max-batch-size").value = selectedNode.config.maxBatchSize || 10;
        }
        if (byId("elasticsearch-sink-flush-interval-millis")) {
            byId("elasticsearch-sink-flush-interval-millis").value = selectedNode.config.flushIntervalMillis || 5000;
        }
        if (byId("elasticsearch-sink-max-retry-count")) {
            byId("elasticsearch-sink-max-retry-count").value = selectedNode.config.maxRetryCount ?? 3;
        }
        if (byId("elasticsearch-sink-auth-type")) {
            byId("elasticsearch-sink-auth-type").value = selectedNode.config.authType || "NONE";
            refreshStudioSelectValue("elasticsearch-sink-auth-type");
        }
        if (byId("elasticsearch-sink-username")) {
            byId("elasticsearch-sink-username").value = selectedNode.config.username || "";
        }
        if (byId("elasticsearch-sink-password")) {
            byId("elasticsearch-sink-password").value = selectedNode.config.password || "";
        }
        if (byId("elasticsearch-sink-api-key-id")) {
            byId("elasticsearch-sink-api-key-id").value = selectedNode.config.apiKeyId || "";
        }
        if (byId("elasticsearch-sink-api-key")) {
            byId("elasticsearch-sink-api-key").value = selectedNode.config.apiKey || "";
        }
        if (byId("elasticsearch-sink-api-key-encoded")) {
            byId("elasticsearch-sink-api-key-encoded").value = selectedNode.config.apiKeyEncoded || "";
        }
        if (byId("influxdb-sink-url")) {
            byId("influxdb-sink-url").value = selectedNode.config.url || "";
        }
        if (byId("influxdb-sink-database")) {
            byId("influxdb-sink-database").value = selectedNode.config.database || "";
        }
        if (byId("influxdb-sink-measurement")) {
            byId("influxdb-sink-measurement").value = selectedNode.config.measurement || "";
        }
        if (byId("influxdb-sink-key-time")) {
            byId("influxdb-sink-key-time").value = selectedNode.config.keyTime || "time";
        }
        if (byId("influxdb-sink-key-tags")) {
            byId("influxdb-sink-key-tags").value = (selectedNode.config.keyTags || []).join(",");
        }
        if (byId("influxdb-sink-fields")) {
            byId("influxdb-sink-fields").value = (selectedNode.config.fields || []).join(",");
        }
        if (byId("influxdb-sink-batch-size")) {
            byId("influxdb-sink-batch-size").value = selectedNode.config.batchSize || 100;
        }
        if (byId("influxdb-sink-max-retries")) {
            byId("influxdb-sink-max-retries").value = selectedNode.config.maxRetries ?? 3;
        }
        if (byId("influxdb-sink-retry-backoff-multiplier-millis")) {
            byId("influxdb-sink-retry-backoff-multiplier-millis").value = selectedNode.config.retryBackoffMultiplierMillis || 100;
        }
        if (byId("influxdb-sink-max-retry-backoff-millis")) {
            byId("influxdb-sink-max-retry-backoff-millis").value = selectedNode.config.maxRetryBackoffMillis || 1000;
        }
        if (byId("influxdb-sink-connect-timeout-millis")) {
            byId("influxdb-sink-connect-timeout-millis").value = selectedNode.config.connectTimeoutMillis || 10000;
        }
        if (byId("influxdb-sink-flush-interval-millis")) {
            byId("influxdb-sink-flush-interval-millis").value = selectedNode.config.flushIntervalMillis || 5000;
        }
        if (byId("influxdb-sink-precision")) {
            byId("influxdb-sink-precision").value = selectedNode.config.precision || "ms";
            refreshStudioSelectValue("influxdb-sink-precision");
        }
        if (byId("influxdb-sink-username")) {
            byId("influxdb-sink-username").value = selectedNode.config.username || "";
        }
        if (byId("influxdb-sink-password")) {
            byId("influxdb-sink-password").value = selectedNode.config.password || "";
        }
        if (byId("hdfs-file-sink-default-fs")) {
            byId("hdfs-file-sink-default-fs").value = selectedNode.config["fs.defaultFS"] || "";
        }
        if (byId("hdfs-file-sink-path")) {
            byId("hdfs-file-sink-path").value = selectedNode.config.path || "";
        }
        if (byId("hdfs-file-sink-tmp-path")) {
            byId("hdfs-file-sink-tmp-path").value = selectedNode.config.tmp_path || "/tmp/streamcraft/hdfs-file";
        }
        if (byId("hdfs-file-sink-format-type")) {
            byId("hdfs-file-sink-format-type").value = selectedNode.config.file_format_type || "JSON";
            refreshStudioSelectValue("hdfs-file-sink-format-type");
        }
        if (byId("hdfs-file-sink-columns")) {
            byId("hdfs-file-sink-columns").value = (selectedNode.config.sink_columns || []).join(",");
        }
        if (byId("hdfs-file-sink-partition-by")) {
            byId("hdfs-file-sink-partition-by").value = (selectedNode.config.partition_by || []).join(",");
        }
        if (byId("hdfs-file-sink-partition-dir-expression")) {
            byId("hdfs-file-sink-partition-dir-expression").value = selectedNode.config.partition_dir_expression || "";
        }
        if (byId("hdfs-file-sink-partition-field-write-in-file")) {
            byId("hdfs-file-sink-partition-field-write-in-file").checked = selectedNode.config.is_partition_field_write_in_file ?? true;
        }
        if (byId("hdfs-file-sink-custom-filename")) {
            byId("hdfs-file-sink-custom-filename").checked = Boolean(selectedNode.config.custom_filename);
        }
        if (byId("hdfs-file-sink-file-name-expression")) {
            byId("hdfs-file-sink-file-name-expression").value = selectedNode.config.file_name_expression || "part-${now}";
        }
        if (byId("hdfs-file-sink-filename-time-format")) {
            byId("hdfs-file-sink-filename-time-format").value = selectedNode.config.filename_time_format || "yyyyMMddHHmmss";
        }
        if (byId("hdfs-file-sink-batch-size")) {
            byId("hdfs-file-sink-batch-size").value = selectedNode.config.batch_size || 1000;
        }
        if (byId("hdfs-file-sink-flush-interval-millis")) {
            byId("hdfs-file-sink-flush-interval-millis").value = selectedNode.config.flushIntervalMillis || 5000;
        }
        if (byId("hdfs-file-sink-field-delimiter")) {
            byId("hdfs-file-sink-field-delimiter").value = selectedNode.config.field_delimiter || "\\001";
        }
        if (byId("hdfs-file-sink-row-delimiter")) {
            byId("hdfs-file-sink-row-delimiter").value = selectedNode.config.row_delimiter || "\\n";
        }
        if (byId("hdfs-file-sink-csv-use-header-line")) {
            byId("hdfs-file-sink-csv-use-header-line").checked = Boolean(selectedNode.config.csv_use_header_line);
        }
        if (byId("hdfs-file-sink-encoding")) {
            byId("hdfs-file-sink-encoding").value = selectedNode.config.encoding || "UTF-8";
        }
        if (byId("hdfs-file-sink-compress-codec")) {
            byId("hdfs-file-sink-compress-codec").value = selectedNode.config.compress_codec || "none";
        }
        if (byId("hdfs-file-sink-hdfs-site-path")) {
            byId("hdfs-file-sink-hdfs-site-path").value = selectedNode.config.hdfs_site_path || "";
        }
        if (byId("hdfs-file-sink-kerberos-principal")) {
            byId("hdfs-file-sink-kerberos-principal").value = selectedNode.config.kerberos_principal || "";
        }
        if (byId("hdfs-file-sink-kerberos-keytab-path")) {
            byId("hdfs-file-sink-kerberos-keytab-path").value = selectedNode.config.kerberos_keytab_path || "";
        }
        updateSinkAuthUI(selectedNode.config.authType || "NONE");
        updateSinkFormatUI(selectedNode.config.format || "JSON");
        updateKafkaDeliveryGuaranteeUI(selectedNode.config.deliveryGuarantee || "AT_LEAST_ONCE");
        updateJdbcSinkWriteModeUI(byId("jdbc-sink-write-mode")?.value || "INSERT");
        updateElasticsearchSinkAuthUI(selectedNode.config.authType || "NONE");
        updateHdfsFileSinkFilenameUI(Boolean(selectedNode.config.custom_filename));
    }
}

function renderInspector() {
    const selectedNode = findNodeById(state.selectedNodeId);
    const pipelineMetaPanel = byId("pipeline-meta-panel");
    const nodeDetailPanel = byId("node-detail-panel");
    const title = byId("selected-node-title");
    const tag = byId("selected-node-tag");
    const sourcePanel = byId("source-config-panel");
    const transformPanel = byId("transform-config-panel");
    const sinkPanel = byId("sink-config-panel");

    if (pipelineMetaPanel) {
        pipelineMetaPanel.classList.toggle("hidden", Boolean(selectedNode));
    }
    if (nodeDetailPanel) {
        nodeDetailPanel.classList.toggle("hidden", !selectedNode);
    }

    if (title) {
        title.textContent = selectedNode
            ? t("studio.node.configTitle", "{0} configuration", [nodeDisplayTitle(selectedNode)])
            : t("studio.node.selectPrompt", "Select a node");
    }
    if (tag) {
        tag.textContent = selectedNode ? selectedNode.type : "NONE";
        tag.className = selectedNode
            ? "sc-pill bg-blue-50 dark:bg-blue-500/10 text-blue-700 dark:text-blue-200 border border-blue-200 dark:border-blue-500/30"
            : "sc-pill bg-slate-200 dark:bg-slate-800 text-slate-700 dark:text-slate-300 border border-slate-300 dark:border-slate-600";
    }
    if (sourcePanel) {
        sourcePanel.classList.toggle("active", selectedNode?.type === "SOURCE");
    }
    if (transformPanel) {
        transformPanel.classList.toggle("active", selectedNode?.type === "TRANSFORMER");
    }
    if (sinkPanel) {
        sinkPanel.classList.toggle("active", selectedNode?.type === "SINK");
    }

    fillInspectorFromSelectedNode();
}

function bindInspectorInputs() {
    if (!isEditorMode()) {
        return;
    }

    [
        "node-display-name",
        "source-bootstrap-servers",
        "source-topics",
        "source-group-id",
        "source-consume-mode",
        "source-commit-on-checkpoint",
        "source-auth-type",
        "source-auth-username",
        "source-auth-password",
        "source-scram-mechanism",
        "source-format",
        "jdbc-url",
        "jdbc-driver",
        "jdbc-username",
        "jdbc-password",
        "jdbc-query",
        "jdbc-table-path",
        "jdbc-read-mode",
        "jdbc-cursor-field",
        "jdbc-cursor-type",
        "jdbc-initial-cursor-value",
        "jdbc-poll-interval-millis",
        "jdbc-fetch-size",
        "jdbc-max-polls",
        "jdbc-id-field",
        "jdbc-timestamp-field",
        "mysql-source-partition-num",
        "jdbc-split-type",
        "mysql-source-partition-column",
        "mysql-source-partition-lower-bound",
        "mysql-source-partition-upper-bound",
        "elasticsearch-hosts",
        "elasticsearch-index",
        "elasticsearch-source-fields",
        "elasticsearch-query",
        "elasticsearch-read-mode",
        "elasticsearch-split-count",
        "elasticsearch-cursor-field",
        "elasticsearch-cursor-type",
        "elasticsearch-initial-cursor-value",
        "elasticsearch-poll-interval-millis",
        "elasticsearch-scroll-size",
        "elasticsearch-scroll-time",
        "elasticsearch-max-polls",
        "elasticsearch-id-field",
        "elasticsearch-timestamp-field",
        "elasticsearch-auth-type",
        "elasticsearch-username",
        "elasticsearch-password",
        "elasticsearch-api-key",
        "influxdb-url",
        "influxdb-database",
        "influxdb-sql",
        "influxdb-schema",
        "influxdb-epoch",
        "influxdb-query-timeout-seconds",
        "influxdb-connect-timeout-millis",
        "influxdb-read-mode",
        "influxdb-split-measurements",
        "influxdb-split-count",
        "influxdb-split-type",
        "influxdb-split-field",
        "influxdb-split-start",
        "influxdb-split-end",
        "influxdb-split-overlap",
        "influxdb-cursor-field",
        "influxdb-cursor-type",
        "influxdb-initial-cursor-value",
        "influxdb-poll-interval-millis",
        "influxdb-max-polls",
        "influxdb-id-field",
        "influxdb-timestamp-field",
        "influxdb-username",
        "influxdb-password",
        "hdfs-file-default-fs",
        "hdfs-file-path",
        "hdfs-file-format-type",
        "hdfs-file-schema",
        "hdfs-file-read-columns",
        "hdfs-file-read-mode",
        "hdfs-file-poll-interval-millis",
        "hdfs-file-max-polls",
        "hdfs-file-filter-pattern",
        "hdfs-file-parse-partition-from-path",
        "hdfs-file-field-delimiter",
        "hdfs-file-row-delimiter",
        "hdfs-file-skip-header-row-number",
        "hdfs-file-csv-use-header-line",
        "hdfs-file-encoding",
        "hdfs-file-compress-codec",
        "hdfs-file-id-field",
        "hdfs-file-timestamp-field",
        "hdfs-file-hdfs-site-path",
        "hdfs-file-kerberos-principal",
        "hdfs-file-kerberos-keytab-path",
        "put-field",
        "put-value-mode",
        "put-literal-value",
        "put-reference-field",
        "put-template-value",
        "deserialize-field",
        "deserialize-target-field",
        "deserialize-format",
        "deserialize-field-names",
        "deserialize-delimiter",
        "serialize-source-fields",
        "serialize-target-field",
        "serialize-format",
        "serialize-delimiter",
        "filter-condition",
        "grok-input-field",
        "grok-output-field",
        "grok-pattern",
        "cast-input-field",
        "cast-output-mode",
        "cast-output-field",
        "cast-target-type",
        "eval-target-field",
        "eval-expression",
        "eval-output-mode",
        "eval-error-strategy",
        "deduplicate-key-fields",
        "deduplicate-time-mode",
        "deduplicate-ttl-seconds",
        "deduplicate-event-time-field",
        "deduplicate-window-seconds",
        "deduplicate-watermark-delay-seconds",
        "deduplicate-keep-strategy",
        "deduplicate-late-data-strategy",
        "deduplicate-duplicate-strategy",
        "lookup-enrich-source-field",
        "lookup-enrich-target-field",
        "lookup-enrich-missing-strategy",
        "lookup-enrich-overwrite-target-field",
        "lookup-enrich-entry-list",
        "lookup-join-source-field",
        "lookup-join-target-field",
        "lookup-join-type",
        "lookup-join-missing-strategy",
        "lookup-join-overwrite-target-field",
        "lookup-join-entry-list",
        "stream-join-left-key-field",
        "stream-join-right-key-field",
        "stream-join-target-field",
        "stream-join-type",
        "stream-join-missing-strategy",
        "stream-join-overwrite-target-field",
        "stream-join-time-mode",
        "stream-join-time-unit",
        "stream-join-window-before",
        "stream-join-window-after",
        "stream-join-watermark-delay",
        "stream-join-late-data-strategy",
        "flatten-source-field",
        "flatten-target-prefix",
        "flatten-delimiter",
        "flatten-remove-source-field",
        "explode-source-field",
        "explode-target-field",
        "explode-keep-empty",
        "data-quality-mode",
        "data-quality-error-field",
        "data-quality-rule-list",
        "time-derive-source-field",
        "time-derive-source-format",
        "time-derive-source-pattern",
        "time-derive-source-time-zone",
        "time-derive-output-time-zone",
        "time-derive-parse-error-strategy",
        "case-when-target-field",
        "case-when-default-mode",
        "case-when-default-value",
        "case-when-default-expression",
        "route-match-mode",
        "route-include-unmatched",
        "route-unmatched-port",
        "aggregate-mode",
        "aggregate-group-by",
        "aggregate-window-type",
        "aggregate-time-mode",
        "aggregate-time-unit",
        "aggregate-window-size",
        "aggregate-window-slide",
        "aggregate-watermark-delay",
        "aggregate-event-time-field",
        "aggregate-event-time-unit",
        "aggregate-output-mode",
        "aggregate-window-start-field",
        "aggregate-window-end-field",
        "aggregate-count-window-size",
        "custom-code-class-name",
        "custom-code-source",
        "custom-code-error-strategy",
        "transform-note",
        "sink-bootstrap-servers",
        "sink-topic",
        "sink-delivery-guarantee",
        "sink-transaction-timeout-ms",
        "sink-auth-type",
        "sink-auth-username",
        "sink-auth-password",
        "sink-scram-mechanism",
        "sink-format",
        "sink-message-field",
        "jdbc-sink-url",
        "jdbc-sink-driver",
        "jdbc-sink-username",
        "jdbc-sink-password",
        "jdbc-sink-table-path",
        "mysql-sink-database",
        "mysql-sink-table",
        "jdbc-sink-write-mode",
        "jdbc-sink-fields",
        "jdbc-sink-key-fields",
        "jdbc-sink-batch-size",
        "jdbc-sink-flush-interval-millis",
        "elasticsearch-sink-hosts",
        "elasticsearch-sink-index",
        "elasticsearch-sink-index-type",
        "elasticsearch-sink-primary-keys",
        "elasticsearch-sink-key-delimiter",
        "elasticsearch-sink-fields",
        "elasticsearch-sink-max-batch-size",
        "elasticsearch-sink-flush-interval-millis",
        "elasticsearch-sink-max-retry-count",
        "elasticsearch-sink-auth-type",
        "elasticsearch-sink-username",
        "elasticsearch-sink-password",
        "elasticsearch-sink-api-key-id",
        "elasticsearch-sink-api-key",
        "elasticsearch-sink-api-key-encoded",
        "influxdb-sink-url",
        "influxdb-sink-database",
        "influxdb-sink-measurement",
        "influxdb-sink-key-time",
        "influxdb-sink-key-tags",
        "influxdb-sink-fields",
        "influxdb-sink-batch-size",
        "influxdb-sink-max-retries",
        "influxdb-sink-retry-backoff-multiplier-millis",
        "influxdb-sink-max-retry-backoff-millis",
        "influxdb-sink-connect-timeout-millis",
        "influxdb-sink-flush-interval-millis",
        "influxdb-sink-precision",
        "influxdb-sink-username",
        "influxdb-sink-password",
        "hdfs-file-sink-default-fs",
        "hdfs-file-sink-path",
        "hdfs-file-sink-tmp-path",
        "hdfs-file-sink-format-type",
        "hdfs-file-sink-columns",
        "hdfs-file-sink-partition-by",
        "hdfs-file-sink-partition-dir-expression",
        "hdfs-file-sink-partition-field-write-in-file",
        "hdfs-file-sink-custom-filename",
        "hdfs-file-sink-file-name-expression",
        "hdfs-file-sink-filename-time-format",
        "hdfs-file-sink-batch-size",
        "hdfs-file-sink-flush-interval-millis",
        "hdfs-file-sink-field-delimiter",
        "hdfs-file-sink-row-delimiter",
        "hdfs-file-sink-csv-use-header-line",
        "hdfs-file-sink-encoding",
        "hdfs-file-sink-compress-codec",
        "hdfs-file-sink-hdfs-site-path",
        "hdfs-file-sink-kerberos-principal",
        "hdfs-file-sink-kerberos-keytab-path"
    ].forEach(id => {
        const element = byId(id);
        if (!element) {
            return;
        }

        const handler = () => {
            syncSelectedNodeConfigFromInspector();
            markDirty();
            renderHeader();
        };

        element.addEventListener("input", handler);
        element.addEventListener("change", handler);
    });

    byId("source-consume-mode")?.addEventListener("change", () => {
        const node = findNodeById(state.selectedNodeId);
        if (node?.operator === "KAFKA_SOURCE") renderConnectorControls(node, "record-source-config");
    });

    byId("add-source-sample-button")?.addEventListener("click", () => {
        appendSourceSampleInput("");
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("source-sample-list")?.addEventListener("input", event => {
        if (!event.target.matches("[data-role='source-sample-input']")) {
            return;
        }
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("source-sample-list")?.addEventListener("click", event => {
        const removeButton = event.target.closest("[data-role='remove-source-sample']");
        if (!removeButton) {
            return;
        }
        const item = removeButton.closest("[data-role='source-sample-item']");
        if (!item) {
            return;
        }
        const items = Array.from(byId("source-sample-list")?.children || []);
        const index = items.indexOf(item);
        if (index < 0) {
            return;
        }
        removeSourceSampleInput(index);
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("add-rename-mapping-button")?.addEventListener("click", () => {
        appendRenameMappingInput("", "");
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("add-prune-field-button")?.addEventListener("click", () => {
        appendPruneFieldInput("");
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("prune-field-list")?.addEventListener("input", event => {
        if (!event.target.matches("[data-role='prune-field-name']")) {
            return;
        }
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("prune-field-list")?.addEventListener("click", event => {
        const removeButton = event.target.closest("[data-role='remove-prune-field']");
        if (!removeButton) {
            return;
        }
        const item = removeButton.closest("[data-role='prune-field-item']");
        if (!item) {
            return;
        }
        const items = Array.from(byId("prune-field-list")?.children || []);
        const index = items.indexOf(item);
        if (index < 0) {
            return;
        }
        removePruneFieldInput(index);
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("rename-mapping-list")?.addEventListener("input", event => {
        if (!event.target.matches("[data-role='rename-source-field']") && !event.target.matches("[data-role='rename-target-field']")) {
            return;
        }
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("rename-mapping-list")?.addEventListener("click", event => {
        const removeButton = event.target.closest("[data-role='remove-rename-mapping']");
        if (!removeButton) {
            return;
        }
        const item = removeButton.closest("[data-role='rename-mapping-item']");
        if (!item) {
            return;
        }
        const items = Array.from(byId("rename-mapping-list")?.children || []);
        const index = items.indexOf(item);
        if (index < 0) {
            return;
        }
        removeRenameMappingInput(index);
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("add-lookup-enrich-entry-button")?.addEventListener("click", () => {
        appendLookupEnrichEntry("", "");
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("lookup-enrich-entry-list")?.addEventListener("input", event => {
        if (!event.target.matches("[data-role='lookup-enrich-entry-key']") && !event.target.matches("[data-role='lookup-enrich-entry-value']")) {
            return;
        }
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("lookup-enrich-entry-list")?.addEventListener("click", event => {
        const removeButton = event.target.closest("[data-role='remove-lookup-enrich-entry']");
        if (!removeButton) {
            return;
        }
        const item = removeButton.closest("[data-role='lookup-enrich-entry-item']");
        if (!item) {
            return;
        }
        const items = Array.from(byId("lookup-enrich-entry-list")?.children || []);
        const index = items.indexOf(item);
        if (index < 0) {
            return;
        }
        removeLookupEnrichEntry(index);
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("lookup-enrich-entry-list")?.addEventListener("change", event => {
        if (!event.target.matches("[data-role='lookup-enrich-entry-value-type']")) {
            return;
        }
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("add-lookup-join-entry-button")?.addEventListener("click", () => {
        appendLookupJoinEntry();
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("lookup-join-entry-list")?.addEventListener("input", event => {
        if (!event.target.matches("[data-role='lookup-join-entry-key']")
                && !event.target.matches("[data-role='lookup-join-field-name']")
                && !event.target.matches("[data-role='lookup-join-field-value']")) {
            return;
        }
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("lookup-join-entry-list")?.addEventListener("change", event => {
        if (!event.target.matches("[data-role='lookup-join-field-type']")) {
            return;
        }
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("lookup-join-entry-list")?.addEventListener("click", event => {
        const addFieldButton = event.target.closest("[data-role='add-lookup-join-field']");
        const removeFieldButton = event.target.closest("[data-role='remove-lookup-join-field']");
        const removeEntryButton = event.target.closest("[data-role='remove-lookup-join-entry']");
        if (!addFieldButton && !removeFieldButton && !removeEntryButton) {
            return;
        }

        const entryItems = Array.from(byId("lookup-join-entry-list")?.children || []);
        if (addFieldButton) {
            const entryItem = addFieldButton.closest("[data-role='lookup-join-entry-item']");
            const entryIndex = entryItems.indexOf(entryItem);
            if (entryIndex >= 0) {
                appendLookupJoinField(entryIndex);
            }
        } else if (removeFieldButton) {
            const entryItem = removeFieldButton.closest("[data-role='lookup-join-entry-item']");
            const fieldItems = Array.from(entryItem?.querySelectorAll("[data-role='lookup-join-field-item']") || []);
            const entryIndex = entryItems.indexOf(entryItem);
            const fieldIndex = fieldItems.indexOf(removeFieldButton.closest("[data-role='lookup-join-field-item']"));
            if (entryIndex >= 0 && fieldIndex >= 0) {
                removeLookupJoinField(entryIndex, fieldIndex);
            }
        } else if (removeEntryButton) {
            const entryIndex = entryItems.indexOf(removeEntryButton.closest("[data-role='lookup-join-entry-item']"));
            if (entryIndex >= 0) {
                removeLookupJoinEntry(entryIndex);
            }
        }

        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("lookup-join-type")?.addEventListener("change", event => {
        updateLookupJoinTypeUI(event.target.value || "LEFT");
    });

    byId("add-data-quality-rule-button")?.addEventListener("click", () => {
        appendDataQualityRule();
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("data-quality-rule-list")?.addEventListener("input", event => {
        if (!event.target.matches("[data-role='data-quality-rule-field']")
                && !event.target.matches("[data-role='data-quality-rule-min']")
                && !event.target.matches("[data-role='data-quality-rule-max']")
                && !event.target.matches("[data-role='data-quality-rule-min-length']")
                && !event.target.matches("[data-role='data-quality-rule-max-length']")
                && !event.target.matches("[data-role='data-quality-rule-enum-values']")
                && !event.target.matches("[data-role='data-quality-rule-pattern']")
                && !event.target.matches("[data-role='data-quality-rule-name']")
                && !event.target.matches("[data-role='data-quality-rule-message']")) {
            return;
        }
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("data-quality-rule-list")?.addEventListener("change", event => {
        if (!event.target.matches("[data-role='data-quality-rule-kind']")
                && !event.target.matches("[data-role='data-quality-rule-value-type']")) {
            return;
        }
        if (event.target.matches("[data-role='data-quality-rule-kind']")) {
            updateDataQualityRuleUI(event.target.closest("[data-role='data-quality-rule-item']"));
        }
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("data-quality-rule-list")?.addEventListener("click", event => {
        const removeButton = event.target.closest("[data-role='remove-data-quality-rule']");
        if (!removeButton) {
            return;
        }
        const item = removeButton.closest("[data-role='data-quality-rule-item']");
        if (!item) {
            return;
        }
        const items = Array.from(byId("data-quality-rule-list")?.children || []);
        const index = items.indexOf(item);
        if (index < 0) {
            return;
        }
        removeDataQualityRule(index);
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("data-quality-mode")?.addEventListener("change", () => {
        updateDataQualityModeUI(byId("data-quality-mode")?.value || "DIRTY_PORT");
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("time-derive-source-format")?.addEventListener("change", () => {
        updateTimeDeriveSourceFormatUI(byId("time-derive-source-format")?.value || "AUTO");
    });

    byId("add-time-derive-item-button")?.addEventListener("click", () => {
        appendTimeDeriveItem();
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("time-derive-derivation-list")?.addEventListener("input", event => {
        if (!event.target.matches("[data-role='time-derive-output-field']")
                && !event.target.matches("[data-role='time-derive-pattern']")) {
            return;
        }
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("time-derive-derivation-list")?.addEventListener("change", event => {
        if (!event.target.matches("[data-role='time-derive-type']")) {
            return;
        }
        const item = event.target.closest("[data-role='time-derive-derivation-item']");
        if (item) {
            updateTimeDeriveDerivationUI(item);
        }
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("time-derive-derivation-list")?.addEventListener("click", event => {
        const item = event.target.closest("[data-role='time-derive-derivation-item']");
        if (!item) {
            return;
        }
        const items = Array.from(byId("time-derive-derivation-list")?.children || []);
        const index = items.indexOf(item);
        if (index < 0) {
            return;
        }
        if (event.target.closest("[data-role='move-time-derive-up']")) {
            moveTimeDeriveItem(index, -1);
        } else if (event.target.closest("[data-role='move-time-derive-down']")) {
            moveTimeDeriveItem(index, 1);
        } else if (event.target.closest("[data-role='remove-time-derive']")) {
            removeTimeDeriveItem(index);
        } else {
            return;
        }
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("route-include-unmatched")?.addEventListener("change", () => {
        updateRouteConfigUI(Boolean(byId("route-include-unmatched")?.checked));
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
        renderNodes();
        scheduleEdgeRefresh();
    });

    byId("add-route-item-button")?.addEventListener("click", () => {
        appendRouteItem();
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
        renderNodes();
        scheduleEdgeRefresh();
    });

    byId("route-rule-list")?.addEventListener("input", event => {
        if (!event.target.matches("[data-role='route-port-id']")
                && !event.target.matches("[data-role='route-condition']")) {
            return;
        }
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
        renderNodes();
        scheduleEdgeRefresh();
    });

    byId("route-rule-list")?.addEventListener("click", event => {
        const item = event.target.closest("[data-role='route-rule-item']");
        if (!item) {
            return;
        }
        const items = Array.from(byId("route-rule-list")?.children || []);
        const index = items.indexOf(item);
        if (index < 0) {
            return;
        }
        if (event.target.closest("[data-role='move-route-up']")) {
            moveRouteItem(index, -1);
        } else if (event.target.closest("[data-role='move-route-down']")) {
            moveRouteItem(index, 1);
        } else if (event.target.closest("[data-role='remove-route']")) {
            removeRouteItem(index);
        } else {
            return;
        }
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
        renderNodes();
        scheduleEdgeRefresh();
    });

    byId("add-mask-hash-rule-button")?.addEventListener("click", () => {
        appendMaskHashRule();
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("mask-hash-rule-list")?.addEventListener("input", event => {
        if (!event.target.matches("[data-role='mask-hash-source-field']")
                && !event.target.matches("[data-role='mask-hash-target-field']")
                && !event.target.matches("[data-role='mask-hash-mask-char']")
                && !event.target.matches("[data-role='mask-hash-keep-first']")
                && !event.target.matches("[data-role='mask-hash-keep-last']")
                && !event.target.matches("[data-role='mask-hash-salt']")) {
            return;
        }
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("mask-hash-rule-list")?.addEventListener("change", event => {
        if (!event.target.matches("[data-role='mask-hash-action']")
                && !event.target.matches("[data-role='mask-hash-algorithm']")) {
            return;
        }
        const item = event.target.closest("[data-role='mask-hash-rule-item']");
        if (item) {
            updateMaskHashActionUI(item);
        }
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("mask-hash-rule-list")?.addEventListener("click", event => {
        const item = event.target.closest("[data-role='mask-hash-rule-item']");
        if (!item) {
            return;
        }
        const items = Array.from(byId("mask-hash-rule-list")?.children || []);
        const index = items.indexOf(item);
        if (index < 0) {
            return;
        }
        if (event.target.closest("[data-role='move-mask-hash-up']")) {
            moveMaskHashRule(index, -1);
        } else if (event.target.closest("[data-role='move-mask-hash-down']")) {
            moveMaskHashRule(index, 1);
        } else if (event.target.closest("[data-role='remove-mask-hash']")) {
            removeMaskHashRule(index);
        } else {
            return;
        }
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("add-case-when-item-button")?.addEventListener("click", () => {
        appendCaseWhenItem();
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("case-when-rule-list")?.addEventListener("input", event => {
        if (!event.target.matches("[data-role='case-when-condition']")
                && !event.target.matches("[data-role='case-when-value']")
                && !event.target.matches("[data-role='case-when-expression']")) {
            return;
        }
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("case-when-rule-list")?.addEventListener("change", event => {
        if (!event.target.matches("[data-role='case-when-value-mode']")) {
            return;
        }
        const item = event.target.closest("[data-role='case-when-rule-item']");
        if (item) {
            updateCaseWhenValueModeUI(item);
        }
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("case-when-rule-list")?.addEventListener("click", event => {
        const item = event.target.closest("[data-role='case-when-rule-item']");
        if (!item) {
            return;
        }
        const items = Array.from(byId("case-when-rule-list")?.children || []);
        const index = items.indexOf(item);
        if (index < 0) {
            return;
        }
        if (event.target.closest("[data-role='move-case-when-up']")) {
            moveCaseWhenItem(index, -1);
        } else if (event.target.closest("[data-role='move-case-when-down']")) {
            moveCaseWhenItem(index, 1);
        } else if (event.target.closest("[data-role='remove-case-when']")) {
            removeCaseWhenItem(index);
        } else {
            return;
        }
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("case-when-default-mode")?.addEventListener("change", () => {
        updateCaseWhenDefaultModeUI(byId("case-when-default-mode")?.value || "NONE");
    });

    byId("put-value-mode")?.addEventListener("change", () => {
        updatePutValueModeUI(byId("put-value-mode")?.value || "LITERAL");
    });

    ["cast-target-type", "aggregate-time-mode", "aggregate-window-type", "deduplicate-time-mode", "stream-join-time-mode"].forEach(id => {
        byId(id)?.addEventListener("change", () => {
            const node = findNodeById(state.selectedNodeId);
            if (node?.type === "TRANSFORMER") renderConnectorControls(node, "record-transform-config");
        });
    });

    byId("cast-output-mode")?.addEventListener("change", () => {
        updateCastOutputModeUI(byId("cast-output-mode")?.value || "OVERWRITE");
    });

    byId("deduplicate-time-mode")?.addEventListener("change", () => {
        updateDeduplicateTimeModeUI(byId("deduplicate-time-mode")?.value || "PROCESSING_TIME");
    });

    ["aggregate-mode", "aggregate-window-type", "aggregate-time-mode"].forEach(id => {
        byId(id)?.addEventListener("change", () => {
            updateAggregateConfigUI(
                byId("aggregate-mode")?.value || "GLOBAL",
                byId("aggregate-window-type")?.value || "TUMBLING_TIME",
                byId("aggregate-time-mode")?.value || "PROCESSING_TIME"
            );
        });
    });

    byId("aggregate-output-mode")?.addEventListener("change", () => {
        updateAggregateOutputModeUI(byId("aggregate-output-mode")?.value || "NESTED");
    });

    ["stream-join-type", "stream-join-time-mode"].forEach(id => {
        byId(id)?.addEventListener("change", () => {
            updateStreamJoinConfigUI(
                byId("stream-join-type")?.value || "LEFT",
                byId("stream-join-time-mode")?.value || "PROCESSING_TIME"
            );
        });
    });

    byId("add-aggregate-item-button")?.addEventListener("click", () => {
        appendAggregateItem();
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("aggregate-item-list")?.addEventListener("input", event => {
        if (!event.target.matches("[data-role='aggregate-field']")
                && !event.target.matches("[data-role='aggregate-sort-field']")
                && !event.target.matches("[data-role='aggregate-output-field']")
                && !event.target.matches("[data-role='aggregate-limit']")) {
            return;
        }
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("aggregate-item-list")?.addEventListener("change", event => {
        if (!event.target.matches("[data-role='aggregate-function']")
                && !event.target.matches("[data-role='aggregate-sort-direction']")) {
            return;
        }
        const item = event.target.closest("[data-role='aggregate-item']");
        if (item) {
            updateAggregateItemVisibility(item);
        }
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("aggregate-item-list")?.addEventListener("click", event => {
        const removeButton = event.target.closest("[data-role='remove-aggregate-item']");
        if (!removeButton) {
            return;
        }
        const item = removeButton.closest("[data-role='aggregate-item']");
        if (!item) {
            return;
        }
        const items = Array.from(byId("aggregate-item-list")?.children || []);
        const index = items.indexOf(item);
        if (index < 0) {
            return;
        }
        removeAggregateItem(index);
        syncSelectedNodeConfigFromInspector();
        markDirty();
        renderHeader();
    });

    byId("sink-format")?.addEventListener("change", () => {
        updateSinkFormatUI(byId("sink-format")?.value || "JSON");
    });

    byId("sink-delivery-guarantee")?.addEventListener("change", () => {
        updateKafkaDeliveryGuaranteeUI(byId("sink-delivery-guarantee")?.value || "AT_LEAST_ONCE");
    });

    byId("deserialize-format")?.addEventListener("change", () => {
        updateDeserializeFormatUI(byId("deserialize-format")?.value || "JSON");
    });

    byId("serialize-format")?.addEventListener("change", () => {
        updateSerializeFormatUI(byId("serialize-format")?.value || "JSON");
    });

    byId("source-auth-type")?.addEventListener("change", () => {
        updateSourceAuthUI(byId("source-auth-type")?.value || "NONE");
    });

    byId("source-commit-on-checkpoint")?.addEventListener("change", () => {
        updateKafkaCommitModeUI(Boolean(byId("source-commit-on-checkpoint")?.checked));
    });

    byId("jdbc-read-mode")?.addEventListener("change", () => {
        updateJdbcReadModeUI(byId("jdbc-read-mode")?.value || "FULL");
    });
    byId("mysql-source-partition-num")?.addEventListener("input", () => {
        updateJdbcReadModeUI(byId("jdbc-read-mode")?.value || "FULL");
    });

    byId("elasticsearch-read-mode")?.addEventListener("change", () => {
        updateElasticsearchReadModeUI(byId("elasticsearch-read-mode")?.value || "FULL");
    });

    const updateInfluxDbFields = () => updateInfluxDbReadModeUI(byId("influxdb-read-mode").value);
    byId("influxdb-read-mode").addEventListener("change", updateInfluxDbFields);
    byId("influxdb-split-type").addEventListener("change", updateInfluxDbFields);
    byId("influxdb-split-measurements").addEventListener("input", updateInfluxDbFields);
    byId("influxdb-split-count").addEventListener("input", updateInfluxDbFields);

    byId("hdfs-file-read-mode")?.addEventListener("change", () => {
        updateHdfsFileReadModeUI(byId("hdfs-file-read-mode")?.value || "FULL");
    });

    byId("elasticsearch-auth-type")?.addEventListener("change", () => {
        updateElasticsearchAuthUI(byId("elasticsearch-auth-type")?.value || "NONE");
    });

    byId("sink-auth-type")?.addEventListener("change", () => {
        updateSinkAuthUI(byId("sink-auth-type")?.value || "NONE");
    });

    byId("jdbc-sink-write-mode")?.addEventListener("change", () => {
        updateJdbcSinkWriteModeUI(byId("jdbc-sink-write-mode")?.value || "INSERT");
    });

    byId("elasticsearch-sink-auth-type")?.addEventListener("change", () => {
        updateElasticsearchSinkAuthUI(byId("elasticsearch-sink-auth-type")?.value || "NONE");
    });

    byId("hdfs-file-sink-custom-filename")?.addEventListener("change", () => {
        updateHdfsFileSinkFilenameUI(Boolean(byId("hdfs-file-sink-custom-filename")?.checked));
    });
}

function updateStreamJoinConfigUI(joinType, timeMode) {
    byId("stream-join-missing-strategy-wrapper")?.classList.toggle("hidden", joinType === "INNER");
    byId("stream-join-watermark-delay-wrapper")?.classList.toggle("hidden", timeMode !== "EVENT_TIME");
}

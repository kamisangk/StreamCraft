function t(key, fallback, params) {
    return window.StreamCraftI18n?.t?.(key, fallback, params) ?? fallback ?? key;
}

function defaultDataQualityRule() {
    return { field: "", ruleType: "NOT_NULL", valueType: "STRING", min: "", max: "", minLength: "", maxLength: "", enumValues: "", pattern: "", customMessage: "" };
}

const FALLBACK_LABELS = {
    SKIP: "keepOriginal", KEEP_ORIGINAL: "keepOriginal", SET_NULL: "setNull",
    DEFAULT: "useDefault", USE_DEFAULT: "useDefault", FAIL: "failRecord"
};

function textFallbackControls(key) {
    return [
        { key, options: ["SKIP", "SET_NULL", "DEFAULT", "FAIL"], optionLabels: FALLBACK_LABELS },
        { key: "defaultValue", visible: config => config[key] === "DEFAULT" }
    ];
}

const REDIS_CONTROLS = [
    { key: "host" }, { key: "port", type: "number" },
    { key: "username" }, { key: "password", type: "password" },
    { key: "database", type: "number" }, { key: "timeoutMs", label: "redisTimeout", type: "number" },
    { key: "dataType", options: ["STRING", "HASH"] }, { key: "valueField" }
];

const HTTP_CONTROLS = [
    { key: "headers", type: "jsonText" }, { key: "queryParams", type: "jsonText" },
    { key: "authType", options: ["NONE", "BASIC", "BEARER"], onChange: config => {
        if (config.authType !== "BASIC") {
            config.username = "";
            config.password = "";
        }
        if (config.authType !== "BEARER") config.bearerToken = "";
    } },
    { key: "username", visible: config => config.authType === "BASIC" },
    { key: "password", type: "password", visible: config => config.authType === "BASIC" },
    { key: "bearerToken", type: "password", visible: config => config.authType === "BEARER" },
    { key: "connectTimeoutMillis", type: "number" }, { key: "requestTimeoutMillis", type: "number" },
    { key: "requestIntervalMillis", type: "number" }, { key: "maxRetries", type: "number" },
    { key: "retryBackoffMillis", type: "number" }, { key: "retryStatusCodes", type: "jsonText" },
    { key: "maxResponseBytes", type: "number", min: 0 }
];

const WAREHOUSE_DEFAULTS = {
    fields: [], maxBatchBytes: 0, retryBackoffMillis: 100, flushIntervalMillis: 5000,
    connectTimeoutMillis: 10000, requestTimeoutMillis: 30000, maxRetries: 3
};
const WAREHOUSE_CONTROLS = [
    { key: "fields", type: "list", label: "writeFields" }, { key: "maxBatchBytes", type: "number", min: 0 },
    { key: "username" }, { key: "password", type: "password" },
    { key: "flushIntervalMillis", type: "number", min: 1 }, { key: "connectTimeoutMillis", type: "number", min: 1 },
    { key: "requestTimeoutMillis", type: "number", min: 1 }, { key: "maxRetries", type: "number", min: 0, max: 10 },
    { key: "retryBackoffMillis", type: "number", min: 0 }
];

const JDBC_DEFAULTS = {
    connectionTimeoutMs: 10000, queryTimeoutSeconds: 0, connectionProperties: {}, maxRetries: 0, retryBackoffMillis: 500
};
const JDBC_CONTROLS = [
    { key: "connectionTimeoutMs", type: "number", min: 0 }, { key: "queryTimeoutSeconds", type: "number", min: 0 },
    { key: "connectionProperties", type: "jsonText" }, { key: "maxRetries", type: "number", min: 0 },
    { key: "retryBackoffMillis", type: "number", min: 0 }
];
const JDBC_SOURCE_CONTROLS = [
    { key: "pageSize", label: "jdbcPageSize", type: "number", min: 1, max: 1024, optional: true }, ...JDBC_CONTROLS
];
const JDBC_SINK_CONTROLS = [{ key: "fieldMappings", type: "jsonText" }, ...JDBC_CONTROLS];

const ELASTICSEARCH_DEFAULTS = { connectTimeoutMillis: 10000, requestTimeoutMillis: 30000, retryBackoffMillis: 1000 };
const ELASTICSEARCH_CONTROLS = [
    { key: "connectTimeoutMillis", type: "number", min: 1 }, { key: "requestTimeoutMillis", type: "number", min: 1 },
    { key: "retryBackoffMillis", type: "number", min: 0 }
];

const IDLE_TIMEOUT_CONTROL = {
    key: "idleTimeoutSeconds", initial: 0, type: "number", min: 0, max: 9223372036,
    visible: config => config.timeMode === "EVENT_TIME"
};

const OPERATOR_CATALOG = {
    kafkaSource: {
        type: "SOURCE",
        operator: "KAFKA_SOURCE",
        defaultName: "Kafka Source",
        runnableInRuntime: true,
        defaultConfig: {
            bootstrapServers: "",
            topics: [],
            groupId: "",
            consumeMode: "earliest",
            startupTimestampMillis: null,
            isolationLevel: "READ_UNCOMMITTED",
            maxPollRecords: 500,
            fetchMaxBytes: 52428800,
            partitionDiscoveryIntervalMs: 30000,
            commitOnCheckpoint: true,
            authType: "NONE",
            username: "",
            password: "",
            scramMechanism: "SCRAM-SHA-512",
            format: "JSON",
            sampleData: [""]
        },
        extraControls: [
            { key: "startupTimestampMillis", type: "number", min: 0, max: Number.MAX_SAFE_INTEGER,
                visible: config => config.consumeMode === "timestamp" },
            { key: "isolationLevel", options: ["READ_UNCOMMITTED", "READ_COMMITTED"] },
            { key: "maxPollRecords", type: "number", min: 1, max: 2000 },
            { key: "fetchMaxBytes", type: "number", min: 1 },
            { key: "partitionDiscoveryIntervalMs", type: "number", min: 1, max: Number.MAX_SAFE_INTEGER }
        ]
    },
    jdbcSource: {
        type: "SOURCE",
        operator: "JDBC_SOURCE",
        defaultName: t("studio.operator.jdbcSource", "JDBC Source"),
        runnableInRuntime: true,
        defaultConfig: {
            ...JDBC_DEFAULTS,
            url: "",
            driver: "",
            username: "",
            password: "",
            query: "",
            tablePath: "",
            readMode: "FULL",
            cursorField: "",
            cursorType: "STRING",
            initialCursorValue: "",
            pollIntervalMillis: 5000,
            fetchSize: 1000,
            splitCount: 1,
            splitColumn: "",
            splitLowerBound: "",
            splitUpperBound: "",
            maxPolls: 0,
            idField: "",
            timestampField: "",
            format: "JSON",
            sampleData: [""]
        },
        extraControls: JDBC_SOURCE_CONTROLS
    },
    redisSource: {
        type: "SOURCE",
        operator: "REDIS_SOURCE",
        defaultName: t("studio.operator.redisSource", "Redis Source"),
        runnableInRuntime: true,
        defaultConfig: {
            "host": "localhost",
            "port": 6379,
            "username": "",
            "password": "",
            "database": 0,
            "timeoutMs": 5000,
            "dataType": "STRING",
            "valueField": "value",
            "keyPattern": "*",
            "scanCount": 100,
            "readMode": "FULL",
            "pollIntervalMillis": 5000,
            "maxPolls": 0,
            "sampleData": [
                "{\"key\":\"user:7\",\"value\":\"Ada\"}"
            ]
        },
        controls: [
            ...REDIS_CONTROLS, { key: "keyPattern" }, { key: "scanCount", type: "number", min: 1 },
            { key: "pipelineSize", type: "number", min: 1, max: 4096, optional: true },
            { key: "readMode", options: ["FULL", "POLLING"], optionLabels: { FULL: "redisFull", POLLING: "redisPolling" } },
            { key: "pollIntervalMillis", type: "number", min: 1, visible: config => config.readMode === "POLLING" },
            { key: "maxPolls", type: "number", min: 0, visible: config => config.readMode === "POLLING" }
        ]
    },
    httpSource: {
        type: "SOURCE",
        operator: "HTTP_SOURCE",
        defaultName: t("studio.operator.httpSource", "HTTP Source"),
        runnableInRuntime: true,
        defaultConfig: {
            "url": "https://example.com/records",
            "method": "GET",
            "headers": {},
            "queryParams": {},
            "authType": "NONE",
            "username": "",
            "password": "",
            "bearerToken": "",
            "connectTimeoutMillis": 10000,
            "requestTimeoutMillis": 30000,
            "requestIntervalMillis": 0,
            "maxRetries": 2,
            "retryBackoffMillis": 500,
            "maxResponseBytes": 0,
            "body": "",
            "resultPath": "$",
            "paginationMode": "NONE",
            "pageParam": "page",
            "startPage": 1,
            "pageSizeParam": "size",
            "pageSize": 100,
            "maxPages": 1000,
            "cursorParam": "cursor",
            "nextCursorPath": "$.nextCursor",
            "initialCursor": "",
            "pollIntervalMillis": 5000,
            "maxPolls": 1,
            "idField": "",
            "timestampField": "",
            "sampleData": [
                "{\"id\":7,\"value\":\"Ada\"}"
            ]
        },
        controls: [
            { key: "url", label: "httpUrl" },
            { key: "method", options: ["GET", "POST"], onChange: config => {
                if (config.method === "GET") config.body = "";
            } },
            { key: "body", type: "jsonText", visible: config => config.method === "POST" },
            ...HTTP_CONTROLS,
            { key: "resultPath" },
            { key: "paginationMode", options: ["NONE", "PAGE_NUMBER", "CURSOR"], onChange: config => {
                if (config.paginationMode === "NONE") config.hasMorePath = "";
            } },
            { key: "hasMorePath", visible: config => config.paginationMode !== "NONE" },
            { key: "pageParam", visible: config => config.paginationMode === "PAGE_NUMBER" },
            { key: "startPage", type: "number", visible: config => config.paginationMode === "PAGE_NUMBER" },
            { key: "pageSizeParam", visible: config => config.paginationMode === "PAGE_NUMBER" },
            { key: "pageSize", type: "number", visible: config => config.paginationMode === "PAGE_NUMBER" },
            { key: "cursorParam", visible: config => config.paginationMode === "CURSOR" },
            { key: "nextCursorPath", visible: config => config.paginationMode === "CURSOR" },
            { key: "initialCursor", visible: config => config.paginationMode === "CURSOR" },
            { key: "maxPages", type: "number", visible: config => config.paginationMode !== "NONE" },
            { key: "maxPolls", type: "number" }, { key: "pollIntervalMillis", type: "number" },
            { key: "idField" }, { key: "timestampField" }
        ]
    },
    postgresqlSource: {
        type: "SOURCE",
        operator: "POSTGRESQL_SOURCE",
        defaultName: t("studio.operator.postgresqlSource", "PostgreSQL Source"),
        runnableInRuntime: true,
        defaultConfig: {
            ...JDBC_DEFAULTS,
            url: "", username: "", password: "", query: "", tablePath: "", readMode: "FULL",
            cursorField: "", cursorType: "STRING", initialCursorValue: "", pollIntervalMillis: 5000,
            fetchSize: 1000, maxPolls: 0, idField: "", timestampField: "", partitionNum: 1,
            partitionColumn: "", partitionLowerBound: "", partitionUpperBound: "",
            format: "JSON", sampleData: ['{"id":1,"name":"Ada"}']
        },
        extraControls: JDBC_SOURCE_CONTROLS
    },
    mysqlCdcSource: {
        type: "SOURCE",
        operator: "MYSQL_CDC_SOURCE",
        defaultName: t("studio.operator.mysqlCdcSource", "MySQL CDC Source"),
        runnableInRuntime: true,
        defaultConfig: {
            hostname: "localhost", port: 3306, username: "", password: "", database: "", table: "",
            serverId: "5401-5404", serverTimeZone: "UTC", startupMode: "INITIAL", startupFile: "",
            startupPosition: 4, startupTimestampMillis: null, splitSize: 8096, fetchSize: 1024,
            connectTimeoutMillis: 30000, connectMaxRetries: 3, connectionPoolSize: 20, heartbeatIntervalMillis: 30000,
            chunkKeyColumn: "", includeSchemaChanges: false, includeOperations: ["r", "c", "u", "d"], outputMode: "ENVELOPE",
            sampleData: ['{"op":"c","before":null,"after":{"id":7},"database":"sales","table":"orders","ts_ms":1715000000456}']
        },
        controls: [
            { key: "hostname" }, { key: "port", type: "number" },
            { key: "username" }, { key: "password", type: "password" },
            { key: "database", label: "databaseName" }, { key: "table" }, { key: "serverId" }, { key: "serverTimeZone" },
            { key: "startupMode", options: ["INITIAL", "SNAPSHOT", "LATEST", "EARLIEST", "SPECIFIC", "TIMESTAMP"] },
            { key: "startupFile", visible: config => config.startupMode === "SPECIFIC" },
            { key: "startupPosition", type: "number", visible: config => config.startupMode === "SPECIFIC" },
            { key: "startupTimestampMillis", type: "number", visible: config => config.startupMode === "TIMESTAMP" },
            { key: "splitSize", type: "number" }, { key: "fetchSize", type: "number" },
            { key: "chunkKeyColumn" }, { key: "connectTimeoutMillis", type: "number", min: 250 },
            { key: "connectMaxRetries", type: "number", min: 1 }, { key: "connectionPoolSize", type: "number", min: 2 },
            { key: "heartbeatIntervalMillis", type: "number", min: 0 },
            { key: "includeSchemaChanges", type: "checkbox" }, { key: "includeOperations", type: "list" },
            { key: "outputMode", options: ["ENVELOPE", "ROW"], optionLabels: { ENVELOPE: "cdcEnvelope", ROW: "cdcRow" } }
        ]
    },
    mysqlSource: {
        type: "SOURCE",
        operator: "MYSQL_SOURCE",
        defaultName: t("studio.operator.mysqlSource", "MySQL Source"),
        runnableInRuntime: true,
        defaultConfig: {
            ...JDBC_DEFAULTS,
            url: "", username: "", password: "", query: "", tablePath: "", readMode: "FULL",
            cursorField: "", cursorType: "STRING", initialCursorValue: "", pollIntervalMillis: 5000,
            fetchSize: 1000, maxPolls: 0, idField: "", timestampField: "", partitionNum: 1,
            partitionColumn: "", partitionLowerBound: "", partitionUpperBound: "",
            format: "JSON", sampleData: [""]
        },
        extraControls: JDBC_SOURCE_CONTROLS
    },
    elasticsearchSource: {
        type: "SOURCE",
        operator: "ELASTICSEARCH_SOURCE",
        defaultName: t("studio.operator.elasticsearchSource", "Elasticsearch Source"),
        runnableInRuntime: true,
        defaultConfig: {
            hosts: [],
            index: "",
            source: [],
            ...ELASTICSEARCH_DEFAULTS,
            excludeFields: [],
            maxRetries: 3,
            query: {},
            readMode: "FULL",
            cursorField: "",
            cursorType: "STRING",
            initialCursorValue: "",
            pollIntervalMillis: 5000,
            splitCount: 1,
            scrollSize: 100,
            scrollTime: "1m",
            maxPolls: 0,
            idField: "",
            timestampField: "",
            authType: "NONE",
            username: "",
            password: "",
            apiKey: "",
            format: "JSON",
            sampleData: [""]
        },
        extraControls: [
            { key: "excludeFields", type: "list" }, { key: "maxRetries", type: "number", min: 0 },
            ...ELASTICSEARCH_CONTROLS
        ]
    },
    influxDbSource: {
        type: "SOURCE",
        operator: "INFLUXDB_SOURCE",
        defaultName: t("studio.operator.influxDbSource", "InfluxDB Source"),
        runnableInRuntime: true,
        defaultConfig: {
            url: "",
            database: "",
            sql: "",
            schema: {},
            epoch: "ms",
            splitMeasurements: [],
            splitCount: 1,
            splitStart: "",
            splitEnd: "",
            splitOverlapMillis: 0,
            queryTimeoutSeconds: 30,
            connectTimeoutMillis: 10000,
            readMode: "FULL",
            cursorField: "",
            cursorType: "STRING",
            initialCursorValue: "",
            pollIntervalMillis: 5000,
            maxPolls: 0,
            idField: "",
            timestampField: "",
            username: "",
            password: "",
            format: "JSON",
            sampleData: [""]
        }
    },
    hdfsFileSource: {
        type: "SOURCE",
        operator: "HDFS_FILE_SOURCE",
        defaultName: t("studio.operator.hdfsFileSource", "HDFS File Source"),
        runnableInRuntime: true,
        defaultConfig: {
            "fs.defaultFS": "",
            path: "",
            file_format_type: "JSON",
            schema: {},
            read_columns: [],
            field_delimiter: "\\001",
            row_delimiter: "\\n",
            skip_header_row_number: 0,
            csv_use_header_line: false,
            encoding: "UTF-8",
            compress_codec: "none",
            parse_partition_from_path: false,
            file_filter_pattern: "",
            recursive: true,
            exclude_hidden_files: false,
            file_exclude_pattern: "",
            readMode: "FULL",
            pollIntervalMillis: 5000,
            maxPolls: 0,
            idField: "",
            timestampField: "",
            hdfs_site_path: "",
            kerberos_principal: "",
            kerberos_keytab_path: "",
            format: "JSON",
            sampleData: [""]
        },
        extraControls: [
            { key: "recursive", type: "checkbox" }, { key: "exclude_hidden_files", type: "checkbox" },
            { key: "file_exclude_pattern" }
        ]
    },
    metadata: {
        type: "TRANSFORMER",
        operator: "METADATA",
        defaultName: t("studio.operator.metadata", "Extract metadata"),
        runnableInRuntime: true,
        defaultConfig: {
            mappings: [{ source: "ID", targetField: "record_id" }],
            onMissingField: "SET_NULL"
        },
        controls: [
            { key: "mappings", columns: [
                { key: "source", label: "metadataSource", options: ["ID", "TIMESTAMP", "HEADER"],
                    optionLabels: { ID: "recordId", TIMESTAMP: "recordTimestamp", HEADER: "recordHeader" }, initial: "ID" },
                { key: "headerKey", visible: row => row.source === "HEADER" },
                { key: "targetField" }
            ] },
            { key: "onMissingField", options: ["SET_NULL", "SKIP", "FAIL"],
                optionLabels: { SET_NULL: "setNull", SKIP: "skipMapping", FAIL: "failRecord" } }
        ]
    },
    fieldMapper: {
        type: "TRANSFORMER",
        operator: "FIELD_MAPPER",
        defaultName: t("studio.operator.fieldMapper", "Project and map fields"),
        runnableInRuntime: true,
        defaultConfig: {"mappings": [{"source": "user.id", "target": "user_id"}], "keepUnmappedFields": false, "onMissingField": "SET_NULL"},
        controls: [
            { key: "mappings", columns: [{ key: "source" }, { key: "target" }] },
            { key: "keepUnmappedFields", type: "checkbox" },
            { key: "onMissingField", options: ["SET_NULL", "SKIP", "FAIL"] }
        ]
    },
    jsonPath: {
        type: "TRANSFORMER",
        operator: "JSON_PATH",
        defaultName: t("studio.operator.jsonPath", "JSON path extraction"),
        runnableInRuntime: true,
        defaultConfig: {"sourceField": "payload", "mappings": [{"path": "$.order.id", "targetField": "order_id"}], "ignoreMissingPath": true},
        controls: [
            { key: "sourceField" },
            { key: "mappings", columns: [{ key: "path" }, { key: "targetField" }] },
            { key: "ignoreMissingPath", type: "checkbox" }
        ]
    },
    regexExtract: {
        type: "TRANSFORMER",
        operator: "REGEX_EXTRACT",
        defaultName: t("studio.operator.regexExtract", "Regex extraction"),
        runnableInRuntime: true,
        defaultConfig: {"sourceField": "message", "pattern": "id=([0-9]+)", "mappings": [{"group": 1, "targetField": "id"}], "onMismatch": "SKIP", "defaultValue": ""},
        controls: [
            { key: "sourceField" }, { key: "pattern" },
            { key: "mappings", columns: [{ key: "group", type: "number", initial: 1 }, { key: "targetField" }] },
            ...textFallbackControls("onMismatch")
        ]
    },
    regexReplace: {
        type: "TRANSFORMER",
        operator: "REGEX_REPLACE",
        defaultName: t("studio.operator.regexReplace", "Regex replacement"),
        runnableInRuntime: true,
        defaultConfig: {"sourceField": "message", "targetField": "clean", "pattern": "[0-9]+", "replacement": "#", "replaceAll": true},
        controls: [
            { key: "sourceField" }, { key: "targetField" }, { key: "pattern" },
            { key: "replacement" }, { key: "replaceAll", type: "checkbox" }
        ]
    },
    stringProcess: {
        type: "TRANSFORMER",
        operator: "STRING_PROCESS",
        defaultName: t("studio.operator.stringProcess", "String processing"),
        runnableInRuntime: true,
        defaultConfig: {"sourceField": "name", "targetField": "clean", "operation": "TRIM", "start": 0, "length": 8, "pad": "0", "fields": ["surname"], "separator": " ", "onNull": "SKIP", "defaultValue": ""},
        controls: [
            { key: "sourceField" }, { key: "targetField" },
            { key: "operation", options: ["TRIM", "UPPER", "LOWER", "SUBSTRING", "LPAD", "RPAD", "CONCAT"] },
            { key: "start", type: "number", operations: ["SUBSTRING"] },
            { key: "length", type: "number", operations: ["SUBSTRING", "LPAD", "RPAD"] },
            { key: "pad", operations: ["LPAD", "RPAD"] },
            { key: "fields", type: "list", operations: ["CONCAT"] },
            { key: "separator", operations: ["CONCAT"] },
            ...textFallbackControls("onNull")
        ]
    },
    split: {
        type: "TRANSFORMER",
        operator: "SPLIT",
        defaultName: t("studio.operator.split", "Split text"),
        runnableInRuntime: true,
        defaultConfig: { sourceField: "message", delimiter: ",", targetField: "parts", limit: 0, trim: false, ignoreEmpty: false },
        controls: [
            { key: "sourceField" }, { key: "delimiter" },
            { key: "targetField" }, { key: "targetFields", type: "list" },
            { key: "limit", label: "splitLimit", type: "number", min: 0 },
            { key: "trim", type: "checkbox" }, { key: "ignoreEmpty", type: "checkbox" }
        ]
    },
    fillNull: {
        type: "TRANSFORMER",
        operator: "FILL_NULL",
        defaultName: t("studio.operator.fillNull", "Fill nulls"),
        runnableInRuntime: true,
        defaultConfig: {"rules": [{"field": "name", "value": "unknown"}], "fillMissing": true, "fillEmptyString": false},
        controls: [
            { key: "rules", columns: [{ key: "field" }, { key: "value", type: "json" }] },
            { key: "fillMissing", type: "checkbox" }, { key: "fillEmptyString", type: "checkbox" }
        ]
    },
    redisLookup: {
        type: "TRANSFORMER",
        operator: "REDIS_LOOKUP",
        defaultName: t("studio.operator.redisLookup", "Redis Lookup"),
        runnableInRuntime: true,
        defaultConfig: {
            "host": "localhost",
            "port": 6379,
            "username": "",
            "password": "",
            "database": 0,
            "timeoutMs": 5000,
            "dataType": "STRING",
            "valueField": "profile",
            "key": "user:${id}",
            "joinType": "LEFT",
            "cacheEnabled": true,
            "cacheMaxSize": 1000,
            "cacheTtlMs": 60000
        },
        controls: [
            ...REDIS_CONTROLS, { key: "key", label: "redisKey" },
            { key: "joinType", options: ["LEFT", "INNER"] }, { key: "cacheEnabled", type: "checkbox" },
            { key: "cacheMaxSize", type: "number", min: 1 }, { key: "cacheTtlMs", type: "number", min: 1 },
            { key: "cacheMissTtlMs", type: "number", min: 0, optional: true }
        ]
    },
    sqlTransform: {
        type: "TRANSFORMER",
        operator: "SQL_TRANSFORM",
        defaultName: t("studio.operator.sqlTransform", "SQL Transform"),
        runnableInRuntime: true,
        defaultConfig: { query: "SELECT * FROM input" },
        controls: [
            { key: "query", type: "sql", label: "sqlQuery" }
        ]
    },
    jdbcLookup: {
        type: "TRANSFORMER",
        operator: "JDBC_LOOKUP",
        defaultName: t("studio.operator.jdbcLookup", "JDBC lookup"),
        runnableInRuntime: true,
        defaultConfig: {"url": "jdbc:mysql://localhost:3306/shop", "driver": "", "username": "", "password": "", "tablePath": "customers", "keyMappings": [{"source": "user_id", "column": "id"}], "fields": [{"column": "name", "targetField": "user_name"}], "joinType": "LEFT", "cacheEnabled": true, "cacheMaxSize": 1000, "cacheTtlMs": 60000, "timeoutMs": 5000, "maxRetries": 0, "onError": "FAIL"},
        controls: [
            { key: "url" }, { key: "driver" }, { key: "username" }, { key: "password", type: "password" },
            { key: "tablePath" }, { key: "joinType", options: ["LEFT", "INNER"] },
            { key: "keyMappings", columns: [{ key: "source" }, { key: "column" }] },
            { key: "fields", label: "lookupFields", columns: [{ key: "column" }, { key: "targetField" }] },
            { key: "cacheEnabled", type: "checkbox" }, { key: "cacheMaxSize", type: "number" },
            { key: "cacheTtlMs", type: "number" }, { key: "timeoutMs", type: "number" },
            { key: "maxRetries", type: "number" }, { key: "onError", options: ["FAIL", "KEEP_ORIGINAL"] }
        ]
    },
    put: {
        type: "TRANSFORMER",
        operator: "PUT",
        defaultName: t("studio.operator.put", "Put"),
        runnableInRuntime: true,
        defaultConfig: { field: "", valueMode: "LITERAL", value: "", referenceField: "", template: "", note: "" },
        extraControls: [
            { key: "valueType", initial: "AUTO", options: ["AUTO", "STRING", "NUMBER", "BOOLEAN", "JSON"] },
            { key: "overwrite", initial: true, type: "checkbox" }
        ]
    },
    prune: {
        type: "TRANSFORMER",
        operator: "PRUNE",
        defaultName: t("studio.operator.prune", "Prune"),
        runnableInRuntime: true,
        defaultConfig: { fields: [], note: "" }
    },
    rename: {
        type: "TRANSFORMER",
        operator: "RENAME",
        defaultName: t("studio.operator.rename", "Field mapping"),
        runnableInRuntime: true,
        defaultConfig: { mapping: {}, note: "" },
        extraControls: [
            { key: "ignoreMissingField", initial: true, type: "checkbox" }, { key: "overwrite", initial: true, type: "checkbox" }
        ]
    },
    deserialize: {
        type: "TRANSFORMER",
        operator: "DESERIALIZE",
        defaultName: t("studio.operator.deserialize", "Deserialize"),
        runnableInRuntime: true,
        defaultConfig: { field: "", targetField: "", format: "JSON", fieldNames: [], delimiter: ",", note: "" },
        extraControls: [{ key: "onError", initial: "KEEP_ORIGINAL", label: "transformError", options: ["KEEP_ORIGINAL", "SET_NULL", "FAIL"],
            optionLabels: FALLBACK_LABELS }]
    },
    serialize: {
        type: "TRANSFORMER",
        operator: "SERIALIZE",
        defaultName: t("studio.operator.serialize", "Serialize"),
        runnableInRuntime: true,
        defaultConfig: { sourceFields: [], targetField: "", format: "JSON", delimiter: ",", note: "" },
        extraControls: [{ key: "ignoreNullFields", initial: false, type: "checkbox" }, { key: "dateFormat", initial: "" }]
    },
    filter: {
        type: "TRANSFORMER",
        operator: "FILTER",
        defaultName: t("studio.operator.filter", "Filter"),
        runnableInRuntime: true,
        panelId: "filter-config",
        bindings: [
            { key: "condition", id: "filter-condition" }
        ],
        defaultConfig: { condition: "", note: "" },
        extraControls: [{ key: "onError", initial: "REJECT", label: "transformError", options: ["REJECT", "SKIP", "FAIL"],
            optionLabels: { REJECT: "rejectRecord", SKIP: "skipRecord", FAIL: "failRecord" } }]
    },
    grok: {
        type: "TRANSFORMER",
        operator: "GROK",
        defaultName: t("studio.operator.grok", "Grok"),
        runnableInRuntime: true,
        panelId: "grok-config",
        bindings: [
            { key: "inputField", id: "grok-input-field" },
            { key: "outputField", id: "grok-output-field" },
            { key: "pattern", id: "grok-pattern", preserveWhitespace: true }
        ],
        defaultConfig: { inputField: "", outputField: "", pattern: "", note: "" },
        extraControls: [
            { key: "onMismatch", initial: "SKIP", options: ["SKIP", "FAIL"], optionLabels: FALLBACK_LABELS },
            { key: "ignoreMissingField", initial: true, type: "checkbox" }
        ]
    },
    cast: {
        type: "TRANSFORMER",
        operator: "CAST",
        defaultName: t("studio.operator.cast", "Cast"),
        runnableInRuntime: true,
        defaultConfig: { inputField: "", outputMode: "OVERWRITE", outputField: "", targetType: "STRING", note: "" },
        extraControls: [
            { key: "onError", initial: "KEEP_ORIGINAL", label: "transformError", options: ["KEEP_ORIGINAL", "SET_NULL", "USE_DEFAULT", "FAIL"],
                optionLabels: FALLBACK_LABELS },
            { key: "defaultValue", initial: "", visible: config => config.onError === "USE_DEFAULT" },
            { key: "dateFormat", initial: "", label: "castDateFormat", visible: config => config.targetType === "DATE" }
        ]
    },
    eval: {
        type: "TRANSFORMER",
        operator: "EVAL",
        defaultName: t("studio.operator.eval", "Field calculation"),
        runnableInRuntime: true,
        panelId: "eval-config",
        bindings: [
            { key: "targetField", id: "eval-target-field" },
            { key: "expression", id: "eval-expression" },
            { key: "outputMode", id: "eval-output-mode" },
            { key: "errorStrategy", id: "eval-error-strategy" }
        ],
        defaultConfig: { targetField: "", expression: "", outputMode: "OVERWRITE", errorStrategy: "KEEP_ORIGINAL", note: "" }
    },
    deduplicate: {
        type: "TRANSFORMER",
        operator: "DEDUPLICATE",
        defaultName: t("studio.operator.deduplicate", "Deduplicate"),
        runnableInRuntime: true,
        defaultConfig: {
            keyFields: [],
            timeMode: "PROCESSING_TIME",
            ttlSeconds: 3600,
            eventTimeField: "",
            windowSeconds: 300,
            watermarkDelaySeconds: 30,
            keepStrategy: "FIRST",
            lateDataStrategy: "DISCARD",
            duplicateStrategy: "DISCARD",
            note: ""
        },
        extraControls: [IDLE_TIMEOUT_CONTROL]
    },
    lookupEnrich: {
        type: "TRANSFORMER",
        operator: "LOOKUP_ENRICH",
        defaultName: t("studio.operator.lookupEnrich", "Dimension enrichment"),
        runnableInRuntime: true,
        defaultConfig: {
            sourceField: "",
            targetField: "",
            entries: [{ key: "", value: "", valueType: "STRING" }],
            missingStrategy: "KEEP_ORIGINAL",
            overwriteTargetField: false,
            note: ""
        }
    },
    lookupJoin: {
        type: "TRANSFORMER",
        operator: "LOOKUP_JOIN",
        defaultName: t("studio.operator.lookupJoin", "Dimension join"),
        runnableInRuntime: true,
        defaultConfig: {
            sourceField: "",
            targetField: "",
            joinType: "LEFT",
            missingStrategy: "KEEP_ORIGINAL",
            overwriteTargetField: false,
            entries: [{ key: "", fields: {} }],
            note: ""
        }
    },
    streamJoin: {
        type: "TRANSFORMER",
        operator: "STREAM_JOIN",
        defaultName: t("studio.operator.streamJoin", "Two-stream join"),
        runnableInRuntime: true,
        defaultConfig: {
            leftKeyField: "",
            rightKeyField: "",
            targetField: "",
            joinType: "LEFT",
            missingStrategy: "KEEP_ORIGINAL",
            overwriteTargetField: false,
            timeMode: "PROCESSING_TIME",
            timeUnit: "SECONDS",
            windowBefore: 60,
            windowAfter: 60,
            watermarkDelay: 30,
            lateDataStrategy: "DROP",
            note: ""
        },
        extraControls: [
            IDLE_TIMEOUT_CONTROL,
            { key: "maxRecordsPerKey", initial: 0, type: "number", min: 0, max: Number.MAX_SAFE_INTEGER }
        ]
    },
    flatten: {
        type: "TRANSFORMER",
        operator: "FLATTEN",
        defaultName: t("studio.operator.flatten", "Flatten"),
        runnableInRuntime: true,
        panelId: "flatten-config",
        bindings: [
            { key: "sourceField", id: "flatten-source-field" },
            { key: "targetPrefix", id: "flatten-target-prefix" },
            { key: "delimiter", id: "flatten-delimiter", preserveWhitespace: true },
            { key: "removeSourceField", id: "flatten-remove-source-field" }
        ],
        defaultConfig: { sourceField: "", targetPrefix: "", delimiter: "_", removeSourceField: false, note: "" }
    },
    explode: {
        type: "TRANSFORMER",
        operator: "EXPLODE",
        defaultName: t("studio.operator.explode", "Explode"),
        runnableInRuntime: true,
        panelId: "explode-config",
        bindings: [
            { key: "sourceField", id: "explode-source-field" },
            { key: "targetField", id: "explode-target-field" },
            { key: "keepEmpty", id: "explode-keep-empty" }
        ],
        defaultConfig: { sourceField: "", targetField: "", keepEmpty: false, note: "" }
    },
    dataQuality: {
        type: "TRANSFORMER",
        operator: "DATA_QUALITY",
        defaultName: t("studio.operator.dataQuality", "Data validation"),
        runnableInRuntime: true,
        defaultConfig: { mode: "DIRTY_PORT", errorField: "_streamcraft_quality_errors", rules: [defaultDataQualityRule()], note: "" },
        extraControls: [{ key: "includeRuleName", initial: false, type: "checkbox" }]
    },
    timeDerive: {
        type: "TRANSFORMER",
        operator: "TIME_DERIVE",
        defaultName: t("studio.operator.timeDerive", "Time derive"),
        runnableInRuntime: true,
        defaultConfig: { sourceField: "", sourceFormat: "AUTO", sourcePattern: "", sourceTimeZone: "UTC", outputTimeZone: "UTC", parseErrorStrategy: "KEEP_ORIGINAL", derivations: [{ outputField: "dt", type: "DATE", pattern: "" }], note: "" }
    },
    maskHash: {
        type: "TRANSFORMER",
        operator: "MASK_HASH",
        defaultName: t("studio.operator.maskHash", "Sensitive field handling"),
        runnableInRuntime: true,
        defaultConfig: { rules: [{ sourceField: "", targetField: "", action: "MASK", algorithm: "SHA256", salt: "", maskChar: "*", keepFirst: 3, keepLast: 4 }], note: "" }
    },
    caseWhen: {
        type: "TRANSFORMER",
        operator: "CASE_WHEN",
        defaultName: t("studio.operator.caseWhen", "Case when"),
        runnableInRuntime: true,
        defaultConfig: { targetField: "", cases: [{ condition: "", value: "" }], defaultMode: "NONE", defaultValue: "", defaultExpression: "", note: "" }
    },
    route: {
        type: "TRANSFORMER",
        operator: "ROUTE",
        defaultName: t("studio.operator.route", "Route"),
        runnableInRuntime: true,
        defaultConfig: { matchMode: "FIRST_MATCH", includeUnmatched: true, unmatchedPort: "unmatched", routes: [{ portId: "matched", condition: "" }], note: "" }
    },
    aggregate: {
        type: "TRANSFORMER",
        operator: "AGGREGATE",
        defaultName: t("studio.operator.aggregate", "Aggregate"),
        runnableInRuntime: true,
        defaultConfig: { mode: "GLOBAL", groupBy: [], windowType: "TUMBLING_TIME", timeMode: "PROCESSING_TIME", timeUnit: "SECONDS", windowSize: 60, windowSlide: 10, watermarkDelay: 30, eventTimeField: "", eventTimeUnit: "MILLISECONDS", outputMode: "NESTED", windowStartField: "windowStart", windowEndField: "windowEnd", countWindowSize: 100, aggregations: [{ function: "COUNT", field: "", outputField: "count" }], note: "" },
        extraControls: [
            { key: "allowedLateness", initial: 0, type: "number", min: 0, max: Number.MAX_SAFE_INTEGER,
                visible: config => config.timeMode === "EVENT_TIME" && config.windowType !== "COUNT" },
            { key: "maxCollectSize", initial: 0, type: "number", min: 0 }
        ]
    },
    customCode: {
        type: "TRANSFORMER",
        operator: "CUSTOM_CODE",
        defaultName: t("studio.operator.customCode", "Custom code"),
        runnableInRuntime: true,
        defaultConfig: { language: "JAVA", compilePattern: "SOURCE_CODE", className: "MyTransform", sourceCode: "import com.streamcraft.core.model.DataEntity;\nimport com.streamcraft.core.runtime.transform.custom.CustomTransform;\nimport com.streamcraft.core.runtime.transform.custom.CustomTransformContext;\n\npublic class MyTransform implements CustomTransform {\n    public DataEntity process(DataEntity input, CustomTransformContext context) throws Exception {\n        return input;\n    }\n}", errorStrategy: "KEEP_ORIGINAL", note: "" }
    },
    kafkaSink: {
        type: "SINK",
        operator: "KAFKA_SINK",
        defaultName: "Kafka Sink",
        runnableInRuntime: true,
        defaultConfig: {
            bootstrapServers: "",
            topic: "",
            deliveryGuarantee: "AT_LEAST_ONCE",
            authType: "NONE",
            username: "",
            password: "",
            scramMechanism: "SCRAM-SHA-512",
            format: "JSON",
            messageField: "_streamcraft_message",
            keyField: "", compressionType: "NONE", batchSizeBytes: 16384, lingerMs: 0, requestTimeoutMs: 30000
        },
        extraControls: [
            { key: "keyField" }, { key: "compressionType", options: ["NONE", "GZIP", "SNAPPY", "LZ4", "ZSTD"] },
            { key: "batchSizeBytes", type: "number", min: 0 }, { key: "lingerMs", type: "number", min: 0 },
            { key: "requestTimeoutMs", type: "number", min: 1 }
        ]
    },
    jdbcSink: {
        type: "SINK",
        operator: "JDBC_SINK",
        defaultName: t("studio.operator.jdbcSink", "JDBC Sink"),
        runnableInRuntime: true,
        defaultConfig: {
            ...JDBC_DEFAULTS, fieldMappings: {},
            url: "",
            driver: "",
            username: "",
            password: "",
            tablePath: "",
            writeMode: "INSERT",
            fields: [],
            keyFields: [],
            batchSize: 500,
            flushIntervalMillis: 5000
        },
        extraControls: JDBC_SINK_CONTROLS
    },
    redisSink: {
        type: "SINK",
        operator: "REDIS_SINK",
        defaultName: t("studio.operator.redisSink", "Redis Sink"),
        runnableInRuntime: true,
        defaultConfig: {
            "host": "localhost",
            "port": 6379,
            "username": "",
            "password": "",
            "database": 0,
            "timeoutMs": 5000,
            "dataType": "STRING",
            "valueField": "value",
            "key": "${key}",
            "expireSeconds": 0,
            "batchSize": 1,
            "flushIntervalMillis": 1000,
            "maxRetries": 0,
            "retryBackoffMillis": 500
        },
        controls: [
            ...REDIS_CONTROLS, { key: "key", label: "redisKey" }, { key: "expireSeconds", type: "number" },
            { key: "batchSize", type: "number", min: 1, max: 4096 },
            { key: "flushIntervalMillis", type: "number", min: 1 },
            { key: "maxRetries", type: "number", min: 0, max: 10 },
            { key: "retryBackoffMillis", type: "number", min: 0, max: 60000 }
        ]
    },
    httpSink: {
        type: "SINK",
        operator: "HTTP_SINK",
        defaultName: t("studio.operator.httpSink", "HTTP Sink"),
        runnableInRuntime: true,
        defaultConfig: {
            "url": "https://example.com/records",
            "method": "POST",
            "headers": {},
            "queryParams": {},
            "authType": "NONE",
            "username": "",
            "password": "",
            "bearerToken": "",
            "connectTimeoutMillis": 10000,
            "requestTimeoutMillis": 30000,
            "requestIntervalMillis": 0,
            "maxRetries": 2,
            "retryBackoffMillis": 500,
            "maxResponseBytes": 0,
            "bodyTemplate": "",
            "idempotencyKeyField": "",
            "batchSize": 1,
            "flushIntervalMillis": 1000
        },
        controls: [
            { key: "url", label: "httpUrl" }, { key: "method", options: ["POST", "PUT", "PATCH"] },
            ...HTTP_CONTROLS,
            { key: "bodyTemplate", type: "jsonText" }, { key: "idempotencyKeyField" },
            { key: "batchSize", label: "httpBatchSize", type: "number", min: 1, max: 10000 },
            { key: "flushIntervalMillis", type: "number", min: 1 }
        ]
    },
    postgresqlSink: {
        type: "SINK",
        operator: "POSTGRESQL_SINK",
        defaultName: t("studio.operator.postgresqlSink", "PostgreSQL Sink"),
        runnableInRuntime: true,
        defaultConfig: {
            ...JDBC_DEFAULTS, fieldMappings: {},
            url: "", username: "", password: "", schema: "public", table: "", fields: [],
            primaryKeys: [], writeMode: "INSERT", enableUpsert: false, batchSize: 1000, batchIntervalMs: 5000
        },
        controls: [
            { key: "url", label: "postgresqlUrl" }, { key: "username" }, { key: "password", type: "password" },
            { key: "schema" }, { key: "table" }, { key: "fields", type: "list", label: "writeFields" },
            { key: "writeMode", options: ["INSERT", "UPSERT", "UPDATE", "DELETE"], onChange: config => {
                config.enableUpsert = config.writeMode === "UPSERT";
            } },
            { key: "primaryKeys", type: "list", visible: config => config.writeMode !== "INSERT" },
            { key: "batchSize", type: "number" }, { key: "batchIntervalMs", type: "number" },
            ...JDBC_SINK_CONTROLS
        ]
    },
    clickHouseSink: {
        type: "SINK",
        operator: "CLICKHOUSE_SINK",
        defaultName: t("studio.operator.clickHouseSink", "ClickHouse Sink"),
        runnableInRuntime: true,
        defaultConfig: {
            host: "http://localhost:8123", database: "default", table: "", username: "default", password: "",
            bulkSize: 20000, asyncInsert: false, ...WAREHOUSE_DEFAULTS
        },
        controls: [
            { key: "host", label: "clickHouseHost" }, { key: "bulkSize", type: "number" },
            { key: "database", label: "databaseName" }, { key: "table" },
            { key: "asyncInsert", type: "checkbox" },
            ...WAREHOUSE_CONTROLS
        ]
    },
    dorisSink: {
        type: "SINK",
        operator: "DORIS_SINK",
        defaultName: t("studio.operator.dorisSink", "Doris Sink"),
        runnableInRuntime: true,
        defaultConfig: {
            fenodes: "http://localhost:8030", database: "", table: "", username: "", password: "",
            labelPrefix: "streamcraft", batchSize: 1024, strictMode: false, ...WAREHOUSE_DEFAULTS
        },
        controls: [
            { key: "fenodes" }, { key: "labelPrefix" }, { key: "batchSize", type: "number" },
            { key: "database", label: "databaseName" }, { key: "table" },
            { key: "strictMode", type: "checkbox" },
            { key: "loadTimeoutSeconds", type: "number", min: 1, optional: true },
            ...WAREHOUSE_CONTROLS
        ]
    },
    mysqlSink: {
        type: "SINK",
        operator: "MYSQL_SINK",
        defaultName: t("studio.operator.mysqlSink", "MySQL Sink"),
        runnableInRuntime: true,
        defaultConfig: {
            ...JDBC_DEFAULTS, fieldMappings: {},
            url: "", username: "", password: "", database: "", table: "", fields: [],
            primaryKeys: [], writeMode: "INSERT", enableUpsert: false, batchSize: 1000, batchIntervalMs: 5000
        },
        extraControls: JDBC_SINK_CONTROLS
    },
    elasticsearchSink: {
        type: "SINK",
        operator: "ELASTICSEARCH_SINK",
        defaultName: t("studio.operator.elasticsearchSink", "Elasticsearch Sink"),
        runnableInRuntime: true,
        defaultConfig: {
            hosts: [],
            index: "",
            indexType: "",
            ...ELASTICSEARCH_DEFAULTS,
            writeMode: "INDEX", routingField: "", maxBatchBytes: 0,
            primaryKeys: [],
            keyDelimiter: "_",
            fields: [],
            maxBatchSize: 10,
            flushIntervalMillis: 5000,
            maxRetryCount: 3,
            authType: "NONE",
            username: "",
            password: "",
            apiKeyId: "",
            apiKey: "",
            apiKeyEncoded: ""
        },
        extraControls: [
            { key: "writeMode", options: ["INDEX", "CREATE", "UPDATE", "UPSERT", "DELETE"] },
            { key: "routingField" }, { key: "maxBatchBytes", type: "number", min: 0 },
            ...ELASTICSEARCH_CONTROLS
        ]
    },
    influxDbSink: {
        type: "SINK",
        operator: "INFLUXDB_SINK",
        defaultName: t("studio.operator.influxDbSink", "InfluxDB Sink"),
        runnableInRuntime: true,
        defaultConfig: {
            url: "",
            database: "",
            measurement: "",
            keyTime: "time",
            keyTags: [],
            fields: [],
            batchSize: 100,
            maxRetries: 3,
            maxBatchBytes: 0,
            retryBackoffMultiplierMillis: 100,
            maxRetryBackoffMillis: 1000,
            connectTimeoutMillis: 10000,
            flushIntervalMillis: 5000,
            precision: "ms",
            username: "",
            password: ""
        },
        extraControls: [
            { key: "requestTimeoutMillis", label: "influxRequestTimeout", type: "number", min: 1, optional: true },
            { key: "maxBatchBytes", type: "number", min: 0 }
        ]
    },
    hdfsFileSink: {
        type: "SINK",
        operator: "HDFS_FILE_SINK",
        defaultName: t("studio.operator.hdfsFileSink", "HDFS File Sink"),
        runnableInRuntime: true,
        defaultConfig: {
            "fs.defaultFS": "",
            path: "",
            tmp_path: "/tmp/streamcraft/hdfs-file",
            file_format_type: "JSON",
            sink_columns: [],
            partition_by: [],
            partition_dir_expression: "",
            is_partition_field_write_in_file: true,
            custom_filename: false,
            file_name_expression: "part-${now}",
            filename_time_format: "yyyyMMddHHmmss",
            batch_size: 1000,
            max_rows_per_file: 0,
            max_file_size_bytes: 0,
            flushIntervalMillis: 5000,
            field_delimiter: "\\001",
            row_delimiter: "\\n",
            csv_use_header_line: false,
            encoding: "UTF-8",
            compress_codec: "none",
            hdfs_site_path: "",
            kerberos_principal: "",
            kerberos_keytab_path: ""
        },
        extraControls: [
            { key: "max_rows_per_file", type: "number", min: 0, max: Number.MAX_SAFE_INTEGER },
            { key: "max_file_size_bytes", type: "number", min: 0, max: Number.MAX_SAFE_INTEGER }
        ]
    }
};

const CATALOG_BY_OPERATOR = new Map();

// Apply optional inspector defaults to both new nodes and definitions saved before the controls existed.
for (const entry of Object.values(OPERATOR_CATALOG)) {
    CATALOG_BY_OPERATOR.set(entry.operator, entry);
    for (const control of entry.controls ?? entry.extraControls ?? []) {
        if (control.initial !== undefined) entry.defaultConfig[control.key] = control.initial;
    }
}

function catalogEntryForOperator(operator) {
    return CATALOG_BY_OPERATOR.get(operator) ?? null;
}

function toStudioNodeType(type) {
    return type === "TRANSFORM" ? "TRANSFORMER" : type;
}

function toDefinitionNodeType(type) {
    return type === "TRANSFORMER" ? "TRANSFORM" : type;
}

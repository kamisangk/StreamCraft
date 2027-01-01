<p align="center">
  <img src="service/src/main/resources/static/brand-logo.png" alt="StreamCraft logo" width="88" height="88">
</p>

<h1 align="center">StreamCraft</h1>

<p align="center">
  A visual stream-processing workbench for Apache Flink
</p>

<p align="center">
  English | <a href="README_CN.md">简体中文</a>
</p>

---

## Overview

StreamCraft turns stream-processing jobs from hand-written code into diagrams: drag operators, connect them into a DAG, and configure parameters in the browser-based DAG Studio. Save the pipeline, submit it to a Flink cluster with one click, and watch job status and metrics on the built-in monitoring pages.

It consists of two parts:

- **service** —— Spring Boot management service providing REST APIs, Thymeleaf pages, and pipeline metadata storage
- **core** —— Flink runtime JAR that compiles saved pipeline definitions into executable Flink jobs

## Features

- **Visual DAG Studio**: drag-and-drop authoring, port-based connections, per-node configuration, context-menu copy/delete
- **30+ built-in operators**: covering Source / Transform / Sink layers, from field-level processing to windowed aggregation
- **Pipeline lifecycle management**: save, preview, run, stop, and delete in one place
- **Runtime monitoring**: job status, Flink metrics, and runtime data in real time
- **Database support**: SQLite out of the box, switchable to MySQL

## Architecture

![StreamCraft architecture](.github/docs/assets/streamcraft-architecture.svg)

[Interactive architecture diagram](.github/docs/assets/streamcraft-architecture.html) · [Editable Archify source](.github/docs/.archify/architecture-streamcraft-20261109-222931/candidate.json)

The Spring Boot service manages pipeline definitions and runtime metadata. To run a pipeline, it starts a local Core submission process, which loads the saved DSL, builds a JobGraph, and submits it to Flink through REST. The service uses the stored JobID to query job status and metrics or request cancellation.

Source → Transform → Sink processing runs in the Flink cluster and connects directly to external systems. Shared DSL validation and connector parsing code is compiled into both Service and Core; previews run in a local Core process with external sinks intercepted. The diagram shows the logical runtime architecture rather than a specific deployment topology.

## Screenshots

<p align="center">
  <img src=".github/docs/assets/monitor-dark.png" alt="Task monitoring (dark mode)" width="100%">
  <img src=".github/docs/assets/dag-dark.png" alt="DAG Studio (dark mode)" width="100%">
</p>

## Getting Started

### Requirements

- Java 17
- Maven 3.8+
- (Optional) An Apache Flink standalone cluster for running jobs

### Build

Build all modules and generate the binary package from the repository root:

```bash
mvn clean package -DskipTests
```

Expected artifacts:

```text
streamcraft-dist/target/streamcraft-<version>-bin.tar.gz
streamcraft-dist/target/streamcraft-<version>-bin.zip
```

Maven derives `<version>` from Git for local builds and GitHub Actions. A commit tagged `v0.3.2` builds as `0.3.2`. Later commits include the first-parent distance and short commit hash, for example `0.3.2-42-g81e50b5`. Fetch the full history and tags for consistent versions.

### Start

Extract the package and run the startup script (on Windows, `bin\start-service.bat` also works):

```bash
bin/start-service.sh
```

Then open <http://localhost:8080>.

### Connect a Flink cluster

Open **Runtime target** and enter the JobManager REST address, such as `http://localhost:8081` or `https://gateway.example.org/flink`. Include the reverse proxy prefix. HTTP and HTTPS default to ports 80 and 443. **Test connection** checks `/overview`. Once saved, the connection settings apply to health checks, submission, monitoring, and cancellation.

- **Authentication** supports no authentication, Basic, Bearer, API key (one named header), up to 16 custom headers, or OAuth 2.0 client credentials. Leave a secret blank to reuse it for the same endpoint, authentication type, and matching username or header name.
- **OAuth 2.0** requires a token URL, client ID, and secret. Scope is optional. Service uses `client_secret_basic` to obtain tokens, caches them in memory, and refreshes them before expiry. Both endpoints require HTTPS, with HTTP allowed on `localhost`, `127.0.0.1`, and `[::1]`. Re-enter the secret after changing the cluster URL, token URL, client ID, or scope.
- **HTTPS** uses the JVM trust store by default. For a custom CA, upload PEM or DER certificates or a JKS or PKCS12 trust store. For mutual TLS (mTLS), upload a JKS or PKCS12 key store containing the client certificate and private key. Use the same password for the store and key. Each file can be up to 1 MiB. Service and Core verify the hostname. Same-origin token endpoints share the cluster TLS settings. Cross-origin token endpoints use only the JVM trust store.

Leave the file and password blank to reuse them for the same cluster URL. Re-enter the password when replacing a file. To clear request credentials, select no authentication and save. Clear the custom CA and mTLS settings individually by unchecking their options and saving.

Service encrypts credentials and pipeline revision history with AES-256-GCM. Set `STREAMCRAFT_FLINK_CREDENTIAL_KEY` to a Base64-encoded 32-byte key, or persist the automatically generated `~/.streamcraft/flink-credentials.key` under the Service account. Keep the same key across restarts and instances sharing a database. Back up the key separately. Losing it makes encrypted revisions unreadable even if you re-enter the credentials.

### Run Tests

```bash
# full core test suite
mvn -pl core test

# compile service and its tests only
mvn -pl service -DskipTests test-compile
```

## Repository Layout

```text
StreamCraft/
  core/            Flink runtime entrypoint, connector factories, transforms, and shared parser code
  service/         Spring Boot web application, REST APIs, Thymeleaf pages, and static frontend assets
  streamcraft-dist/  Binary distribution module (assembly descriptor, startup scripts, config)
  .docs/           Architecture, API, and operator documentation
  .github/docs/assets/  README screenshot assets
```

The root `pom.xml` builds the `core`, `service`, and `streamcraft-dist` modules; shared validation and connector parser code lives under `core/src/shared/java` and is compiled into both the runtime and the service.

## Supported Operators

### Sources

| Operator | Purpose |
|---|---|
| `KAFKA_SOURCE` | Consume Kafka records |
| `JDBC_SOURCE` | Read relational data in full or incremental mode |
| `REDIS_SOURCE` | Scan a single Redis instance using `host`, `port`, `database`, optional `username`/`password`, `keyPattern` and `scanCount`. Each row contains `key` and `valueField` (default `value`). Use a pattern matching one `dataType` (STRING or HASH). SCAN may repeat keys and reads a changing dataset. |
| `HTTP_SOURCE` | Read JSON objects or arrays from `url` via GET or POST. Configure `headers`, `queryParams`, `authType` (NONE/BASIC/BEARER), optional POST `body`, `resultPath` and `paginationMode` (NONE/PAGE_NUMBER/CURSOR). Each poll starts from the beginning up to `maxPages`. `maxPolls` defaults to 1, or use 0 for continuous polling. Checkpoints retain unread rows and the next request position. |
| `POSTGRESQL_SOURCE` | Set `url` (`jdbc:postgresql://host:5432/db`), `username`, `password` and `tablePath` (`schema.table`) or a SELECT `query`. The driver is bundled. FULL supports integer ranges via `partitionNum`, `partitionColumn`, `partitionLowerBound`, `partitionUpperBound`. For INCREMENTAL set `cursorField`, `cursorType` and optionally a unique `idField` for ties, `initialCursorValue`, `pollIntervalMillis` and `maxPolls` (0 runs continuously). |
| `MYSQL_CDC_SOURCE` | Read one MySQL table with Flink CDC. Events contain `before`, `after`, `op` (r/c/u/d), `database`, `table` and `ts_ms`. Checkpoints retain snapshot and binlog progress. |
| `MYSQL_SOURCE` | Read a MySQL table or SELECT query with optional numeric partitions or cursor polling |
| `ELASTICSEARCH_SOURCE` | Read Elasticsearch documents in full or incremental mode |
| `INFLUXDB_SOURCE` | Read InfluxDB time-series data |
| `HDFS_FILE_SOURCE` | Read files from HDFS |

For `MYSQL_CDC_SOURCE`, configure `hostname`, `port` (3306), `username`, `password`,
`database`, a single unqualified `table`, and `serverTimeZone` (UTC). Reserve a unique
`serverId` or range such as `5401-5404` for each job. The source caps its parallelism
at the number of IDs. Enable ROW binlogs with FULL row images and grant replication
and read access. Use a primary key for snapshot splitting (`splitSize`, `fetchSize`).
`startupMode` defaults to INITIAL (snapshot then changes). SNAPSHOT ends after the snapshot,
EARLIEST and LATEST start from the oldest available or current binlog position,
SPECIFIC needs `startupFile` and `startupPosition`, and TIMESTAMP needs
`startupTimestampMillis` (second-level positioning). The `op` values r/c/u/d mean
snapshot, insert, update and delete. For deletes, read `before` as `after` is null.

For `MYSQL_SOURCE`, set `url` (`jdbc:mysql://host:3306/database`), optional
`username` and `password`, and either `tablePath` or `query`. The Core JAR
includes Connector/J. `fetchSize` defaults to 1000. For a bounded range scan,
set `partitionNum`, `partitionColumn`, `partitionLowerBound` and
`partitionUpperBound`. Both bounds are inclusive and the partition column must
be an integer column in the query result. With `readMode: INCREMENTAL`, use
`cursorField` and `cursorType` to poll for new rows with a single reader.
`sampleData` supplies records for Studio preview.

### Transforms

| Operator | Purpose |
|---|---|
| `METADATA` | Copy `ID`, `TIMESTAMP` (milliseconds) or `HEADER` into each `targetField` in `mappings`. For `HEADER`, set `headerKey` to a source key such as Kafka `topic` or HDFS `path`. `onMissingField` supports SET_NULL (default), SKIP and FAIL. Preview uses `source=mock`. |
| `FIELD_MAPPER` | Project `mappings` in order from the original record. `keepUnmappedFields` preserves other fields. `onMissingField` accepts SET_NULL (default), SKIP or FAIL. `user.id=7 → user_id=7` |
| `JSON_PATH` | Read JSON text or structured `sourceField` with `mappings` of `path` to `targetField`. Missing paths yield null unless `ignoreMissingPath` is false. `$.order.id → order_id=7` |
| `REGEX_EXTRACT` | Extract `group` values from the first `pattern` match into `targetField` entries. Unmatched records pass through. `id=42 → id="42"` |
| `REGEX_REPLACE` | Replace a Java `pattern` with `replacement` in `sourceField`. Set `replaceAll` to false for the first match only. `id=42 → id=#` |
| `STRING_PROCESS` | Apply `operation` to `sourceField` and write `targetField`. Supports TRIM, UPPER, LOWER, SUBSTRING (zero-based `start`, `length`), LPAD/RPAD (`pad`, `length`) and CONCAT (`fields`, `separator`). `" Ada " → "Ada"` |
| `SPLIT` | Split `sourceField` on a literal `delimiter` into one array (`targetField`) or named `targetFields`. Trailing empty parts are retained. `"x,y," → ["x","y",""]` |
| `FILL_NULL` | Fill nulls using typed `rules` (`field`, `value`). `fillMissing` defaults to true and `fillEmptyString` to false. `name=null → name="unknown"` |
| `REDIS_LOOKUP` | Look up a STRING or HASH by `key` (e.g. `user:${id}`) and write it to `valueField`. LEFT keeps unmatched rows, INNER drops them. Optional per-subtask LRU caches hits and misses (`cacheEnabled`, `cacheMaxSize`, `cacheTtlMs`). Preview passes input through offline. |
| `SQL_TRANSFORM` | Run a single row-local `query`, e.g. `SELECT id, UPPER(name) AS display_name FROM input WHERE amount > 0`. Supports leading `*`, nested fields, arithmetic, CASE, CAST, COALESCE, string functions, IN and BETWEEN. Alias computed columns. Missing fields yield NULL. WHERE keeps only TRUE. External tables, joins, subqueries and aggregates are rejected. |
| `JDBC_LOOKUP` | Use `keyMappings` to look up one row of `tablePath` and map `fields`. LEFT keeps misses, INNER drops them. Preview passes samples through without connecting. `user_id=7 → user_name="Ada"` |
| `PUT` / `PRUNE` / `RENAME` | Add, remove, and rename fields |
| `DESERIALIZE` / `SERIALIZE` | Parse and serialize record payloads |
| `FILTER` / `ROUTE` / `CASE_WHEN` | Filter records, split branches, and derive conditional values |
| `CAST` / `EVAL` / `GROK` / `CUSTOM_CODE` | Convert types, evaluate expressions, extract patterns, and run custom Java logic |
| `FLATTEN` / `EXPLODE` | Flatten nested objects and expand arrays into multiple records |
| `DEDUPLICATE` | Deduplicate by key with TTL or window controls |
| `LOOKUP_ENRICH` / `LOOKUP_JOIN` | Enrich records through static lookup data and lookup joins |
| `STREAM_JOIN` | Join two upstream streams through explicit left/right input ports |
| `DATA_QUALITY` | Validate required fields, types, ranges, enums, and regular expressions |
| `TIME_DERIVE` | Parse, format, convert, and derive time partition fields |
| `MASK_HASH` | Mask sensitive values or hash them before writing downstream |
| `AGGREGATE` | Count/time windows with count, sum, min, max, avg, count distinct, first/last, top N, collect list/set |

### Sinks

| Operator | Purpose |
|---|---|
| `KAFKA_SINK` | Write records to Kafka |
| `JDBC_SINK` | Write records to relational databases |
| `REDIS_SINK` | Write `valueField` to a single Redis instance using `key` templates such as `user:${id}`. STRING uses SET or SETEX. HASH merges a non-empty map of scalar values with HSET. A positive `expireSeconds` adds a separate, non-atomic EXPIRE for HASH. Recovery can replay writes. |
| `HTTP_SINK` | Send each row as JSON via POST, PUT or PATCH using the HTTP source request settings. Optional `bodyTemplate` supports `"${field}"` values with their original types. Only 2xx succeeds. Network errors, 429 and 5xx can retry (`maxRetries`, `retryBackoffMillis`). Use `idempotencyKeyField` with a receiver that honors Idempotency-Key to handle replays. |
| `POSTGRESQL_SINK` | Use `url`, `username`, `password`, optional `schema`, `table` and `fields`. Set `enableUpsert` and `primaryKeys` for native ON CONFLICT updates against a matching unique index. Batches flush on `batchSize`, elapsed `batchIntervalMs` checked on arrival, checkpoint or close. Replays can duplicate inserts. |
| `CLICKHOUSE_SINK` | Send JSONEachRow batches to an existing `database` and `table` via HTTP `host` (e.g. `http://localhost:8123`). Configure `username`, `password`, `bulkSize`, `flushIntervalMillis`, `connectTimeoutMillis`, `requestTimeoutMillis` and `maxRetries`. Batches also flush at checkpoints and end of input. Retries or replay may duplicate rows. |
| `DORIS_SINK` | Stream Load JSON lines into `database` and `table` via `fenodes` (comma-separated FE HTTP endpoints or an array), `username` and `password`. Configure `batchSize`, `labelPrefix` and the same timeout, flush and retry fields as ClickHouse. FE redirects preserve PUT. Retries reuse the batch label. Publish Timeout means committed but visibility is pending. Checkpoint replay can duplicate rows. |
| `MYSQL_SINK` | Batch insert or upsert rows in an existing MySQL table |
| `ELASTICSEARCH_SINK` | Write documents to Elasticsearch |
| `INFLUXDB_SINK` | Write points to InfluxDB |
| `HDFS_FILE_SINK` | Write files to HDFS |

When you set `deliveryGuarantee` to `EXACTLY_ONCE` on `KAFKA_SINK`, enable Flink checkpointing, keep the DSL `pipelineId` stable, and set `STREAMCRAFT_DEPLOYMENT_NAMESPACE`. Use a distinct namespace for each independent deployment sharing a Kafka cluster.

`transactionTimeoutMs` defaults to `600000` (10 minutes). Set it above the expected checkpoint and recovery duration and no higher than the broker's `transaction.max.timeout.ms`. Downstream consumers must use `isolation.level=read_committed` to hide uncommitted transactions.

For `MYSQL_SINK`, set `url`, `table` and `fields`. You can set `database` to
override the default database in the JDBC URL, and supply `username` and
`password`. `batchSize` defaults to 1000 and `batchIntervalMs` defaults to 5000.
The interval is checked on incoming records. Checkpoints also flush buffered
rows. Set `enableUpsert` to `true` and list `primaryKeys` to update non-key
columns on a MySQL primary or unique key conflict. Use a transactional table
such as InnoDB for rollback on batch failure. Delivery is at-least-once.

> Pipeline edges use semantic ports: ordinary operators use `records`; Filter uses `matched` / `rejected`; Data Quality uses `clean` / `dirty`; Stream Join uses `left` / `right`; Route output ports are defined by its route configuration.

## Configuration

Common properties (`conf/application.properties`):

| Property | Default | Description |
|---|---|---|
| `server.port` | `8080` | HTTP port (overridable via the `SERVER_PORT` environment variable) |
| `streamcraft.datasource.type` | `sqlite` | Database type: `sqlite` or `mysql` |
| `spring.datasource.url` | `jdbc:sqlite:streamcraft-service.db` | Database connection URL |
| `spring.jpa.hibernate.ddl-auto` | `validate` | Flyway owns the schema; Hibernate validates only |
| `spring.datasource.hikari.maximum-pool-size` | `1` | Database pool size |
| `streamcraft.auth.remember-me-validity-seconds` | `1209600` | Remember-me cookie validity in seconds |
| `streamcraft.internal.token` | `streamcraft-local-internal-token` | Token for protected internal service calls |
| `logging.file.name` | `./logs/streamcraft-service.log` | Log file path |
| `streamcraft.flink.core-jar-path` | `../core/target/streamcraft-core.jar` | Core JAR path |
| `streamcraft.flink.connect-timeout` | `2s` | Flink REST connection timeout |
| `streamcraft.flink.read-timeout` | `3s` | Flink REST read timeout |
| `streamcraft.flink.checkpoint-storage` | Unset | Required for remote submission. Set `STREAMCRAFT_CHECKPOINT_STORAGE` to a durable checkpoint URI the Flink cluster can read and write. |
| `streamcraft.deployment.namespace` | Unset | Required for Kafka `EXACTLY_ONCE`. Set `STREAMCRAFT_DEPLOYMENT_NAMESPACE` to a stable deployment namespace. |
| `streamcraft.runtime-target.validation-interval` | `5000` | Runtime target health-check interval in milliseconds |
| `streamcraft.pipeline.snapshots.enabled` | `true` | Set `STREAMCRAFT_PIPELINE_SNAPSHOTS_ENABLED=false` and restart Service to pause new runs. Existing snapshot reads, metrics and stops remain available. |
| `streamcraft.pipeline.runtime.service-base-url` | `http://localhost:8080` | Base URL used by Flink jobs to call the service |
| `streamcraft.pipeline.runtime.parallelism` | `1` | Default pipeline parallelism |

### AI console, Studio drafts, deployments and inspections

All AI capabilities default to off. Sign in as an administrator, open **Settings → AI settings** (`/settings#settings-ai-panel`), enable the assistant and save. Changes apply to new requests immediately. Refresh the page to see **AI console** (`/ai`) in the sidebar.

- **Platform** shows stored pipeline counts by status. For a live check, select **Pipeline ID** or **Exact pipeline name**, enter the value and click **Check status**. Use the ID if several pipelines share a name.
- Compare the stored state with the timestamped Flink state, task counts and duration. A missing JobID or failed lookup leaves the live state `UNKNOWN`. The console distinguishes missing metrics from measured zeros.
- Choose **Open Studio**, then **AI console** in Studio to check the same pipeline again. The selection lasts up to 30 minutes in the same login session.

Access the admin console over HTTPS. Under **AI settings**, enter the OpenAI-compatible base URL (for example `https://model.example.org/v1`), model name and API key. Timeout defaults to 3000 ms and accepts 100–10000 ms. **Test connection** sends one fixed request using the draft configuration. The provider may charge for this request. It does not save changes or send workflow data. Enable **Use a model** and save.

Service encrypts the key in the database and only reports whether it is configured. Leave the key blank to retain it for the same address. Replace or explicitly clear it when changing addresses. Back up the Service encryption key separately from the database. After upgrading, reconfigure AI in Settings and remove old keys from the deployment. The previous files, environment variables and startup arguments are no longer read for AI settings.

Only status queries with a known live state can request an explanation. The model sees the state and how many metrics are available out of the total. Service excludes questions and pipeline definitions from the prompt. The model selects a predefined note in the UI language. Service allows two concurrent requests, no queue or SDK retries, a 48-token output budget and a 16 KiB response limit. If the model is unavailable, the console still shows the observations.

#### Review a draft

Enable the assistant and **Workflow drafts** in AI settings. The examples below work with model access disabled. Keep credentials out of instructions. Use the Studio inspector for connection details.

1. Start in the console without a selected pipeline or on a blank Studio canvas. Enter “Kafka JSON orders, amount >= 100, matched to MySQL, rejected to Kafka”. Review the filter and both destinations. From the console, open the draft in Studio in the same browser session.
2. Preview the five synthetic amounts in local Core, then apply the draft to the canvas. Enter “Change threshold from 100 to 200”. If there are multiple filters, select the intended filter in Studio first.
3. Preview again. Only 100 and 120 move from MySQL to Kafka. 99 stays on Kafka, while 200 and 360 stay on MySQL. Preview evaluates the supported filter and its two direct branches in isolation using mock input and collecting sinks. It requires the local Core JAR and does not test live connections, other operators or production data.
4. Apply or undo in Studio. Both actions affect the working copy only. Fill in the connection settings, check offsets and save. Choose one launch path, either **Run** in Studio or the deployment review below.

The examples above use local templates and make no model request. With model access configured, you can also try “Read orders from Kafka JSON and send records with amount at least 100 to MySQL and the rest back to Kafka” or “Adjust this filter threshold to 200”. Service sends the provider a sequence of recognized English or Chinese business terms in their original order and one decimal threshold. This can reveal the business rule. Pipeline definitions, node IDs, credentials, samples and unrecognized terms stay out of the prompt.

Drafts support only the numeric comparison `amount >= threshold`, with a nonnegative threshold of up to nine integer and six fractional digits. The filter must send matches directly to MySQL and rejections directly to Kafka. You can change the threshold only. If wording is ambiguous, a provider is unavailable or its response conflicts with your instruction, use the local templates above.

The draft API accepts instructions at `POST /api/ai/drafts`. Review with `GET /api/ai/drafts/{conversationId}` and request samples with `POST /api/ai/drafts/{conversationId}/preview`. POST requests require CSRF protection. Drafts belong to the signed-in administrator and expire with the conversation after at most 30 minutes or when the session ends. Regenerate after conflicting edits. Disabling the draft switch blocks generation and preview. Manual Studio remains available.

#### Deploy a saved pipeline

Enable the assistant and **Deployments** in AI settings and keep pipeline snapshots enabled. Administrators can deploy the Kafka orders flow above or a non-paginated HTTP source connected directly to an HTTP sink. Draft generation and model access are optional.

1. Open **Deployments** for the saved pipeline in Studio or the AI console. Set parallelism and select **Review plan**. A first launch is eligible. For a fresh restart, Flink must report `FINISHED`, `CANCELED` or `FAILED` for the previous JobID on its original target. A stored status alone is insufficient.
2. Check the saved revision, changes, target, previous job, input position and output policy. **Confirm and deploy** starts a new production job without restoring state. Input may repeat or be skipped, and writes may be duplicated. Stopping cannot undo writes. Review again after changes or expiry (five minutes).
3. Check **History** in either view. Only Flink reporting `RUNNING` for the expected JobID verifies startup. Verify output separately. After a timeout or lost reply, avoid resubmitting. If **Manual check required** appears, use **Check JobID again** to query the original job without launching another.

To freeze new confirmations, turn off **Deployments** in AI settings. Keep the console enabled for history and rechecks. Service continues checking uncertain submissions.

#### Replace a running job or restore an earlier configuration

Enable reviewed deployments as above. Run one Service instance with matching Core and Flink 2.2.0. Create a private, durable savepoint directory mounted at the same absolute path for Service, JobManager and TaskManagers. Grant read and write access and check the Flink REST permissions for stop, savepoint status, job details and checkpoints. Keep checkpoint storage configured separately. Set `STREAMCRAFT_REPLACEMENT_ENABLED=true` and `STREAMCRAFT_REPLACEMENT_DIRECTORY=file:///srv/streamcraft/savepoints` (adjust to your mount), then restart Service **before the first reviewed launch**. Existing jobs without verified stable operator IDs cannot be upgraded in place.

1. Deploy the live Kafka JSON orders graph through **Deployments**. The filter routes matches to MySQL and rejects to Kafka JSON with `AT_LEAST_ONCE`. Once startup is verified, change only the number in `amount >= 100` and save. Keep all IDs, connections, target, parallelism and other graph settings unchanged.
2. As the same administrator, open **Review plan** in Studio or the AI console. Check both thresholds, old JobID, target and delivery policy. **Confirm stop and replace** requests a savepoint with `drain=false`. Processing pauses. Service requires a readable savepoint and the previous job in `FINISHED` before restoring. Check **History** for the trigger ID, savepoint, previous state and new JobID. Startup verification requires both `RUNNING` and the matching restored savepoint. Check Kafka offsets and both outputs separately. Writes may repeat and the sinks do not commit atomically.
3. For an uncertain result, keep the original target and savepoint available. Check the recorded JobIDs and trigger in Flink and use **Check JobID again**. Avoid manual resubmission. For **Recovery required**, use **Review rollback** to inspect recovery from the recorded savepoint. For a running replacement, rollback takes a new savepoint. Verify the proposed revision and confirm separately. The previous configuration becomes a new saved revision. Reload Studio before editing again. Earlier writes remain in both destinations.

To disable new replacements, set `STREAMCRAFT_REPLACEMENT_ENABLED=false` and restart Service. Keep the database, credentials and savepoints until all attempts are resolved. Disabling replacements also prevents a new rollback.

#### Schedule read-only inspections

Enable the assistant and **Inspections** in AI settings. Use a single Service instance. Inspections cannot submit, restart or stop Flink jobs. Model access is optional.

1. As an administrator, open **Inspections** in the AI console. Choose the platform for stored job statuses or one pipeline for a live Flink check. Set an hourly, daily or Monday–Friday schedule. For example, choose daily at 09:00 in the default `Asia/Shanghai` zone.
2. Select **Preview schedule**. Check the scope, time zone and next three dates, then select **Confirm schedule** in the same session within five minutes. A new preview replaces the previous one. During daylight saving changes, the scheduler skips nonexistent times and runs once at the earlier offset for repeated times.
3. Use **Run now** on an enabled schedule or open **Reports** for the latest 100 occurrences. Only the owner can manage the schedule and read its reports. Service rechecks access before collecting and publishing results. Counts cover observed jobs only. With no observations, the failure count is unknown. A model outage leaves the evidence available.

After downtime, Quartz records up to 128 missed times per schedule per pass. It skips earlier checks and runs only the most recent one. If a prolonged database outage leaves a check stuck in RUNNING after writes recover, restart the single Service instance with inspections enabled to release the slot. Checks interrupted by a restart appear as `INTERRUPTED`. **Pause** suspends a schedule. **Resume** starts at the next future occurrence. To disable all new inspections, turn off **Inspections** in AI settings. Leave the console enabled for history. Pause schedules first to avoid catch-up when re-enabling inspections.

### Switching to MySQL

```bash
export STREAMCRAFT_DATASOURCE_TYPE=mysql
export STREAMCRAFT_DATASOURCE_URL='jdbc:mysql://localhost:3306/streamcraft?useUnicode=true&characterEncoding=utf8&serverTimezone=UTC'
export SPRING_DATASOURCE_USERNAME=streamcraft
export SPRING_DATASOURCE_PASSWORD=streamcraft
bin/start-service.sh
```

### Upgrading and rolling back

**Back up the database and credential key before upgrading.** Restrict access to the database, backups and editor responses. The current editable definition remains in plaintext and may contain secrets.

Flyway V6 adds `pipelines.edit_revision` and encrypted `pipeline_revisions`. V7 adds `pipeline_executions` to bind each new job to its submitted revision and runtime target. V8 adds `deployments` and `deployment_events` for recovery and history. V9 adds `inspection_schedules` and `inspection_runs` for schedules and reports. V10 records the savepoint trigger, recovery location, prior state and resume phase on the deployment. Existing Kafka claims remain in effect. Older jobs have an unverified revision. Deleting a pipeline retains revision and execution history.

For rollback, pause inspections and new runs as described above. Keep a compatible Service available until outstanding submissions and jobs finish and active bindings are resolved. Preserve the V6–V10 records, claims, original target settings and key. Restoring a pre-upgrade database loses subsequent changes. Resume submissions only with compatible Service and Core versions.

## Package Layout

```text
streamcraft-<version>-bin/
  bin/            start/stop/status scripts (sh and bat) plus streamcraft-env.sh
  conf/           application.properties
  libs/           streamcraft-service-<version>.jar and dependencies
  flink-libs/     streamcraft-core.jar
  logs/           runtime logs
  data/           database files
  docs/           README.md / README_CN.md
```

## Main Pages

| Path | Page |
|---|---|
| `/login` | Login |
| `/main` | Overview |
| `/ai` | AI console, Studio drafts, deployments and inspections (administrators, when enabled) |
| `/pipelines` | Pipeline list |
| `/pipelines/{id}/monitor` | Pipeline monitor detail |
| `/studio` | Create pipeline |
| `/studio/{id}` | Edit pipeline |
| `/runtime-target` | Flink runtime target |
| `/settings` | Password and AI settings |

## Main APIs

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/api/pipelines` | Save pipeline |
| `GET` | `/api/pipelines` | List pipelines |
| `GET` | `/api/pipelines/{id}` | Read pipeline details |
| `GET` | `/api/pipelines/{id}/versions` | Read editable, accepted and verified running revisions |
| `GET` | `/api/pipelines/{id}/monitor-graph` | Read the submitted graph without operator configuration or samples |
| `GET` | `/api/pipelines/{id}/definition` | Read the editable DSL as an authorized user |
| `POST` | `/api/pipelines/preview` | Preview pipeline |
| `POST` | `/api/pipelines/{id}/run` | Run pipeline |
| `POST` | `/api/pipelines/{id}/stop` | Request asynchronous cancellation |
| `DELETE` | `/api/pipelines/{id}` | Delete pipeline |
| `GET` | `/api/pipelines/{id}/metrics` | Read Flink metrics |
| `GET` | `/api/pipelines/monitor` | Read global task monitor data |
| `GET` | `/api/overview` | Read overview statistics |
| `POST` | `/api/ai/status-queries` | Query platform or pipeline status (admin, CSRF required) |
| `GET` | `/api/ai/sessions/{id}` | Restore the current administrator’s selection |
| `GET` | `/api/ai/health` | Read model configuration status or the last result without contacting the provider (admin) |
| `GET` | `/api/runtime-target` | Read the Flink target |
| `POST` | `/api/runtime-target/standalone/test` | Test the Flink connection without saving |
| `PUT` | `/api/runtime-target/standalone` | Save the Flink target |
| `GET` / `PUT` | `/api/settings/ai` | Read or save administrator settings with a revision and a write-only key |
| `POST` | `/api/settings/ai/test` | Test candidate settings without saving |
| `POST` | `/api/settings/password` | Change the admin password |

### Saving and running a specific revision

- Create without `id` or `baseRevision`. New pipelines start at revision 1. Pipelines upgraded from before V6 start at 0. Each save advances the revision.
- Keep the decimal `X-Pipeline-Revision` response header from `GET /api/pipelines/{id}` or `POST /api/pipelines` with that document. Send it as the JSON number `baseRevision` on both save and run. After saving, run with the returned revision. On HTTP 409 keep local edits and compare with the latest definition before retrying. Legacy clients may omit the field. Such saves can overwrite concurrent edits, and runs pin the saved revision validated at submission.
- `/versions` reports `editableRevision` and the last acknowledged `acceptedRevision`. Only trust `runningRevision` when `runningVerified` is true. Service checks the original target and matching Flink JobID for raw `RUNNING`. Missing revisions may be omitted. Match `/monitor-graph` and `/metrics` by `jobId`. Hide the graph if the revision is unknown or the IDs differ.
- Core reads the pinned DSL via `GET /api/pipelines/{id}/definition?deploymentId={uuid}` with the internal token header. Replace the default `STREAMCRAFT_INTERNAL_TOKEN` with a private value. The UUID selects a snapshot and grants no access on its own. Internal reads require it while the execution is active. The reference expires after five minutes or earlier on retirement. Later saves leave the submitted graph and metric mapping unchanged.

### Stopping and retrying a pipeline

- If `/stop` returns `lastRunStatus: RUNNING`, refresh the status with `GET /api/pipelines/{id}`. Wait for the job to end before deleting or rerunning the pipeline. StreamCraft displays both `FINISHED` and `CANCELED` Flink jobs as `STOPPED`.
- A timeout, interruption or mismatched acknowledgement can leave a submission active and block reruns and deletion. Check the recorded JobID on the original target. Service must observe `CANCELED`, `FINISHED` or `FAILED` for that job. A 404, a failed lookup or expiry of the read window cannot release the binding. This also applies to Kafka `EXACTLY_ONCE` claims. Allow at least two minutes for a pending Kafka submission before retrying.
- Resolve active jobs before saving runtime settings or rotating credentials. Even saving the same URL creates a new connection revision. Service blocks snapshot reads and cancellation against the changed target, and job metrics become unavailable. If the original connection or job state cannot be verified, ask the cluster operator to reconcile the recorded JobID on the original cluster. Keep the execution and claim records intact.

## License

[Apache License 2.0](LICENSE)

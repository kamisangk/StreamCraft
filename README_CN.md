<p align="center">
  <img src="service/src/main/resources/static/brand-logo.png" alt="StreamCraft logo" width="88" height="88">
</p>

<h1 align="center">StreamCraft</h1>

<p align="center">
  面向 Apache Flink 的可视化流处理工作台
</p>

<p align="center">
  <a href="README.md">English</a> | 简体中文
</p>

---

## 简介

StreamCraft 把流处理作业的搭建从写代码变成画图：在浏览器 DAG Studio 中拖拽算子、连线成图、配置参数，保存后一键提交到 Flink 集群运行，并通过内置监控页观察作业状态与指标。

整体由两部分组成：

- **service** —— Spring Boot 管理服务，提供 REST API、Thymeleaf 页面与流水线元数据存储
- **core** —— Flink 运行时 JAR，把已保存的流水线定义编译为可执行的 Flink 作业

## 特性

- **可视化 DAG Studio**：拖拽搭图、端口连线、节点级参数配置，右键复制/删除
- **30+ 内置算子**：覆盖 Source / Transform / Sink 三层，从字段级处理到窗口聚合
- **流水线生命周期管理**：保存、预览、运行、停止、删除一站式操作
- **运行时监控**：作业状态、Flink 指标、运行数据实时查看
- **数据库支持**：默认 SQLite 开箱即用，可切换 MySQL

## 项目架构

![StreamCraft 项目架构](.github/docs/assets/streamcraft-architecture.svg)

[查看交互式架构图](.github/docs/assets/streamcraft-architecture.html) · [Archify 可编辑源文件](.github/docs/.archify/architecture-streamcraft-20261109-222931/candidate.json)

Spring Boot Service 负责管理管道定义与运行元数据。运行管道时，Service 启动本地 Core 提交进程，由该进程读取已保存的 DSL、构建 JobGraph，再通过 REST 提交到 Flink。Service 根据持久化的 JobID 查询作业状态、指标或请求停止作业。

Source → Transform → Sink 数据处理在 Flink 集群中执行，直接读写外部系统。DSL 校验和连接器解析代码由 Service 与 Core 共享；预览通过本地 Core 进程运行，并拦截外部 Sink。图中展示的是逻辑运行架构，具体部署方式可按环境调整。

## 截图

<p align="center">
  <img src=".github/docs/assets/monitor-dark.png" alt="任务监控（夜间模式）" width="100%">
  <img src=".github/docs/assets/dag-dark.png" alt="DAG Studio（夜间模式）" width="100%">
</p>

## 快速开始

### 环境要求

- Java 17
- Maven 3.8+
- （可选）Apache Flink Standalone 集群，用于提交运行作业

### 构建

在仓库根目录构建全部模块并生成部署包：

```bash
mvn clean package -DskipTests
```

预期产物：

```text
streamcraft-dist/target/streamcraft-<version>-bin.tar.gz
streamcraft-dist/target/streamcraft-<version>-bin.zip
```

本地构建和 GitHub Actions 都由 Maven 根据 Git 生成 `<version>`。例如，标签 `v0.3.2` 对应 `0.3.2`，后续提交追加沿第一父提交路径计算的提交数和短哈希，如 `0.3.2-42-g81e50b5`。请拉取完整的提交历史和标签，确保本地与 CI 版本一致。

### 启动

解压部署包后执行启动脚本（Windows 亦可直接运行 `bin\start-service.bat`）：

```bash
bin/start-service.sh
```

启动后访问 <http://localhost:8080>。

### 接入 Flink 集群

在「运行目标」中填写 JobManager REST 地址，例如 `http://localhost:8081` 或 `https://gateway.example.org/flink`。使用反向代理时请带上路径前缀。HTTP 和 HTTPS 的默认端口分别为 80 和 443。「测试连接」会验证 `/overview`，成功保存后，健康检查、作业提交、监控和取消都会使用该连接配置。

- **请求认证**可选无认证、Basic、Bearer、API Key（单个指定名称的请求头）、自定义请求头（最多 16 个）或 OAuth 2.0 客户端凭据。同一地址和认证方式下，用户名或请求头名称匹配时，凭据留空即可沿用已保存的值。
- **OAuth 2.0** 需要令牌地址、客户端 ID 和密钥，可选填 scope。Service 使用 `client_secret_basic` 获取令牌，在内存中缓存并提前刷新。集群和令牌地址均需使用 HTTPS，回环地址 `localhost`、`127.0.0.1`、`[::1]` 可使用 HTTP。更改集群地址、令牌地址、客户端 ID 或 scope 后需重新填写密钥。
- **HTTPS** 默认使用 JVM 信任库。自定义 CA 可上传 PEM、DER 证书或 JKS、PKCS12 信任库。启用双向 TLS（mTLS）时，上传含客户端证书和私钥的 JKS 或 PKCS12 密钥库，私钥和库使用相同密码。每个文件最大 1 MiB。Service 和 Core 均校验主机名。与集群同源的令牌地址共用集群 TLS 配置，跨源令牌地址只使用 JVM 信任库。

同一集群地址下，证书文件和密码留空可沿用已保存的值。替换文件时请重新输入对应密码。选择无认证可清除请求凭据，自定义 CA 和 mTLS 可分别取消勾选并保存。

Service 使用 AES-256-GCM 加密保存凭据和流水线历史版本。可将 `STREAMCRAFT_FLINK_CREDENTIAL_KEY` 设为经 Base64 编码的 32 字节密钥，或持久化 Service 运行账号首次加密时自动生成的 `~/.streamcraft/flink-credentials.key`。重启或多个实例共用数据库时需使用同一密钥。请单独备份密钥。密钥丢失后，即使重新填写凭据也无法解密历史版本。

### 运行测试

```bash
# core 模块全量测试
mvn -pl core test

# 仅编译 service 及其测试代码
mvn -pl service -DskipTests test-compile
```

## 仓库结构

```text
StreamCraft/
  core/            Flink 运行入口、连接器工厂、转换算子和共享解析代码
  service/         Spring Boot Web 应用、REST API、Thymeleaf 页面和静态前端资源
  streamcraft-dist/  二进制发行包模块（assembly 描述、启动脚本、配置）
  .docs/           架构、接口和算子文档
  .github/docs/assets/  README 截图资源
```

根 `pom.xml` 聚合构建 `core`、`service`、`streamcraft-dist` 三个模块；共享校验与连接器配置解析代码位于 `core/src/shared/java`，同时编译进运行时与服务模块。

## 支持的算子

### Source

| 算子 | 用途 |
|---|---|
| `KAFKA_SOURCE` | 消费 Kafka 记录 |
| `JDBC_SOURCE` | 以全量或增量模式读取关系型数据库数据 |
| `REDIS_SOURCE` | 按 `keyPattern` 和 `scanCount` 扫描单机 Redis，配置 `host`、`port`、`database` 及可选的 `username`、`password`。每条记录包含 `key` 和 `valueField`（默认 `value`）。匹配的键应属于同一 `dataType`（STRING 或 HASH）。SCAN 期间数据可变化，键可能重复。 |
| `HTTP_SOURCE` | 通过 GET 或 POST 从 `url` 读取 JSON 对象或对象数组。可配置 `headers`、`queryParams`、`authType`（NONE/BASIC/BEARER）、POST 请求体 `body`、`resultPath` 和 `paginationMode`（NONE/PAGE_NUMBER/CURSOR）。每轮从头读取，最多 `maxPages` 页。`maxPolls` 默认 1，设为 0 时持续轮询。检查点记录未读行及下次请求位置。 |
| `POSTGRESQL_SOURCE` | 内置驱动，配置 `url`（`jdbc:postgresql://host:5432/db`）、`username`、`password` 和 `tablePath`（`schema.table`）或 SELECT 查询 `query`。FULL 支持 `partitionNum`、`partitionColumn`、`partitionLowerBound`、`partitionUpperBound` 整数分片。INCREMENTAL 配置 `cursorField`、`cursorType`，可用唯一 `idField` 区分相同游标，支持 `initialCursorValue`、`pollIntervalMillis`、`maxPolls`（0 持续轮询）。 |
| `MYSQL_CDC_SOURCE` | 通过 Flink CDC 读取单表快照与 binlog，输出 `before`、`after`、`op`（r/c/u/d）、`database`、`table`、`ts_ms`，检查点保存快照和日志进度。 |
| `MYSQL_SOURCE` | 读取 MySQL 表或 SELECT 查询，支持数字范围分片和游标轮询 |
| `ELASTICSEARCH_SOURCE` | 以全量或增量模式读取 Elasticsearch 文档 |
| `INFLUXDB_SOURCE` | 读取 InfluxDB 时序数据 |
| `HDFS_FILE_SOURCE` | 从 HDFS 读取文件 |

`MYSQL_CDC_SOURCE` 配置 `hostname`、`port`（3306）、`username`、`password`、`database`、
单表名 `table` 和 `serverTimeZone`（UTC）。每个作业分配独立 `serverId` 或范围（如 `5401-5404`），
源并行度受可用 ID 数量限制。MySQL 需开启 ROW 格式 binlog、FULL 行镜像并授予复制和读取权限。
快照分片使用主键，可调 `splitSize` 和 `fetchSize`。`startupMode` 默认 INITIAL（快照后持续读取），
SNAPSHOT 仅读快照，EARLIEST 和 LATEST 分别从最早可用和当前位点读取，SPECIFIC 需填
`startupFile` 和 `startupPosition`，TIMESTAMP 需填 `startupTimestampMillis`（按秒定位）。
`op` 的 r/c/u/d 分别代表快照、新增、更新和删除，删除事件的 `after` 为 null，原始值在 `before` 中。

`MYSQL_SOURCE` 使用 `url`（`jdbc:mysql://host:3306/database`）、可选的
`username` 和 `password`，以及 `tablePath` 或 `query`。Core JAR 内置
Connector/J，`fetchSize` 默认 1000。全量分片使用 `partitionNum`、
`partitionColumn`、`partitionLowerBound` 和 `partitionUpperBound`，上下界均包含，
分片列须为查询结果中的整数列。增量轮询使用 `readMode: INCREMENTAL`、
`cursorField` 和 `cursorType`，由单个 reader 执行。Studio 预览读取 `sampleData`。

### Transform

| 算子 | 用途 |
|---|---|
| `METADATA` | 在 `mappings` 中指定 `source` 为 `ID`、`TIMESTAMP`（毫秒）或 `HEADER`，写入 `targetField`。选择 `HEADER` 时填写 `headerKey`，如 Kafka 的 `topic` 或 HDFS 的 `path`。缺失策略 `onMissingField` 支持 SET_NULL（默认）、SKIP 和 FAIL。预览使用 `source=mock`。 |
| `FIELD_MAPPER` | 按 `mappings` 顺序从原始记录投影字段。`keepUnmappedFields` 保留未映射字段，`onMissingField` 支持 SET_NULL（默认）、SKIP 和 FAIL。 `user.id=7 → user_id=7` |
| `JSON_PATH` | 读取 `sourceField` 中的 JSON 文本或对象，按 `mappings` 将 `path` 提取到 `targetField`。路径缺失默认写入 null，关闭 `ignoreMissingPath` 时抛错。 `$.order.id → order_id=7` |
| `REGEX_EXTRACT` | 将 `pattern` 首次匹配的捕获组 `group` 写入 `targetField`，未匹配时保留原记录。 `id=42 → id="42"` |
| `REGEX_REPLACE` | 以 `replacement` 替换 `sourceField` 中的 Java 正则匹配项，关闭 `replaceAll` 只替换首项。 `id=42 → id=#` |
| `STRING_PROCESS` | 通过 `operation` 处理 `sourceField` 并写入 `targetField`。支持 TRIM、UPPER、LOWER、SUBSTRING（`start` 从 0 开始、`length` 为长度）、LPAD/RPAD（`pad`、`length`）、CONCAT（`fields`、`separator`）。 `" Ada " → "Ada"` |
| `SPLIT` | 按字面分隔符 `delimiter` 拆分 `sourceField`，输出数组 `targetField` 或多个 `targetFields`，保留末尾空项。 `"x,y," → ["x","y",""]` |
| `FILL_NULL` | 使用 `rules` 中 `field` 对应的 `value` 填充空值，保留值类型。默认填充缺失字段 `fillMissing`，可开启 `fillEmptyString` 填充空字符串。 `name=null → name="unknown"` |
| `REDIS_LOOKUP` | 按 `key` 模板（如 `user:${id}`）查询 Redis STRING 或 HASH，将结果写入 `valueField`。未命中时 LEFT 保留原记录，INNER 丢弃。各子任务独立使用 LRU 缓存命中及未命中结果（`cacheEnabled`、`cacheMaxSize`、`cacheTtlMs`）。离线预览透传输入。 |
| `SQL_TRANSFORM` | 逐行执行一条 `query`，示例 `SELECT id, UPPER(name) AS display_name FROM input WHERE amount > 0`。支持首列 `*`、嵌套字段、算术、CASE、CAST、COALESCE、字符串函数、IN 和 BETWEEN。计算列需指定别名，缺失字段为 NULL，WHERE 仅保留 TRUE。拒绝外部表、关联、子查询和聚合。 |
| `JDBC_LOOKUP` | 按 `keyMappings` 查询 `tablePath` 中的一行并映射 `fields`。LEFT 保留未命中记录，INNER 丢弃未命中记录。预览直接透传样例，数据库连接数为零。 `user_id=7 → user_name="Ada"` |
| `PUT` / `PRUNE` / `RENAME` | 新增、删除和重命名字段 |
| `DESERIALIZE` / `SERIALIZE` | 解析和序列化记录内容 |
| `FILTER` / `ROUTE` / `CASE_WHEN` | 过滤记录、条件分支和条件派生字段 |
| `CAST` / `EVAL` / `GROK` / `CUSTOM_CODE` | 类型转换、表达式计算、模式提取和自定义 Java 逻辑 |
| `FLATTEN` / `EXPLODE` | 打平嵌套对象，把数组展开为多条记录 |
| `DEDUPLICATE` | 按 key 结合 TTL 或窗口去重 |
| `LOOKUP_ENRICH` / `LOOKUP_JOIN` | 静态维表补全记录或执行查找关联 |
| `STREAM_JOIN` | 通过显式 left/right 输入端口关联两路上游流 |
| `DATA_QUALITY` | 校验必填、类型、范围、枚举和正则规则 |
| `TIME_DERIVE` | 解析、格式化、转换和派生时间分区字段 |
| `MASK_HASH` | 写入下游前对敏感值脱敏或哈希 |
| `AGGREGATE` | 计数/时间窗口上的 count、sum、min、max、avg、count distinct、first/last、top N、collect list/set |

### Sink

| 算子 | 用途 |
|---|---|
| `KAFKA_SINK` | 写入 Kafka |
| `JDBC_SINK` | 写入关系型数据库 |
| `REDIS_SINK` | 使用 `key` 模板（如 `user:${id}`）将 `valueField` 写入单机 Redis。STRING 使用 SET 或 SETEX。HASH 通过 HSET 合并非空映射，字段值须为标量。`expireSeconds` 大于 0 时，HASH 单独执行 EXPIRE，两步不具备原子性。恢复时可能重放写入。 |
| `HTTP_SINK` | 沿用 HTTP 数据源的请求配置，通过 POST、PUT 或 PATCH 逐条写入 JSON。可选 `bodyTemplate` 中的 `"${field}"` 值保留原字段类型。仅 2xx 视为成功，网络错误、429 和 5xx 可按 `maxRetries` 和 `retryBackoffMillis` 重试。配合支持 Idempotency-Key 的接收端，使用 `idempotencyKeyField` 处理重复写入。 |
| `POSTGRESQL_SINK` | 配置 `url`、`username`、`password`、可选 `schema`、`table` 和 `fields`。启用 `enableUpsert` 并指定与唯一索引匹配的 `primaryKeys`，使用原生 ON CONFLICT 更新。达到 `batchSize`、新记录到达时已过 `batchIntervalMs`、检查点或关闭时提交批次，重放可能重复插入。 |
| `CLICKHOUSE_SINK` | 通过 HTTP `host`（如 `http://localhost:8123`）向已有 `database`、`table` 批量写入 JSONEachRow。配置 `username`、`password`、`bulkSize`、`flushIntervalMillis`、`connectTimeoutMillis`、`requestTimeoutMillis`、`maxRetries`。检查点和输入结束时也会刷写，重试或重放可能产生重复行。 |
| `DORIS_SINK` | 以 Stream Load 写入 JSON 行，配置 `fenodes`（FE HTTP 地址，逗号分隔或数组）、`database`、`table`、`username`、`password`、`batchSize`、`labelPrefix`。超时、刷新、重试字段同 ClickHouse。FE 重定向保留 PUT，重试复用批次标签。Publish Timeout 表示已提交但尚待可见，检查点重放可能重复写入。 |
| `MYSQL_SINK` | 批量插入或更新已有 MySQL 表 |
| `ELASTICSEARCH_SINK` | 写入 Elasticsearch 文档 |
| `INFLUXDB_SINK` | 写入 InfluxDB 点数据 |
| `HDFS_FILE_SINK` | 写入 HDFS 文件 |

将 `KAFKA_SINK` 的 `deliveryGuarantee` 设为 `EXACTLY_ONCE` 时，需启用 Flink 检查点，保持 DSL 的 `pipelineId` 稳定，并设置 `STREAMCRAFT_DEPLOYMENT_NAMESPACE`。共享同一 Kafka 集群的独立部署应使用不同的命名空间。

`transactionTimeoutMs` 默认值为 `600000`（10 分钟）。请将其设为大于预计的检查点与恢复总耗时，且不超过 Kafka Broker 的 `transaction.max.timeout.ms`。下游消费者应设置 `isolation.level=read_committed`，只读取已提交的事务。

`MYSQL_SINK` 需要配置 `url`、`table` 和 `fields`。可以用 `database` 覆盖
JDBC URL 中的默认数据库，并填写 `username` 和 `password`。`batchSize` 默认为
1000，`batchIntervalMs` 默认为 5000。写入端收到记录时检查批次间隔，checkpoint
也会触发刷写。启用 `enableUpsert` 并填写 `primaryKeys` 后，MySQL 主键或唯一键
冲突会更新非键列。使用 InnoDB 等事务表可在批次失败时回滚。投递语义为至少一次。

> 流水线边使用语义端口：普通算子为 `records`；Filter 为 `matched` / `rejected`；Data Quality 为 `clean` / `dirty`；Stream Join 为 `left` / `right`；Route 输出端口由路由配置决定。

## 配置

常用配置项（`conf/application.properties`）：

| 配置项 | 默认值 | 说明 |
|---|---|---|
| `server.port` | `8080` | HTTP 端口（可用环境变量 `SERVER_PORT` 覆盖） |
| `streamcraft.datasource.type` | `sqlite` | 数据库类型：`sqlite` 或 `mysql` |
| `spring.datasource.url` | `jdbc:sqlite:streamcraft-service.db` | 数据库连接 URL |
| `spring.jpa.hibernate.ddl-auto` | `validate` | Flyway 管理结构，Hibernate 仅校验 |
| `spring.datasource.hikari.maximum-pool-size` | `1` | 数据库连接池大小 |
| `streamcraft.auth.remember-me-validity-seconds` | `1209600` | 记住登录 Cookie 有效期（秒） |
| `streamcraft.internal.token` | `streamcraft-local-internal-token` | 内部服务调用保护 token |
| `logging.file.name` | `./logs/streamcraft-service.log` | 日志文件路径 |
| `streamcraft.flink.core-jar-path` | `../core/target/streamcraft-core.jar` | Core JAR 路径 |
| `streamcraft.flink.connect-timeout` | `2s` | Flink REST 连接超时 |
| `streamcraft.flink.read-timeout` | `3s` | Flink REST 读取超时 |
| `streamcraft.flink.checkpoint-storage` | 空 | 远程提交必填。设置 Flink 集群可读写的持久化检查点存储 URI，可通过 `STREAMCRAFT_CHECKPOINT_STORAGE` 指定 |
| `streamcraft.deployment.namespace` | 空 | Kafka `EXACTLY_ONCE` 必填。可通过 `STREAMCRAFT_DEPLOYMENT_NAMESPACE` 指定稳定的部署命名空间 |
| `streamcraft.runtime-target.validation-interval` | `5000` | 运行目标健康检查间隔（毫秒） |
| `streamcraft.pipeline.snapshots.enabled` | `true` | 设置 `STREAMCRAFT_PIPELINE_SNAPSHOTS_ENABLED=false` 并重启 Service 可暂停新作业提交。已有作业的快照读取、指标查询和停止功能仍可使用。 |
| `streamcraft.pipeline.runtime.service-base-url` | `http://localhost:8080` | Flink 作业回访 Service 的基础 URL |
| `streamcraft.pipeline.runtime.parallelism` | `1` | 默认流水线并行度 |

### AI 工作台、Studio 草稿、部署与巡检

工作台、草稿生成、部署、巡检和模型访问默认均关闭。在 Service 环境中设置 `STREAMCRAFT_AI_ENABLED=true` 并重启 Service。以管理员身份登录后，打开 **AI 工作台**（`/ai`）。

- 选择「整个平台」可按已存储的状态统计流水线数量。要查询实时状态，选择「工作流 ID」或「工作流全名」，输入对应值后点击「查询状态」。重名时请使用 ID。
- 对照存储状态和带观测时间的 Flink 原始状态，查看任务数和运行时长。缺少 JobID 或查询失败时，实时状态显示为 `UNKNOWN`。指标缺失时会标注为「缺失」，实测值为零时显示 0。
- 点击「打开 Studio」，再从 Studio 点击「AI 工作台」即可重新查询同一条流水线。选择结果在同一登录会话中最多保留 30 分钟。

如需 AI 解读，还需设置 `STREAMCRAFT_AI_MODEL_ENABLED=true`、`STREAMCRAFT_AI_MODEL_BASE_URL`（兼容 OpenAI 的 HTTPS 基础地址，如 `https://model.example.org/v1`）和 `STREAMCRAFT_AI_MODEL_NAME`。通过服务端密钥管理机制注入 `STREAMCRAFT_AI_MODEL_API_KEY`。`STREAMCRAFT_AI_MODEL_TIMEOUT_MS` 默认为 `3000`，可设为 `100` 至 `10000` 毫秒。

只有查到明确的 Flink 实时状态时，状态查询才会请求解读。提示词中仅包含状态、可用指标数和指标总数，不含用户问题和流水线定义。模型只能选择预设的本地化提示。Service 最多同时处理两个模型请求，不排队，SDK 不重试。每次请求的输出上限为 48 个 token，响应大小限制为 16 KiB。模型不可用时，工作台仍会显示观测结果。

#### 审阅草稿

同时设置 `STREAMCRAFT_AI_ENABLED=true` 和 `STREAMCRAFT_AI_DRAFTS_ENABLED=true`，重启 Service。关闭模型访问时也可以使用以下示例。请在 Studio 属性面板中填写连接信息，切勿在指令中输入凭据。

1. 在未选择流水线的工作台或 Studio 空白画布上输入「Kafka JSON 订单，金额大于等于 100，匹配写入 MySQL，其余写入 Kafka」。检查过滤条件和两个分支的去向。从工作台进入时，请在同一浏览器会话中打开 Studio 草稿。
2. 使用本地 Core 预览五条模拟数据，再将草稿应用到画布。输入「把阈值从 100 改为 200」。如果有多个过滤节点，请先在 Studio 中选中目标节点。
3. 再次预览。只有金额 100 和 120 从 MySQL 转向 Kafka，99 仍进入 Kafka，200 和 360 仍进入 MySQL。预览需要本地 Core JAR，使用模拟输入并在本地收集输出，仅验证过滤条件和两个直连分支。预览不会连接实际数据源或写入目标系统，也不会验证其他算子或读取生产数据。
4. 在 Studio 中应用或撤销更改，这些操作只影响当前画布。补齐连接信息、检查起始偏移量并保存。启动时请选择一种方式，在 Studio 中点击「运行」，或按下文审核部署计划。

上述示例使用本地模板，不会请求模型。配置模型后，还可以尝试「订单流来自 Kafka JSON，金额至少 100 的进 MySQL，剩下的发回 Kafka」或「把这个过滤器的金额门槛调到 200」。Service 按原顺序向模型提供商发送识别出的中英文业务词和一个十进制阈值。这些信息可能透露业务规则。提示词中不含流水线定义、节点 ID、凭据、样例数据或未识别的词语。

草稿仅支持数值比较 `amount >= threshold`。阈值必须非负，整数部分最多九位，小数部分最多六位。过滤节点的匹配分支必须直连 MySQL，拒绝分支必须直连 Kafka。编辑时只能修改阈值。若指令含糊、模型不可用或模型回复与指令不符，请使用上述本地模板。

通过 `POST /api/ai/drafts` 提交指令，通过 `GET /api/ai/drafts/{conversationId}` 查看草稿，通过 `POST /api/ai/drafts/{conversationId}/preview` 预览样例。POST 请求需要 CSRF 令牌。草稿仅限创建它的管理员在当前登录会话中访问，随对话到期，最长保留 30 分钟。发生版本冲突后请重新生成。关闭草稿开关后无法生成和预览草稿，仍可手动使用 Studio。

#### 部署已保存的流水线

设置 `STREAMCRAFT_AI_ENABLED=true` 和 `STREAMCRAFT_AI_DEPLOYMENTS_ENABLED=true`，保持流水线快照开启并重启 Service。管理员可部署上面的 Kafka 订单流，或将不分页的 HTTP 来源直连 HTTP 输出。无需启用草稿生成或模型访问。

1. 在 Studio 或 AI 工作台中打开已保存流水线的「部署」，设置并行度并点击「审核计划」。支持首次启动。从头再次启动前，原目标上的 Flink 必须确认上一个 JobID 已进入 `FINISHED`、`CANCELED` 或 `FAILED` 状态。仅凭存储状态无法判断。
2. 核对保存版本、变更、运行目标、上次作业、输入起点和输出策略。「确认并部署」会启动新的生产作业，不恢复旧状态。输入可能重复或跳过，输出可能重复写入，停止作业无法撤销写入。计划变更或过期（五分钟）后请重新审核。
3. 两个入口均可查看「部署历史」。只有 Flink 对预期 JobID 返回 `RUNNING` 才能确认启动成功，请另行核实输出。超时或未收到回复时请勿重复提交。若显示「需人工核查」，点击「重新核对 JobID」仅查询原作业，不会启动新作业。

如需暂停新的部署确认，设置 `STREAMCRAFT_AI_DEPLOYMENTS_ENABLED=false` 并重启 Service。保持工作台开启可查看历史并重新核对 JobID。Service 会继续核查结果未明的提交。

#### 替换运行中的作业或恢复先前配置

按上文启用部署，使用单实例 Service、配套 Core 和 Flink 2.2.0。创建专用的持久化保存点目录，在 Service、JobManager 和 TaskManager 上按相同绝对路径挂载并授予读写权限。核对 Flink REST 的停止、查询保存点、作业详情和检查点权限。检查点存储仍需单独配置。在**首次审核部署前**设置 `STREAMCRAFT_REPLACEMENT_ENABLED=true` 和 `STREAMCRAFT_REPLACEMENT_DIRECTORY=file:///srv/streamcraft/savepoints`（按挂载位置调整），重启 Service。未核实稳定算子 ID 的旧作业无法原地升级。

1. 通过「部署」启动使用真实 Kafka JSON 输入的订单流。匹配记录写入 MySQL，拒绝记录以 JSON 写入 Kafka，交付策略为 `AT_LEAST_ONCE`。启动验证通过后，只修改 `amount >= 100` 中的数值并保存。保持所有 ID、连接、运行目标、并行度和其余配置不变。
2. 用同一管理员账号在 Studio 或 AI 工作台点击「审核计划」，核对新旧阈值、原 JobID、目标和输出策略。「确认停止并替换」将以 `drain=false` 请求创建保存点并停止原作业，处理会中断。只有保存点可读且原作业已进入 `FINISHED`，才会启动恢复。在「部署历史」查看请求 ID、保存点、原作业状态和新 JobID。必须同时确认新作业为 `RUNNING` 且实际恢复位置匹配，才能验证启动。请另行核对 Kafka 偏移量和两个输出端。写入可能重复，两个输出端不保证原子提交。
3. 结果不明确时，请保留原目标和保存点，在 Flink 核对记录的 JobID 和请求 ID，点击「重新核对 JobID」，避免手动重复提交。显示「需要恢复」时，点击「审核回滚」，核对从已记录保存点恢复的计划。若替代作业正在运行，回滚将创建新保存点。核对拟发布版本并单独确认后，原配置会保存为新版本。请重新加载 Studio 再编辑。回滚无法撤销任一输出端的已有写入。

如需关闭新的替换和回滚，设置 `STREAMCRAFT_REPLACEMENT_ENABLED=false` 并重启 Service。所有部署结果核实前，请保留数据库、凭据和保存点。

#### 定时只读巡检

设置 `STREAMCRAFT_AI_ENABLED=true` 和 `STREAMCRAFT_AI_INSPECTIONS_ENABLED=true`，重启 Service。仅支持单实例 Service。巡检无需启用模型，也无法提交、重启或停止 Flink 作业。

1. 管理员在 AI 工作台打开「定时巡检」。选择整个平台可统计已存储的作业状态，选择单条流水线可实时查询 Flink。支持每小时、每天或周一至周五执行。例如，使用默认时区 `Asia/Shanghai`，设为每天 09:00 执行。
2. 点击「预览计划」，核对范围、时区和接下来三次执行时间，五分钟内在同一会话中点击「确认创建计划」。新预览会替换旧预览。夏令时切换时，跳过不存在的本地时间，重复出现的时间仅在首次出现时执行一次。
3. 对启用的计划可点击「立即巡检」，或打开「巡检报告」查看最近 100 条记录。仅创建者可管理计划和查看报告。Service 在采集数据和发布结果前都会重新核查权限。失败数仅统计有观测数据的作业，无数据时显示未知。模型不可用时仍保留观测结果。

停机后恢复时，Quartz 对每个计划每轮最多处理 128 个错过的时间点，只补查最近一次，更早的记录标为已跳过。如果数据库长时间不可写，恢复写入后仍有巡检一直显示为运行中，请保持巡检开启并重启单实例 Service，让该计划可以继续执行。重启时尚未完成的巡检标为 `INTERRUPTED`。点击「暂停」可暂停单个计划，点击「恢复」后从下一个计划时间开始。如需关闭所有新巡检，设置 `STREAMCRAFT_AI_INSPECTIONS_ENABLED=false` 并重启 Service。保持工作台开启即可查看历史。如希望重新启用时不补查，请先暂停各个计划。

### 切换 MySQL

```bash
export STREAMCRAFT_DATASOURCE_TYPE=mysql
export STREAMCRAFT_DATASOURCE_URL='jdbc:mysql://localhost:3306/streamcraft?useUnicode=true&characterEncoding=utf8&serverTimezone=UTC'
export SPRING_DATASOURCE_USERNAME=streamcraft
export SPRING_DATASOURCE_PASSWORD=streamcraft
bin/start-service.sh
```

### 升级与回滚

**升级前请备份数据库和凭据密钥。** 可编辑的最新定义仍以明文保存，可能包含敏感信息。请限制对数据库、备份和编辑器响应的访问。

Flyway V6 新增 `pipelines.edit_revision` 和加密历史版本表 `pipeline_revisions`。V7 新增 `pipeline_executions`，记录新作业与提交版本、运行目标的绑定关系。V8 新增 `deployments` 和 `deployment_events`，用于恢复提交状态和查看历史。V9 新增 `inspection_schedules` 和 `inspection_runs`，保存巡检计划与报告。V10 在部署记录中保存保存点请求 ID、恢复位置、原作业状态和继续核查的阶段。已有的 Kafka 运行锁继续生效。升级前已提交的作业标为版本未核实。删除流水线后仍保留版本和执行历史。

回滚前请按上面的配置暂停巡检和新作业提交。保留兼容的 Service，直到提交中的请求和作业全部结束，且活动绑定已解除。请保留 V6 至 V10 的数据、运行锁、原运行目标配置和密钥。恢复升级前的数据库会丢失之后的修改。确认 Service 和 Core 版本兼容后再恢复提交。

## 部署包结构

```text
streamcraft-<version>-bin/
  bin/            start/stop/status 脚本（sh 与 bat）及 streamcraft-env.sh
  conf/           application.properties
  libs/           streamcraft-service-<version>.jar 及依赖
  flink-libs/     streamcraft-core.jar
  logs/           运行日志
  data/           数据库文件
  docs/           README.md / README_CN.md
```

## 主要页面

| 路径 | 页面 |
|---|---|
| `/login` | 登录 |
| `/main` | 概览 |
| `/ai` | AI 工作台、Studio 草稿、部署与巡检（启用后仅管理员可访问） |
| `/pipelines` | 流水线列表 |
| `/pipelines/{id}/monitor` | 流水线监控详情 |
| `/studio` | 新建流水线 |
| `/studio/{id}` | 编辑流水线 |
| `/runtime-target` | Flink 运行目标 |
| `/settings` | 账号设置 |

## 主要 API

| 方法 | 路径 | 用途 |
|---|---|---|
| `POST` | `/api/pipelines` | 保存流水线 |
| `GET` | `/api/pipelines` | 流水线列表 |
| `GET` | `/api/pipelines/{id}` | 流水线详情 |
| `GET` | `/api/pipelines/{id}/versions` | 查询可编辑版本、上次受理版本和已核实的运行版本 |
| `GET` | `/api/pipelines/{id}/monitor-graph` | 查询提交时的拓扑图，省略算子配置和样本 |
| `GET` | `/api/pipelines/{id}/definition` | 已授权用户读取可编辑的 DSL |
| `POST` | `/api/pipelines/preview` | 预览流水线 |
| `POST` | `/api/pipelines/{id}/run` | 运行流水线 |
| `POST` | `/api/pipelines/{id}/stop` | 请求异步停止流水线 |
| `DELETE` | `/api/pipelines/{id}` | 删除流水线 |
| `GET` | `/api/pipelines/{id}/metrics` | 查询 Flink 指标 |
| `GET` | `/api/pipelines/monitor` | 全局任务监控数据 |
| `GET` | `/api/overview` | 概览统计 |
| `POST` | `/api/ai/status-queries` | 查询平台或流水线状态（仅管理员，需 CSRF 令牌） |
| `GET` | `/api/ai/sessions/{id}` | 恢复当前管理员的查询范围 |
| `GET` | `/api/ai/health` | 查看模型配置状态或上次调用结果，不访问模型服务（仅管理员） |
| `GET` | `/api/runtime-target` | 查询 Flink 目标 |
| `POST` | `/api/runtime-target/standalone/test` | 测试 Flink 连接，仅校验当前输入 |
| `PUT` | `/api/runtime-target/standalone` | 保存 Flink 目标 |
| `POST` | `/api/settings/password` | 修改管理员密码 |

### 保存和运行指定版本

- 新建时省略 `id` 和 `baseRevision`。新流水线从版本 1 开始，V6 之前的流水线升级后从版本 0 开始。每次保存都会递增版本号。
- 读取 `GET /api/pipelines/{id}` 或保存 `POST /api/pipelines` 后，请将响应头 `X-Pipeline-Revision` 中的十进制版本号与对应文档一同保留。保存和运行时均通过 JSON 数字字段 `baseRevision` 传回版本号。先保存再运行时使用保存响应中的新版本号。收到 HTTP 409 后，请保留本地修改，对照最新定义核实后再重试。旧客户端可省略该字段，此时保存可能覆盖并发修改，运行时会锁定提交时通过校验的已保存版本。
- `/versions` 返回可编辑版本 `editableRevision` 和上次受理版本 `acceptedRevision`。仅当 `runningVerified` 为 true 时，`runningRevision` 才是已核实的运行版本。Service 会核对原运行目标、Flink JobID 和原始 `RUNNING` 状态。未知版本字段可能省略。请按 `jobId` 匹配 `/monitor-graph` 和 `/metrics`，版本未知或作业 ID 不一致时隐藏拓扑图。
- Core 通过 `GET /api/pipelines/{id}/definition?deploymentId={uuid}` 读取锁定的 DSL，请求头中须携带内部令牌。请为 `STREAMCRAFT_INTERNAL_TOKEN` 设置私有值。UUID 仅用于选择快照，本身不授予访问权限。存在活动绑定时内部读取必须携带该参数。引用在五分钟后过期，提前解除绑定时立即失效。后续保存不会改变已提交作业的拓扑图和指标映射。

### 停止与重试

- 调用 `/stop` 后，若 `lastRunStatus` 仍为 `RUNNING`，请通过 `GET /api/pipelines/{id}` 刷新状态。确认作业结束后再删除或重跑。Flink 的 `FINISHED` 和 `CANCELED` 均显示为 `STOPPED`。
- 提交超时、中断或返回的 JobID 不匹配时，活动绑定可能继续阻止重跑和删除。请在原运行目标上核实记录的 JobID。Service 需要确认该作业已进入 `CANCELED`、`FINISHED` 或 `FAILED` 状态。HTTP 404、查询失败或快照读取期限届满均不会解除绑定。Kafka `EXACTLY_ONCE` 运行锁也遵循此规则。若 Kafka 提交结果不明，请从提交开始至少等待两分钟再重试。
- 请先处理完活动作业，再保存运行目标设置或轮换凭据。即使地址相同，重新保存也会生成新的连接版本。目标变更后，Service 会阻止读取原作业快照和通过新连接取消原作业，相关指标也不可用。若无法核实原连接或作业状态，请联系集群运维人员，按记录的 JobID 在原集群上核查处理，并保留执行记录和运行锁。

## 许可证

[Apache License 2.0](LICENSE)

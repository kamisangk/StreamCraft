# AI P0 可行性验证

本目录只做一次性验证。默认使用合成数据、本机 HTTP 服务和 Flink MiniCluster。请在无生产凭据和外部作业配置的 Linux 测试环境运行。首次构建需要 Maven 仓库可用。

## 复现基线和探针

当前 Service 已引入 `langchain4j-open-ai:1.25.1`，探针复用该版本，版本冲突时退出。当前的两棵依赖树应相同。要复现 P0 引入依赖前后的差异，请使用尚未引入 LangChain4j 的历史源码，脚本只在临时副本中追加依赖。

从仓库根目录运行 Bash，准备 Git、Python 3、GNU tar、coreutils、JDK 17 和 Maven 3.9.11。将 `JAVA_HOME` 指向完整 JDK，将 Maven 加入 PATH。下面只克隆 Git 历史和标签，再从当前工作区复制构建输入，包括未提交和未跟踪的源码。保留 `.mvn` 让 Git 版本扩展生效。

~~~bash
set -euo pipefail
umask 077
export PATH="$JAVA_HOME/bin:$PATH"
java -version
javac -version
mvn -version
git describe --tags --always
git status --short
lab=$(mktemp -d)
echo "$lab"
git clone --quiet --no-checkout --no-hardlinks . "$lab/src"
tar --exclude=target -cf - .mvn pom.xml LICENSE CHANGELOG.md README*.md core/pom.xml core/src \
  service/pom.xml service/src streamcraft-dist/pom.xml streamcraft-dist/src tools/ai-p0 \
  | tar -xf - -C "$lab/src"
cd "$lab/src"
export TMPDIR="$lab"
repo="-Dmaven.repo.local=$lab/repo"
build_summary() {
  mvn -B -ntp "$repo" clean package 2>&1 | grep -E '^\[(INFO|WARNING)\] (Tests run: [0-9]+, Failures: [0-9]+, Errors: [0-9]+, Skipped: [0-9]+|BUILD (SUCCESS|FAILURE))$'
}
build_summary | tee "$lab/baseline.log"
mkdir "$lab/bin"
tar -xzf streamcraft-dist/target/*.tar.gz --strip-components=1 -C "$lab/bin"
python3 tools/ai-p0/baseline/run.py "$lab/bin" | tee "$lab/lifecycle.log"
bash tools/ai-p0/model/run.sh "$PWD" "$repo" 2>&1 | grep -E '^(Probe workspace |PASS loopback )' | tee "$lab/model.log"
probe=$(awk '/^Probe workspace / {print $3}' "$lab/model.log")
diff -u "$probe/baseline.tree" "$probe/candidate.tree" || test "$?" = 1
bash tools/ai-p0/flink/run.sh core/target/streamcraft-core.jar | tee "$lab/flink.log"
~~~

要比较完整候选发行包，在同一终端用独立副本复用探针生成的 Service POM。原仓库和基线副本均保持不变。

~~~bash
mkdir "$lab/candidate"
tar --exclude=target -cf - . | tar -xf - -C "$lab/candidate"
cp "$probe/service/pom.xml" "$lab/candidate/service/pom.xml"
(cd "$lab/candidate" && build_summary) | tee "$lab/candidate.log"
mkdir "$lab/candidate-bin"
tar -xzf "$lab/candidate"/streamcraft-dist/target/*.tar.gz --strip-components=1 -C "$lab/candidate-bin"
python3 tools/ai-p0/baseline/run.py "$lab/candidate-bin" | tee "$lab/candidate-lifecycle.log"
~~~

查看 `streamcraft-dist/target` 下的发行包和各模块 `target/surefire-reports`。模型脚本另建临时目录，仅给 Service 加入 LangChain4j OpenAI 1.25.1，使用打包的 JAR 和 libs 运行独立 Spring 上下文。该目录不带 Git 版本扩展。Flink 脚本使用基线 Core 包，退出时清理本地作业目录。核对证据后可删除本次 `$lab`。

## 实测范围

- 基线和候选均使用 v0.3.3 加工作区变更，成功生成 tar.gz 和 zip。两次构建各有 682 项 Core 测试，跳过 3 项，涉及 HDFS 和 Kafka。Service 各有 507 项，无跳过。均无失败或错误。候选包包含 5 个 LangChain4j JAR。基线和候选均通过本机生命周期测试。
- 关闭 AI 时，生命周期脚本在私有临时 SQLite 库中正常登录并提交 CSRF 令牌。保存 HTTP_SOURCE → HTTP_SINK，预览返回样本且无写入。运行后读取详情和指标，Flink 确认同一作业先 RUNNING，停止后 CANCELED。预览依赖源节点的 sampleData，缺失时返回 400。Core 远程提交要求检查点存储 URI，缺失时运行接口返回 500。脚本使用本机临时文件 URI，退出时删除数据库和含初始密码的日志。
- 候选 Service 在 Boot 3.3.5 下保留 Jackson 2.17.2、SLF4J 2.0.16 和 Logback 1.5.11。4 项打包与配置测试通过。关闭模型时，临时 SQLite 实例的 `/login` 返回 200。
- 6 项本机 HTTP 验证通过。中文请求只允许读取模拟 orders 状态，再按严格 JSON Schema 返回指定计划。拒绝写操作、越权读取、残缺 JSON、额外字段。延迟响应触发 400 ms 超时，无重试。固定计划仅验证协议，无法说明模型规划准确率。
- Flink 2.2.0 本机验证了带鉴权和 deploymentId 的定义请求、指定 JobID、原始状态和停止时生成保存点。探针直接调用 Flink API，用新 JobID 恢复相同的空输入图，并核对恢复路径。产品尚无恢复参数，跨版本状态兼容、记录连续性和外部集群仍待验证。

## 可选的真实模型测试

尚未访问真实模型。仅在获授权的测试环境里，通过密钥管理工具注入 `P0_BASE_URL`（兼容 OpenAI 的 HTTPS API 根地址，含版本路径）、`P0_MODEL` 和 `P0_API_KEY`。沿用上面的 `probe` 变量，关闭命令跟踪和 HTTP 调试日志，不在命令行或报告中写入密钥。仅记录提供方、模型版本和通过或失败类别。

~~~bash
set +x
java -cp "$probe/service/target/probe:$probe/service/target/*:$probe/service/target/libs/*" p0.ModelProbe --live
~~~

## 后续决策

| 任务 | 建议与条件 |
| --- | --- |
| 01 控制台 | 可先做授权只读查询和离线回退。模型入口等真实端点通过。 |
| 02 Studio | 等 01、03 版本接口和真实模型通过，再验证草案、冲突与预览。 |
| 03 版本 | 可先做不可变快照。需验证后续保存不会改变已提交的定义。 |
| 04 部署 | 等 02、03 和目标集群验证。仅考虑首次或已确认终态的发布，需人工确认和重启对账。 |
| 05 运行中更新 | 暂缓。需在目标集群验证状态兼容、持久保存点恢复、偏移量、重复数据和回滚。 |
| 06 巡检 | 01 后可做只读事实报告。缺少遥测时标记未知，模型摘要单独启用。 |

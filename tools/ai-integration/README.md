# StreamCraft AI 工作台本机验收

这套环境使用现有 Service、Core 和单机 Flink。所有服务只监听本机。请仅使用可清理的测试数据。在仓库根目录运行以下命令。本文中的 `temp/test` 由本次部署准备，Git 不跟踪安装包、环境文件、凭据和运行数据。

## 登录和体验

在 Bash 中检查当前服务，已运行时无需再次启动。本机 Python 依赖安装在系统解释器对应的环境中。

~~~bash
source temp/test/env
/usr/bin/python3 -B tools/ai-integration/lab.py status
~~~

1. 打开输出中的 Service 地址，访问 `/login`。用 `temp/test/lab/credentials.json` 中的管理员账号登录，打开 `/settings#settings-ai-panel`。首次安装默认关闭所有 AI 能力。通过设置启用助手和所需功能后刷新导航，再进入 `/ai`。每次启动会重新分配端口，最新地址保存在 `temp/test/lab/urls.json`。
2. 工作流 ID 留空，输入「Kafka JSON 订单，金额大于等于 100，匹配写入 MySQL，其余写入 Kafka」。生成草稿，进入 Studio，检查后应用到画布。
3. 输入「把阈值从 100 改为 200」并预览。样本 99、100、120、200、360 中，只有 100 和 120 从 MySQL 改投 Kafka。应用后可以撤销。草稿只在当前登录会话内有效，最长保留 30 分钟。
4. 手动发布前，在画布中补齐自己的测试连接配置并检查起始位置。不要在指令中输入凭据。保存后核对版本、目标和并行度，再确认部署。审核计划 5 分钟过期。仅当目标返回正确 JobID 和原始 `RUNNING` 时才核实启动。

页面通过 CDN 加载 Tailwind 和 Lucide，阻断脚本会影响布局。登录文件权限为 600，实验目录为 700。SQLite 数据库、日志、连接配置、保存点和检查点均应留在私有目录。

## 恢复已安装的环境

本机目录为 `/data/dev/StreamCraft/temp/test`。运行环境使用 Linux、JDK 17、Flink 2.2.0、Kafka 3.9.1 和 MySQL 8.4。验证脚本依赖 Python 的 confluent-kafka、pymysql 和 cryptography，需开启断言。重新构建时可用 Maven 3.9.11 执行 `mvn -B -ntp clean package`，将受信任的解包目录链接到 `temp/test/dist`，确保其中包含 `libs/` 和 `flink-libs/streamcraft-core.jar`。

仅在实验环境已停止时执行以下命令。启动器会设置本机 Flink 目标，复用实验数据库和登录凭据。

~~~bash
source temp/test/env
"$D/bin/start-dependencies.sh"
/usr/bin/python3 -B tools/ai-integration/lab.py start
~~~

依赖脚本检查本机 systemd 用户服务，并可按本机配置重建缺失的临时服务。本轮验证了已运行分支，尚未演练机器重启。`$D/bin/restart-kafka.sh` 和 `restart-mysql.sh` 仅能重启现有服务。部署、替换或回查期间不要重启依赖。`lab.py status` 只检查模型模拟器、Flink 和 Service。

## 两种模式的发布演练

默认启动方式提供本机模型模拟器。启动器不写入 AI 设置。仅在独立验收环境运行 verify.py，它会通过管理员接口启用工作台、草稿、部署、巡检并根据演练模式配置本机模型或清除测试密钥。`fixture.py` 对请求返回固定结果，不执行模型推理，也不向外部发送数据。可以尝试模板之外的「订单流来自 Kafka JSON，金额至少 100 的进 MySQL，剩下的发回 Kafka」。模拟器还提供非法响应，用于验证生成失败时旧草稿保持不变。

以下命令会自动确认**本地测试部署**，请仅在这套独立环境中执行。先确认没有其他作业在用集群。连接参数由 `mysql.env` 提供，变量说明见 [P5 探针](../ai-p5/README.md)。请勿输出这些变量。

~~~bash
source temp/test/env
source "$D/mysql.env"
/usr/bin/python3 -B tools/ai-integration/verify.py "$D/lab"
~~~

切换模式前确认测试已经结束。`stop` 会终止 MiniCluster 的全部作业并删除地址文件，保留数据库及保存点。关闭模型后仍可用模板和实时数据。

~~~bash
/usr/bin/python3 -B tools/ai-integration/lab.py stop
/usr/bin/python3 -B tools/ai-integration/lab.py start --model-disabled
/usr/bin/python3 -B tools/ai-integration/verify.py "$D/lab" --model-disabled
~~~

成功后应看到 `PASS`。v3 启动、v4 替换和 v5 回滚的已提交输入偏移依次为 3、6、9，累计 MySQL 4 条，Kafka 5 条。巡检读取正在运行的作业，同一请求只产生一份报告。正常退出后作业已停止，临时表和主题已删除，历史记录保留。请勿直接重新运行这些历史流水线。异常中断后先核查原 JobID、保存点和输出，再处理遗留资源。需要恢复默认模式时重新执行 `stop` 和不带参数的 `start`。

## 监控复查

查看 [P7 运行状态与监控验收清单](P7-monitoring.md)，对照原目标失联、异步取消和指标缺失时的现象。实验环境保留的历史运行记录不能证明当前作业仍在运行。

## 灰度与回退

正式 Service 的 AI 开关默认关闭。按 [中文配置说明](../../README_CN.md) 分阶段启用，实验启动器的参数仅供本地演练。

1. 备份数据库和密钥。保持 AI 关闭，验证手动保存、预览、运行、监控和停止。先向管理员开放只读工作台，核查证据来源、时间及未知状态。
2. 开启草稿，验证会话隔离、过期请求和预览无写入。接入真实模型前使用获授权的 HTTPS 测试端点，单独验证中文输入、结构化输出、只读调用、超时及非法回复。密钥只放在服务端。
3. 先在测试目标验证人工确认、版本绑定、幂等重试及回查。要支持运行中替换，首次受管部署前就要启用替换并验证共享保存点目录。确认旧作业 FINISHED、新作业从指定保存点恢复、两个输出端的计数及偏移正确，再评估小范围发布。切换会中断处理，两个输出独立提交，故障时可能重放。
4. 单实例巡检可单独开放。核对未来三次触发时间、重复请求、暂停及模型不可用时的事实报告。

出现异常时先暂停相关计划，在 AI 设置中关闭受影响的新操作入口并保存。保留工作台用于核查历史及原 JobID。关闭开关不会取消 Flink 作业。结果不明时不要重复提交，遇到 `NEEDS_REVIEW` 或 `RECOVERY_REQUIRED` 应人工核查。回滚需重新审核并发布为新版本，已写出的数据不会撤销。确认所有在途操作已妥善处理且 Service 和 Core 兼容后，才能回退程序。保留迁移数据、运行锁、快照、原目标、凭据及保存点。

## P7 独立演示流

仅在没有其他运行作业的本机专用测试实例执行。使用上面的实验环境变量和 lab.py 启动该实例后，可在前台启动持续输入。脚本创建随机前缀的两个 Kafka 主题和一张 MySQL 测试表，保存并手动提交一个并行度为 1 的演示任务。每批 3 个编号订单，金额 75 的订单投到 Kafka，150 和 225 投到 MySQL。每批读取真实输出做核对，默认在核对完成后等待 5 秒再发下一批。

~~~bash
source temp/test/env
source "$D/mysql.env"
/usr/bin/python3 -B tools/ai-integration/stream_demo.py start "$D/lab"
~~~

查看脚本打印的任务编号和监控页面。按 Ctrl+C 只结束数据生产和核对，Flink 作业继续运行。服务重启或提交结果不确定时不要重新提交。先对照实验目录的 stream-demo.json 检查目标、JobID 和资源前缀。保留演示时不要清理资源。

仅重启 Service 或生产进程后，如果原作业仍然运行，在原目录用同一组环境变量执行下列命令恢复送数。脚本检查回执、目标、JobID、两路 Kafka 偏移和 MySQL 数量。中断时存在未对齐批次则停止，需先人工核查。该命令不会创建作业。

~~~bash
/usr/bin/python3 -B tools/ai-integration/stream_demo.py resume "$D/lab"
~~~

清理时先结束生产进程，在该实例的任务管理中停止相应任务并确认终态。保持 Flink 可用，执行下列命令仅清理该次运行回执所列的两个主题和表。历史任务会保留。若创建中断且回执缺少 JobID，需先核查部署记录和实际资源，禁止盲目清理。

~~~bash
/usr/bin/python3 -B tools/ai-integration/stream_demo.py cleanup "$D/lab"
~~~

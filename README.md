# OpsPilot

OpsPilot 面向异构微服务的只读故障诊断。CLI 支持消息积压、HireHub 投递通知追踪和 HTTP 健康端点诊断。

[首次接入 HTTP 目标](docs/first-http-target.md) · [实施路线图与 v1.0 验收目标](docs/implementation-roadmap.md) · [v0.1 发布前验收记录](docs/v0.1-release-acceptance.md)

在仓库根目录使用 Python 3.10 或更高版本运行以下命令（Windows PowerShell）。

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"
.\.venv\Scripts\python.exe -m opspilot
.\.venv\Scripts\python.exe -m pytest
```

启动成功时输出 `OpsPilot is ready.`。安装依赖后，启动和测试均可离线运行。

## 按故障描述选择诊断流程

`diagnose-auto` 根据描述中的中英文症状词，在 HTTP 健康检查和 RabbitMQ 队列诊断之间选择一个已配置的流程。HTTP 流程使用配置的服务和依赖端点，队列流程使用指定的 Management API 和虚拟主机。命令只调用选中的流程，并在报告的 `routing` 记录流程名称和匹配词。业务追踪可以用精确 ID 选择对应的流程。

同一目标的 HTTP 端点和 RabbitMQ 队列存在已知关联时，可显式选择 `--workflow investigation`。它从 HTTP 开始，按观测和预算读取后续来源，并在报告中记录每步依据。[多步调查用法与隔离演示](docs/v0.4-investigation.md)

多步调查在第一次读取前就会分配任务 ID。用 `task` 查看进度，`resume` 续跑原任务，`recheck` 按原计划重新采集并保存新报告。[任务恢复与复查](docs/v0.5-investigation-recovery.md)

模型辅助选路默认关闭。用 `evaluate-routing` 对比规则和模型，只有通过评测的模型才能通过 `--model-routing` 显式启用。[模型选路评测与结果](docs/v0.6-model-routing.md)

把常用目标保存为 UTF-8 的 `target.json`。可以按需配置 `health`、`rabbitmq`、`hirehub`、`voting` 和 `order`。`health` 使用 HTTP 健康配置字段，`rabbitmq` 需要管理地址与队列名，虚拟主机默认为 `/`，超时默认为 5 秒。RabbitMQ 和 MySQL 凭据通过环境变量提供。

```json
{
  "health": {
    "service_url": "http://127.0.0.1:8080/health",
    "dependency_urls": ["http://127.0.0.1:8081/health"]
  },
  "rabbitmq": {
    "management_url": "http://127.0.0.1:15672",
    "queue": "orders",
    "vhost": "/"
  }
}
```

```powershell
.\.venv\Scripts\python.exe -m opspilot diagnose-auto --config .\target.json "RabbitMQ 队列积压"
```

可在 `rabbitmq` 段添加 `consumer_health_url`，并通过 `processing_url` 或 `processing_record` 配置一个处理记录来源。观察到待投递或待确认消息时，队列流程会检查已配置的消费者端点，并按队列和虚拟主机读取最新处理记录。`processing_record` 的相对路径以目标配置文件所在目录为基准。

配置了处理记录来源后，可以通过 `--message-id` 指定一条消息。OpsPilot 会选择队列流程，按队列、虚拟主机和消息 ID 精确查询。即使队列为空或指标不可用，也会尝试读取该消息的处理记录。报告会记录所请求的 ID 及选择依据。

```powershell
.\.venv\Scripts\python.exe -m opspilot diagnose-auto --config .\target.json --message-id "msg-101" "这条消息处理了吗？"
```

追踪 HireHub 投递时，可以在目标配置的 `hirehub.snapshot` 指定本地快照。`--delivery-id` 选择快照追踪流程。相对路径以配置文件所在目录为基准。若把以下配置保存到仓库根目录，就可以使用随仓库提供的样本。

```json
{
  "hirehub": {
    "snapshot": "examples/hirehub-notification-snapshot.json"
  }
}
```

```powershell
.\.venv\Scripts\python.exe -m opspilot diagnose-auto --config .\target.json --delivery-id 1001 "投递成功后没收到通知"
```

追踪 Docker Example Voting App 时，在同一份配置里用 `voting.snapshot` 指定采集到的快照。路径相对于配置文件所在目录，`--voter-id` 按原值指定投票人并选择业务追踪流程。加上 `--plan` 可以先预览该流程的检查。 [采集方法](docs/independent-service-acceptance.md#回放投票快照)

```json
{"voting": {"snapshot": "pending.json"}}
```

```powershell
.\.venv\Scripts\python.exe -m opspilot diagnose-auto --config .\target.json --voter-id 4a1c09a9dbcf77a "投票是否已处理？"
```

订单履约可以用 `--order-id` 追踪。目标配置的 `order` 段提供订单、库存和发货的只读 SQLite 来源，`--plan` 会列出三个检查点及地址。[订单履约示例和验收](docs/v0.3-order-fulfillment.md)

临时排查也可以直接提供连接选项。

```powershell
.\.venv\Scripts\python.exe -m opspilot diagnose-auto --health-config .\health.json --management-url http://127.0.0.1:15672 --queue "orders" "RabbitMQ 队列积压"
```

可以在同一份配置下用 `--workflow http_health` 或 `--workflow queue` 指定流程。普通诊断的描述同时命中两类症状或没有命中时，`--check-consumer-health` 可选定队列流程，`--check-dependencies` 或 `--check-service-log` 可选定 HTTP 流程。计划和保存的报告会记录用于选定流程的参数。描述只命中另一流程、复查选项互相冲突或所选流程缺少配置时，命令会提示调整。

```powershell
.\.venv\Scripts\python.exe -m opspilot diagnose-auto --config .\target.json --workflow queue "接口返回 503，队列也有积压"
```

配置 `rabbitmq.consumer_health_url` 后，可以用下面的命令复查消费者。

```powershell
.\.venv\Scripts\python.exe -m opspilot diagnose-auto --config .\target.json --check-consumer-health "复查消费者健康检查和队列积压"
```

使用 `--plan` 可预览选中的流程、查询范围和检查条件。查询范围包含主服务 URL、RabbitMQ 队列地址或快照来源。预览根据本地配置生成 JSON，网络请求和快照读取在执行诊断时进行。

```powershell
.\.venv\Scripts\python.exe -m opspilot diagnose-auto --config .\target.json --plan "RabbitMQ 队列积压"
```

正式诊断会把计划中的目标范围和检查写入报告的 `planned_scope` 与 `planned_checks`。HTTP 和队列流程的计划会列出每项检查配置的 `sources`。用 `report TASK_ID --format markdown` 回看时，可以按来源对照配置次数和实际调用次数。实际调用即使超时或返回不可用，也计入记录，具体结果见 `tool_calls`。

HTTP 和 RabbitMQ 诊断会在 `skipped_checks` 中列出因触发条件未满足而跳过的已配置检查，Markdown 会显示对应的 `Skipped checks` 小节。例如，队列没有观测到待投递或待确认消息时，按队列活动触发的检查会记为跳过。队列数据缺失或超时的细节仍保留在队列证据里。

### 本地故障与恢复演示

在仓库根目录运行以下命令，演示会启动一个只监听本机的模拟服务，先生成故障报告，再切换到恢复状态生成复查报告。

```powershell
.\.venv\Scripts\python.exe examples/auto_diagnosis_demo.py
```

每次运行都会在 `.opspilot/demo/` 下创建一个独立目录，保存一个含 4 份报告的 SQLite 数据库和两份 Markdown 对比。打开 `health-comparison.md` 可以看到主服务和依赖都从 503 恢复到 204，日志错误从 1 条降到 0 条，整体诊断从 `undetermined` 变为 `no_failure_observed`。演示在故障和恢复阶段分别生成一份日志快照，恢复时主动复查依赖和日志，无需等待故障日志退出五分钟统计窗口。

打开 `queue-comparison.md` 可以看到待投递消息从 3 降到 0，以及清空后主动复查到消费者端点从 503 恢复到 204。若需回看单份报告，将演示输出的数据库路径传给 `opspilot --db PATH reports`。

## HTTP 健康诊断

将服务和可选依赖的健康检查 URL 提供给 `diagnose-http`。默认在服务端点异常或健康状态未知时检查已配置的依赖。

```powershell
.\.venv\Scripts\python.exe -m opspilot diagnose-http --service-url http://127.0.0.1:8080/health --dependency-url http://127.0.0.1:8081/health "服务健康检查失败，依赖能访问吗？"
```

请配置以 HTTP 状态码表达健康的端点。命令通过 GET 读取端点的原始响应，`2xx` 记为 `healthy`，`5xx` 记为 `unhealthy`，其余状态、超时和连接失败记为 `unknown`。报告记录端点、观察时间、状态码和调用耗时。服务异常时，依赖结果可缩小核查范围，诊断状态为 `undetermined`。报告保存后可按任务 ID 回看。

运行 `python -m pytest tests/test_http_health.py -q` 可用自动启停的本地 HTTP 服务复跑这条诊断流程。

主服务或依赖端点返回 `5xx` 时，报告会建议查看该端点在观测时间附近的请求日志和错误日志。Markdown 报告会在建议旁标明端点 URL，便于区分多个依赖。

在 HTTP 健康配置中添加 `"service_log_path": "service.jsonl"`，可在主服务返回 `5xx` 时自动统计本地日志。相对路径以配置文件所在目录为基准。`diagnose-auto` 的 `health` 段也支持此字段。

日志输入为 UTF-8 JSON Lines。每行提供带时区的 ISO 8601 `timestamp` 和 `level`，例如 `{"timestamp":"2026-11-21T03:00:00Z","level":"ERROR"}`。OpsPilot 统计健康观测时间前五分钟内的 `ERROR`、`CRITICAL` 和 `FATAL` 条目。报告记录来源、时间窗口和条数。文件缺失、格式无效或超过 1 MiB 时，日志证据记为不可用，后续依赖检查继续。

复查时可加上 `--check-service-log`。只要配置了日志路径，HTTP 流程就会采集日志，包括服务已恢复的情况。服务健康时，窗口内仍有错误会触发已配置的依赖检查，整体诊断状态为 `undetermined`。如果日志不可用，报告同样记为 `undetermined`，并注明读取失败原因。两个诊断入口都支持此选项。

```powershell
.\.venv\Scripts\python.exe -m opspilot diagnose-http --config .\health.json --check-service-log "复查恢复后的日志"
```

依赖是 Redis 时，可指定一个允许直接执行 `PING` 的 `redis://HOST[:PORT]` 端点。收到 `PONG` 时记录 Redis 端点可响应。超时、认证拒绝和异常响应记为 `unknown`。 [Redis PING 文档](https://redis.io/docs/latest/commands/ping/)

```powershell
.\.venv\Scripts\python.exe -m opspilot diagnose-http --service-url http://127.0.0.1:8080/health --redis-dependency-url redis://127.0.0.1:6379 "服务健康检查失败，Redis 能响应吗？"
```

依赖是 MySQL 时，安装 `.[hirehub]` 可选依赖，并通过 `OPSPILOT_MYSQL_USER` 和 `OPSPILOT_MYSQL_PASSWORD` 提供只读账号。`--mysql-dependency-url` 接收 `mysql://HOST[:PORT]`，对端点执行 `SELECT 1` 核实连接和查询响应。

```powershell
.\.venv\Scripts\python.exe -m opspilot diagnose-http --service-url http://127.0.0.1:8080/health --mysql-dependency-url mysql://127.0.0.1:3306 "服务异常，MySQL 能响应吗？"
```

三种依赖参数可以同时使用，也可以分别重复传入。依赖按 HTTP、Redis、MySQL 的顺序检查，组内按传入顺序执行。每个端点分别使用 `--timeout`，报告按调用顺序保存各自的来源、结果和耗时。

### 复用本地配置

将端点和超时保存到 UTF-8 JSON 文件，例如 `health.json`。`service_url` 必填，三个依赖数组默认为空，`timeout_seconds` 默认为 5。使用 `--config` 时，服务、依赖和超时均从文件读取。

```json
{
  "service_url": "http://127.0.0.1:8080/health",
  "dependency_urls": ["http://127.0.0.1:8081/health"],
  "redis_dependency_urls": ["redis://127.0.0.1:6379"],
  "mysql_dependency_urls": ["mysql://127.0.0.1:3306"],
  "timeout_seconds": 2
}
```

```powershell
.\.venv\Scripts\python.exe -m opspilot diagnose-http --config .\health.json --check-dependencies "复查服务和依赖"
```

`--check-dependencies` 至少需要配置一个 HTTP、Redis 或 MySQL 依赖端点。既可通过配置文件指定，也可直接传入 URL。启用后，即使主服务健康，也会检查所有已配置的依赖。任一已检查的依赖异常或状态未知时，报告的诊断状态为 `undetermined`。

`diagnose-auto` 选中 HTTP 健康流程时，也支持 `--check-dependencies`。可与 `--check-service-log` 一起使用。加上 `--plan` 即可预览，依赖检查会标记为 `always`。缺少依赖端点时，预览和执行都会在访问主服务前提示补充配置。

```powershell
.\.venv\Scripts\python.exe -m opspilot diagnose-auto --config .\target.json --workflow http_health --check-dependencies --check-service-log "复查 HTTP 服务、依赖和日志"
```

### 对比复查报告

用 `compare-http-latest --service-url` 比较同一 SQLite 数据库中该主服务最近保存的两份报告。较早的一份是基准，最新的一份是复查。URL 必须与报告中记录的主服务 URL 完全一致。

```powershell
.\.venv\Scripts\python.exe -m opspilot compare-http-latest --service-url http://127.0.0.1:8080/health --format markdown
```

要比较指定报告，可用 `reports --service-url` 查找任务 ID，再按基准、复查的顺序传给 `compare-http`。列表从最新到最早排列，`--limit` 控制返回的匹配数量。

```powershell
.\.venv\Scripts\python.exe -m opspilot reports --service-url http://127.0.0.1:8080/health --limit 2
.\.venv\Scripts\python.exe -m opspilot compare-http "BEFORE_TASK_ID" "AFTER_TASK_ID" --format markdown
```

Markdown 和 JSON 都显示两次报告保存的整体诊断状态。JSON 使用 `before_status` 和 `after_status` 两个字段。即使主服务恢复到 204，只要依赖检查仍有异常，复查状态就会保留 `undetermined`。

Markdown 表格并排显示基准和复查观测，包括健康状态、HTTP 状态码、失败原因以及已记录的 MySQL 错误码。默认输出 JSON，`changes` 列出变化的端点观测。主服务恢复后，如果报告记录了某个依赖按条件跳过，Markdown 会直接显示跳过条件，JSON 会在对应侧附上 `before_skipped_when` 或 `after_skipped_when`。任一侧缺少观测时，JSON 仍以 `null` 表示。没有观测或可核对的跳过记录时，Markdown 显示 `No observation recorded`。相同角色和 URL 的重复检查按 `occurrence` 从 1 开始匹配。

如果同一端点在两份报告中有相同的异常或未知结果，对比会在 Markdown 的 `Unchanged endpoint issues` 小节和 JSON 的 `unchanged_endpoint_issues` 字段保留该端点及其观测。例如，主服务恢复到 204 后，仍可以看到在基准和复查中均超时的 Redis 依赖。

给 `compare-http` 或 `compare-http-latest` 加上 `--include-service-log`，还可按日志来源查看错误条数、读取结果或失败原因的变化。变化条目保留两次观测各自的时间窗口。错误数 `0` 表示成功统计到零条，日志不可用会保留失败原因，缺少整次观测的一侧则显示 `null` 或 `No observation recorded`。

```powershell
.\.venv\Scripts\python.exe -m opspilot compare-http-latest --service-url http://127.0.0.1:8080/health --include-service-log --format markdown
```

## 模拟诊断

```powershell
.\.venv\Scripts\python.exe -m opspilot diagnose --scenario consumer-stopped "消息已入队但未消费"
.\.venv\Scripts\python.exe -m opspilot diagnose --scenario normal "消息已入队但未消费"
.\.venv\Scripts\python.exe -m opspilot diagnose --scenario queue-timeout "消息已入队但未消费"
.\.venv\Scripts\python.exe -m opspilot diagnose --scenario consumer-data-missing "消息已入队但未消费"
.\.venv\Scripts\python.exe -m opspilot diagnose --scenario processing-failed "消费者在运行，为什么队列还有积压？"
.\.venv\Scripts\python.exe -m opspilot diagnose --scenario processing-failed-outside-sample "消费者在运行，为什么队列还有积压？"
```

`--scenario` 选择本地模拟状态。LangGraph 先查询队列，发现待消费消息时再查询消费者。`normal` 场景只返回队列证据，`consumer-stopped` 场景返回队列和消费者两条证据。

`queue-timeout` 场景记录队列查询超时并结束调查。`consumer-data-missing` 场景保留已观测到的积压，并记录消费者数据缺失。两种场景的诊断状态均为 `undetermined`。

`processing-failed` 场景确认队列有积压且消费者正在运行后，再让目标适配器只读查询最近一次处理结果。报告保留队列的待消费消息 ID 样本和处理记录的消息 ID，积压原因仍标为 `undetermined`。

| `processing_correlation` | 含义 |
| --- | --- |
| `matched` | 处理记录的消息 ID 出现在队列样本中。 |
| `not_in_sample` | 处理记录的消息 ID 在样本之外，判断范围仅限样本。可用 `processing-failed-outside-sample` 复现。 |
| `unknown` | 处理查询已尝试，当前证据不足以进行 ID 比对。 |
| `null` | 调查在处理查询之前结束。 |

JSON 报告包含任务 ID、用户提交的问题、诊断状态和结论。每条证据记录工具、来源、UTC 观察时间及结果类型 `outcome`。结果为 `observed` 时附带观测值。模拟场景直接返回 `timeout` 或 `missing`，便于离线复现。

新报告的 `tool_calls` 按调用顺序记录工具名、结果类型和耗时 `duration_ms`。一次调用读取单个来源时，也会记录 `source`。例如，多个依赖使用同一个工具时，可以在 Markdown 的调用表中按端点查看各自的结果和耗时。耗时用单调时钟测量，覆盖工具调用本身。模拟超时会立即返回 `timeout`，因此仍可能只有很短的耗时。早期保存的报告可按其原始内容读取。

新报告的 `next_checks` 给出供人工执行的只读核查建议。每项用从 0 开始的 `evidence_index` 指向触发建议的 `evidence` 项。权限不足时建议核对只读账号的访问范围，超时或分支查询零行时建议重新采样。Markdown 报告会列出建议对应的检查点。

历史故障报告优先列出最多三条核查建议，并显示关联证据、时间范围和预期观测。 [Envoy 回放与核查示例](docs/v2.4-incident-next-checks.md)

如果网关访问日志有明确的故障标记，可用 Loki 字段映射在历史报告中查看上游连接失败和等待超时的证据。 [网关字段配置与 Envoy 回放](docs/v2.5-gateway-failure-evidence.md)

HAProxy 隔离验收演示了如何用原生终止标记配置相同的诊断流程，并区分同样返回 503 的两种情况。 [HAProxy 独立接入记录](docs/v2.6-haproxy-independent-onboarding.md)

## 回看诊断报告

`diagnose` 会先把报告保存到当前目录下的 `.opspilot/reports.sqlite3`，然后输出包含 `task_id` 的 JSON。

可以先用 `reports` 找到任务 ID。列表按保存顺序从新到旧返回任务 ID、问题和诊断状态，默认最多 20 条。没有报告时返回空列表。

查找 HireHub 复查记录时，可以按 `--delivery-id` 或 `--environment` 筛选。 [HireHub 报告对比](docs/hirehub-readonly-acceptance.md#对比复查前后的报告)

```powershell
.\.venv\Scripts\python.exe -m opspilot reports --limit 5
```

用列表中的任务 ID 替换 `TASK_ID`，即可读取完整报告。

```powershell
.\.venv\Scripts\python.exe -m opspilot report "TASK_ID"
```

加上 `--format markdown` 可以查看适合阅读和复制的报告，包含结论、观察时间、证据来源和已有的工具调用记录。队列诊断与 HireHub 诊断共用此入口，默认输出为 JSON。

```powershell
.\.venv\Scripts\python.exe -m opspilot report "TASK_ID" --format markdown
```

如需指定数据库路径，在子命令前加 `--db PATH`。诊断和查询时使用同一路径。

## 离线交接诊断报告

用任务 ID 导出所选报告为 ZIP。接手人可解压阅读 Markdown，或导入本地 SQLite 后继续查看证据和比较报告。[离线交接步骤和 Traefik 验收](docs/v1.4-offline-handoff.md)

## 离线复跑诊断回归

在已安装 OpsPilot 的环境里运行 `python examples/diagnostic-regression/run.py`，用固定观测重跑真实的诊断和报告入口。命令会指出哪个案例的结论、证据或范围偏离了预期。[回归用法与验收记录](docs/v1.5-diagnostic-regression.md)

运行 `python examples/diagnostic-regression/incident_accuracy.py` 可检查历史调查中的误报、漏报、证据归属和证据不足。 [评测案例与故障报告阅读示例](docs/v2.2-incident-accuracy.md)

## 按 Trace ID 追踪请求

目标提供 Jaeger 2 的 v3 只读查询入口时，可以用 `diagnose-auto --trace-id` 查看这次请求经过的服务和各段记录。JSON 和 Markdown 报告引用观察到的错误和缺失的父跨度。 [配置与两服务验收](docs/v1.6-request-trace.md)

历史故障调查可加 `--follow-traces`，从目标服务和故障时间窗内的错误日志选取最近 3 个不同请求，按 Trace ID 只读查询 Jaeger，并在同一份报告里回读日志依据、跨度与查询缺口。 [配置与验收记录](docs/v1.7-incident-trace-followup.md)

单次请求和历史报告都能查看有证据支持的跨服务调用，核对调用方、下游状态与证据缺口。 [跨服务失败定位与回放](docs/v2.8-cross-service-failure.md)

历史报告确认下游服务记录错误后，可按原任务 ID 和证据编号预览并补查同一 Trace ID 的 Loki 日志，再按新任务 ID 回读结果。 [按需补查下游日志](docs/v2.9-on-demand-downstream-logs.md)

用 `report ORIGINAL_TASK_ID --include-downstream-logs` 离线查看原历史调查及已保存的关联补查。 [故障证据统一回看](docs/v3.0-unified-incident-review.md)

目标有以非错误级别记录的请求异常时，可在 `loki.anomaly_status_codes` 配置需要关注的 HTTP 状态。历史报告保留原始级别及状态，追踪仍按同一 Trace ID 精确查询。 [Loki 历史调查配置](docs/v2.1-loki-incident-logs.md) · [首次调查 Astronomy Shop](docs/first-astronomy-shop-onboarding.md)

如果日志已是 JSON，可以通过 `loki.json_fields` 声明级别、Trace ID、HTTP 状态和错误码的位置。历史调查和下游补查可以使用各自的字段布局。 [原生日志配置示例](docs/v3.2-loki-json-fields.md)

首次接入时，可先运行 `check-target`，核对目标探针、指标、日志和追踪是否可读，以及样本是否覆盖预期范围。预检结果直接输出。 [接入预检与验收](docs/v3.3-target-preflight.md)

已有历史故障报告时，可用 `continue-incident` 按已确认的下游错误续查 Loki。指定允许查询的服务、读取次数和时间上限，先预览，再按续查任务 ID 回读每次尝试与停止原因。 [按证据续查](docs/v3.4-evidence-followup.md)

v3.5 用首次接入的 Spring PetClinic Microservices 验证了预检、故障调查、按证据续查、恢复对比和离线交接。独立验收在交接就绪后 3 分 33.83 秒读到首份故障报告。 [验收与复现](docs/v3.5-petclinic-acceptance.md)

## 只读查询 Prometheus 指标

HTTP 健康诊断可以从同一服务的 Prometheus 查询补充错误率和 p95 延迟，恢复后可显式复查并按任务 ID 对比。[配置与隔离验收](docs/v1.1-prometheus.md)

用 `--incident-start` 和 `--incident-end` 查看过去同一时段的指标和服务日志，并同时获取当前 HTTP 观测。[故障时段调查](docs/v1.2-incident-window.md)

用 `compare-incident BEFORE_ID AFTER_ID` 离线对比两个历史调查，分别核对当前端点、历史异常、同源证据与覆盖缺口。 [用法与隔离验收](docs/v1.8-incident-window-comparison.md)

已保存的网关故障分类也可在同一份对比中并排查看，包含原报告的证据编号、未知记录数和覆盖范围。 [故障分类对比与离线交接](docs/v2.7-gateway-failure-comparison.md)

历史调查默认保存执行进度。用 `task` 查看已保存证据，`resume` 续跑原任务，或用 `recheck` 按同一窗口重新取证。 [恢复用法与进程中断验收](docs/v2.0-incident-recovery.md)

已有集中日志的服务可以配置 Loki 查询指定历史窗口，并将同一份证据用于追踪、恢复和离线对比。 [Loki 接入指南与验收](docs/v2.1-loki-incident-logs.md)

Envoy 隔离盲测使用真实请求，对照上游停止和响应超时，并在环境关闭后复核报告。 [Envoy 盲测复现与验收](docs/v2.3-envoy-real-incident-blind-test.md)

原版 Caddy 网关与上游已通过独立接入验收，关联了真实访问日志、Prometheus 指标和 Jaeger 追踪。 [接入指南](docs/first-caddy-onboarding.md) · [验收与复现](docs/v1.9-caddy-onboarding-acceptance.md)

Traefik 隔离示例提供完整的首次配置、故障对照和历史复查步骤。[跨项目接入指南](docs/v1.3-independent-traefik.md)

## 只读查询 RabbitMQ 队列

在已启用 Management API 的 RabbitMQ 环境中，将查询凭据提供给进程的 `OPSPILOT_RABBITMQ_USER` 和 `OPSPILOT_RABBITMQ_PASSWORD` 环境变量。远端管理地址须使用 HTTPS。只有回环地址支持使用 HTTP 发送凭据；其他明文地址会在连接前返回 `insecure_auth_endpoint`。以下命令使用本机地址和默认虚拟主机。

```powershell
.\.venv\Scripts\python.exe -m opspilot inspect-queue --management-url http://127.0.0.1:15672 --vhost "/" --queue "orders"
```

`inspect-queue` 从同一次响应读取三个指标。`messages_ready` 映射为待投递数 `pending_messages`，`messages_unacknowledged` 映射为已投递待确认数 `unacknowledged_messages`，`consumers` 映射为消费者注册数 `registered_consumers`。缺失或无效的待确认数及注册数记为 `null`，有效的零值保留为 `0`。查询只读取队列指标，消息 ID 样本为空。待投递数不可用时，命令输出失败原因并以状态码 1 退出，同时保留其他有效指标。 [RabbitMQ 队列指标文档](https://www.rabbitmq.com/docs/monitoring#individual-queue-metrics) · [消费者指标定义](https://www.rabbitmq.com/docs/man/rabbitmqctl.8#consumers)

将相同的连接参数传给 `diagnose`，可以把这条队列观测纳入诊断报告并保存任务 ID。

```powershell
.\.venv\Scripts\python.exe -m opspilot diagnose --management-url http://127.0.0.1:15672 --queue "orders" "这个队列有积压吗？"
```

RabbitMQ 模式保留队列证据及读取耗时。报告分别描述待投递数和已投递待确认数。待投递数为零时，`no_backlog_observed` 仅表示当次未观测到等待投递的消息，报告仍会列出待确认数。发现待投递积压时，报告也会说明消费者注册数，根因标为 `undetermined`。

### 对比队列复查报告

已有同一队列的多份报告时，可以按报告中队列证据的 `source` 查找历史，或直接对比最近保存的两份。列表从最新到最早排列，对比以较早的一份为基准。

```powershell
$queueSource = "http://127.0.0.1:15672/api/queues/%2F/orders"
.\.venv\Scripts\python.exe -m opspilot reports --queue-source $queueSource --limit 2
.\.venv\Scripts\python.exe -m opspilot compare-queue-latest --queue-source $queueSource --include-consumer-health --format markdown
```

将同一队列的两份诊断报告按基准、复查的顺序传给 `compare-queue`。命令读取同一 SQLite 数据库，要求两份报告的队列来源完全一致，包括 RabbitMQ 管理地址、虚拟主机和队列名。

```powershell
.\.venv\Scripts\python.exe -m opspilot compare-queue "BEFORE_TASK_ID" "AFTER_TASK_ID"
```

`changes` 列出发生变化的队列指标和读取结果。计数为 `0` 表示实际观测到零，`null` 表示当次读不到该指标。待投递数缺失时，报告中仍有有效值的待确认数和消费者注册数也会参与对比。

加上 `--include-consumer-health`，输出会同时包含 `consumer_health_changes`。对比按消费者端点 URL 匹配，列出健康状态、HTTP 状态码、读取结果或跳过状态的变化。某侧缺少观测时仍显示 `null`。如果报告明确记录该端点是按条件跳过的，JSON 会在对应侧附上 `before_skipped_when` 或 `after_skipped_when`，Markdown 会显示跳过及未满足的条件。两份报告都记录到相同的消费者异常或未知状态时，会在 Markdown 的 `Unchanged endpoint issues` 小节和 JSON 的 `unchanged_endpoint_issues` 字段列出对应端点。

默认输出 JSON。加上 `--format markdown` 可按表格查看变化。不可用的队列指标显示为 `Unavailable`，没有观测或可核对的跳过记录时显示为 `No observation recorded`。

```powershell
.\.venv\Scripts\python.exe -m opspilot compare-queue "BEFORE_TASK_ID" "AFTER_TASK_ID" --include-consumer-health --format markdown
```

用 `compare-queue --include-processing` 可同时复查一条消息的处理结果。两份报告必须指定同一个 `--message-id`，并使用相同的处理记录来源。JSON 的 `message_processing` 保留两次查询的读取状态、匹配数、处理结果和尝试时间。匹配数为 `0` 表示查询成功且没有匹配记录。查询超时或数据源不可用时，匹配数为 `null`，读取状态和原因仍会显示。

```powershell
.\.venv\Scripts\python.exe -m opspilot compare-queue "BEFORE_TASK_ID" "AFTER_TASK_ID" --include-processing --format markdown
```

日常复查可以用 `--message-id` 按原值筛选已保存的报告。搭配 `--queue-source` 可限定队列。最近两份匹配报告的处理记录来源必须一致，命令会同时对比队列指标和消息处理结果。如果两次诊断使用了不同来源，可按任务 ID 选取同一来源的报告。

```powershell
.\.venv\Scripts\python.exe -m opspilot reports --queue-source $queueSource --message-id "order-msg-101" --limit 2
.\.venv\Scripts\python.exe -m opspilot compare-queue-latest --queue-source $queueSource --message-id "order-msg-101" --format markdown
```

### 查看消费者端点健康

已知消费者的 HTTP 健康端点时，可在 RabbitMQ 模式加上 `--consumer-health-url`。观察到待投递或待确认消息时，OpsPilot 发送只读 GET，记录端点健康状态、观测时间和耗时。待投递数缺失时，已观测到的待确认消息也能触发检查。健康状态说明该端点当时的响应，积压原因仍需结合队列和业务证据核查。

清空队列后可加上 `--check-consumer-health` 主动复查消费者。直接使用 `diagnose` 时传入 `--consumer-health-url`；使用 `diagnose-auto` 时在目标配置中设置 `rabbitmq.consumer_health_url`。报告分别记录队列状态和消费者健康，业务处理记录按队列活动或指定消息 ID 查询。

```powershell
.\.venv\Scripts\python.exe -m opspilot diagnose-auto --config .\target.json --check-consumer-health "复查队列和消费者"
```

```powershell
.\.venv\Scripts\python.exe -m opspilot diagnose --management-url http://127.0.0.1:15672 --queue "orders" --consumer-health-url http://127.0.0.1:8081/health "队列有积压，消费者端点能响应吗？"
```

### 结合业务处理记录

目标系统可以用 UTF-8 JSON 导出单条处理记录，也可以将多条相同结构的记录放在一个 JSON 数组中。将下例保存为 `processing.json`，并用实际的队列、消息 ID、结果和时间替换示例值。`result` 支持 `succeeded` 和 `failed`，`attempted_at` 使用带时区的 ISO 8601 时间。

```json
{
  "vhost": "/",
  "queue": "orders",
  "message_id": "order-msg-101",
  "result": "failed",
  "attempted_at": "2026-11-19T03:00:00Z"
}
```

```powershell
.\.venv\Scripts\python.exe -m opspilot diagnose --management-url http://127.0.0.1:15672 --queue "orders" --processing-record "processing.json" "这个队列有积压吗？"
```

观测到待投递数或已投递待确认数大于零时，OpsPilot 会读取同一队列和虚拟主机下的最新记录。待投递数不可用时，已投递待确认数仍可触发查询，报告会保留已观测的计数并将积压诊断状态记为 `undetermined`。加上 `--message-id` 可独立查询指定消息，包括空队列和队列指标不可用的情况。

```powershell
.\.venv\Scripts\python.exe -m opspilot diagnose --management-url http://127.0.0.1:15672 --queue "orders" --processing-record "processing.json" --message-id "order-msg-101" "查这条消息的处理结果"
```

指定 ID 时，报告会保存 `requested_message_id`。查询在对应队列和虚拟主机内精确匹配 ID，选取 `attempted_at` 最新的一次尝试。同一时间的多条记录取文件位置靠后的记录。读取成功但没有匹配时，证据记为 `observed`，并保留 `row_count: 0`。指定 ID 时原因是 `message_not_found`。文件缺失记为 `missing`，原因为 `record_file_missing`。内容无效或目标不匹配各有对应的不可用原因。

RabbitMQ 队列指标的消息 ID 样本为空，因此报告的队列消息关联仍标为 `unknown`。

### 连接 HTTP 目标服务

用 `--processing-url` 替换 `--processing-record`，即可从目标服务读取同样格式的业务记录。`--timeout` 同时应用于 RabbitMQ 和目标服务的 socket 操作。

```powershell
.\.venv\Scripts\python.exe -m opspilot diagnose --management-url http://127.0.0.1:15672 --queue "orders" --processing-url http://127.0.0.1:8080/processing --message-id "order-msg-101" "查这条消息的处理结果"
```

OpsPilot 向指定端点发送只读 GET，请求参数为 `queue`、`vhost`，以及用户指定时的 `message_id`。端点使用 HTTP 200 返回上述单条 JSON 记录或记录数组，查询成功但无匹配时返回 HTTP 200 和空数组。OpsPilot 校验返回记录的队列、虚拟主机和消息 ID。HTTP 404、超时和无效响应会作为不可用证据写入报告。当前适配器直接访问无需凭据的测试端点。

### Java 目标服务示例

仓库中的独立 Java 示例用内存样例记录验证 HTTP 契约，需要 PATH 中的 JDK 17 或更高版本。在单独的终端从仓库根目录启动，传入端口、队列和虚拟主机，服务会打印回环地址。上面的 `--processing-url` 示例可以直接查询它。用 Ctrl+C 停止服务。 [JDK 单文件启动说明](https://docs.oracle.com/en/java/javase/17/docs/specs/man/java.html#using-source-file-mode-to-launch-single-file-source-code-programs)

```powershell
java --add-modules jdk.httpserver examples/java-processing-target/ProcessingTarget.java 8080 "orders" "/"
```

只验证 Java HTTP 接口时，可运行下列命令。测试会自动启动和关闭 Java 服务。

```powershell
.\.venv\Scripts\python.exe -m pytest tests/test_java_processing_target.py --java-target -q
```

## RabbitMQ 验收测试

默认 pytest 在离线环境运行。真实验收需要一个独立的 RabbitMQ 测试实例，开启 Management 插件及队列统计。可以在单独的 PowerShell 窗口启动下面的临时容器，启动完成后再运行测试。运行结束后用 Ctrl+C 停止容器。 [RabbitMQ 容器文档](https://www.rabbitmq.com/docs/download)

```powershell
docker run --rm -it -p 127.0.0.1:25672:5672 -p 127.0.0.1:25673:15672 -e RABBITMQ_DEFAULT_USER=opspilot_test -e RABBITMQ_DEFAULT_PASS=opspilot_local_only rabbitmq:4-management
```

在 OpsPilot 仓库根目录运行以下命令。使用已有测试实例时，将两个 URL 和查询凭据替换为该实例的配置。AMQP 用户需要能创建、发布和订阅临时队列。Management 查询凭据可以独立配置。

```powershell
.\.venv\Scripts\python.exe -m pip install -e ".[dev,rabbitmq-test]"
$env:OPSPILOT_TEST_RABBITMQ_AMQP_URL = "amqp://opspilot_test:opspilot_local_only@127.0.0.1:25672/%2F"
$env:OPSPILOT_TEST_RABBITMQ_MANAGEMENT_URL = "http://127.0.0.1:25673"
$env:OPSPILOT_RABBITMQ_USER = "opspilot_test"
$env:OPSPILOT_RABBITMQ_PASSWORD = "opspilot_local_only"
.\.venv\Scripts\python.exe -m pytest tests/test_rabbitmq_live.py --rabbitmq-live -q
```

测试覆盖真实 broker 上的空队列、有待投递但无订阅、部分及全部消息已投递待确认和队列清空。消费者健康端点由本地测试控制。队列清空后，测试先验证默认跳过健康检查，再用 `--check-consumer-health` 主动复查，确认对比报告分别呈现持续 `503` 和恢复到 `204` 的证据。验收也会读取业务记录并按任务 ID 回看报告。每次测试使用 broker 生成的独占队列和临时 SQLite，结束时随连接和临时目录一起清理。

在同一套验收中使用 Java 目标服务时，加上 `--java-target`。

```powershell
.\.venv\Scripts\python.exe -m pytest tests/test_rabbitmq_live.py --rabbitmq-live --java-target -q
```

HireHub 的投递通知用例已通过隔离环境验收。`diagnose-hirehub` 支持直接诊断隔离环境或读取本地快照，`capture-hirehub` 可单独导出证据。 [HireHub 只读验收](docs/hirehub-readonly-acceptance.md)

Docker Awesome Compose 的 NGINX、Go 和 MariaDB 示例也已通过配置接入，完成数据库故障诊断和恢复复查。 [独立服务接入验收](docs/independent-service-acceptance.md)

Docker Example Voting App 已通过业务追踪验收。`diagnose-voting` 读取 Redis 和 PostgreSQL 的证据快照，按投票人 ID 区分排队和入库结果。 [投票业务链路验收](docs/independent-service-acceptance.md#投票业务链路验收)

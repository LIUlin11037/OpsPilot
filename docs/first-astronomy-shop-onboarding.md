# 首次调查 Astronomy Shop 故障窗口

准备好能启动 OpsPilot 的 Python 环境。在工作目录放入交接提供的 `target.json`、`loki.json` 和 `windows.json`。本页命令都从该目录执行，同一次验收共用新建的 `reports.sqlite3`。如使用现有虚拟环境，可用该环境的 Python 解释器路径运行命令。诊断与补查访问配置中的同一个只读入口。

## 预览并读回报告

`windows.json` 给出三个窗口的 `case`、`start` 和 `end`。用原始 ISO 8601 字符串替换命令里的 `<start>` 和 `<end>`，保留时区。

```powershell
$window = @('--config', 'target.json', '--incident-start', '<start>', '--incident-end', '<end>', '--follow-traces')
python -m opspilot --db reports.sqlite3 diagnose-auto @window --plan 'Investigate this window'
python -m opspilot --db reports.sqlite3 diagnose-auto @window 'Investigate this window'
$task = '<task-id>'
python -m opspilot --db reports.sqlite3 report $task --format markdown
```

用诊断输出 JSON 的 `task_id` 替换 `<task-id>`，也可从终端里的 `OpsPilot investigation task` 提示找到它。在第一份 Markdown 回读成功时记录时间，再执行其余窗口。报告中的当前健康状态表示执行时的探针结果。`error_count` 对应历史窗口里的错误级别日志，`status_match_count` 对应配置选中的 HTTP 状态，指标 `error_rate` 统计 5xx。**Request trace follow-ups** 给出取自日志的 Trace ID 和 Loki 行号。

## 补查并对比

在有历史异常的报告中，查看 **Service call evidence** 的调用双方。选择一条确认下游记录错误的调用，优先核查链路上有证据确认的最下游服务。把 **Receiving service** 列里 `Evidence` 后的跨度编号填到 `<downstream-index>`。先预览核对原时间窗、服务和 Trace ID，再执行一次补查。下游的跨度可以显示错误，同一请求的日志级别仍可能为 `WARN` 或 `INFO`。

```powershell
$original = '<original-task-id>'
$check = @($original, '--evidence-index', '<downstream-index>', '--loki-config', 'loki.json')
python -m opspilot --db reports.sqlite3 check-downstream-logs @check --plan
python -m opspilot --db reports.sqlite3 check-downstream-logs @check
$supplement = '<supplement-task-id>'
$recovery = '<recovery-task-id>'
python -m opspilot --db reports.sqlite3 report $supplement --format markdown
python -m opspilot --db reports.sqlite3 report $original --include-downstream-logs --format markdown
python -m opspilot --db reports.sqlite3 compare-incident $original $recovery --format markdown
```

比较故障窗口与后续窗口，记录历史状态、关键证据编号和仍待确认的部分。交回三个原任务 ID、补查任务 ID、同一 Trace ID、读取到的日志级别、首份报告耗时和遇到的障碍。

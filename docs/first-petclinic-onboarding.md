# 首次接入 PetClinic

在含有 `target.json`、`loki.json` 和 `windows.json` 的交接目录中用 PowerShell 7.5 或更新版本执行。使用交接时提供的 OpsPilot Python 环境。目标只读入口仅绑定本机，配置已经含地址，入口无需额外令牌。将接到交接的时间记为开始，按任务 ID 回读首份故障 Markdown 时记录结束时间。

## 预检和第一份报告

```powershell
$db = 'reports.sqlite3'
$windows = Get-Content -Raw windows.json | ConvertFrom-Json -DateKind String
$fault = @('--config', 'target.json', '--incident-start', $windows.fault.start,
  '--incident-end', $windows.fault.end)
python -m opspilot check-target @fault --trace-id $windows.fault.sample_trace_id --plan
python -m opspilot check-target @fault --trace-id $windows.fault.sample_trace_id --format markdown
$b = python -m opspilot --db $db diagnose-auto @fault --follow-traces '调查 PetClinic 故障窗口' | ConvertFrom-Json
python -m opspilot --db $db report $b.task_id --format markdown
```

预检用已知请求确认追踪可读。正式调查从故障日志自动挑选请求。预检若显示空结果或读取失败，先记录对应来源及提示。报告中的 HTTP 健康探针代表执行当时，窗口中的 5xx、日志和追踪代表已结束的历史时段。判断仍需引用报告内的证据。

## 接着查并对比恢复

```powershell
$baseline = @('--config', 'target.json', '--incident-start', $windows.baseline.start,
  '--incident-end', $windows.baseline.end)
$recovery = @('--config', 'target.json', '--incident-start', $windows.recovery.start,
  '--incident-end', $windows.recovery.end)
$a = python -m opspilot --db $db diagnose-auto @baseline --follow-traces '查看健康基准' | ConvertFrom-Json
$c = python -m opspilot --db $db diagnose-auto @recovery --follow-traces '查看恢复窗口' | ConvertFrom-Json
$scope = @($b.task_id, '--loki-config', 'loki.json', '--allow-service', 'customers-service',
  '--max-reads', '2', '--max-seconds', '8')
python -m opspilot --db $db continue-incident @scope --plan
$run = python -m opspilot --db $db continue-incident @scope | ConvertFrom-Json
python -m opspilot --db $db report $run.task_id --format markdown
python -m opspilot --db $db report $b.task_id --include-downstream-logs --format markdown
python -m opspilot --db $db compare-incident $a.task_id $b.task_id --format markdown
python -m opspilot --db $db compare-incident $b.task_id $c.task_id --format markdown
```

核对补查计划的服务、原时间窗、Trace ID 和次数。回读后记录下游已观察到的现象与仍缺的证据。交回三次调查、续查和各补查任务 ID，两组对比结果及所遇到的卡点。

## 离线交接

```powershell
$ids = @($a.task_id, $b.task_id, $c.task_id, $run.task_id) + @($run.incident_continuation.attempts.task_id)
python -m opspilot --db $db export-reports --output petclinic-reports.zip @ids
```

确认实验观测入口关闭后，在新库中导入。仍使用原来的任务 ID 回读，核对调查、续查和两组比较。

```powershell
$offline = 'offline.sqlite3'
python -m opspilot --db $offline import-reports petclinic-reports.zip
python -m opspilot --db $offline report $run.task_id --format markdown
python -m opspilot --db $offline report $b.task_id --include-downstream-logs --format markdown
python -m opspilot --db $offline compare-incident $a.task_id $b.task_id --format markdown
python -m opspilot --db $offline compare-incident $b.task_id $c.task_id --format markdown
```

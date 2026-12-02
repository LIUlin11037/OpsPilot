# 首次接入 HAProxy 日志诊断

本指南从已经就绪的隔离环境开始。你会用同一目标路由的探针、Loki 日志和 Prometheus 指标调查几个历史窗口，并在恢复后回读。OpsPilot 所需的地址和租户已填入 `target.example.json`，已采集的窗口在 `windows.json`。沿用现有的 Python 环境与只读入口即可。

## 配置和预览

从包含交接文件的目录复制配置，并查看窗口。运行命令的终端应已经能够执行 `python -m opspilot`。在源码工作区中也可用已经安装依赖的 Python，并把 `PYTHONPATH` 指到仓库的 `src`。

```powershell
Copy-Item target.example.json target.json
$case = 'A'
$start, $end = python -c "import json, sys; print(*json.load(open('windows.json', encoding='utf-8'))[sys.argv[1]], sep='\n')" $case
python -m opspilot --db reports.sqlite3 diagnose-auto --config target.json --incident-start $start --incident-end $end --plan "Investigate the configured route in the selected window."
```

预览应显示目标服务 `target`、已有的 Loki 查询、Prometheus 查询和字段映射。映射从 `status_code` 和 `termination_state` 读取原生值。这里的 `SC` 表示连接阶段被上游拒绝，`sH` 表示等待上游响应头超时。两种信号还须匹配配置中的状态码。 [HAProxy 终止状态手册](https://docs.haproxy.org/3.2/configuration.html#8.5)

## 执行并按任务 ID 回读

```powershell
python -m opspilot --db reports.sqlite3 diagnose-auto --config target.json --incident-start $start --incident-end $end "Investigate the configured route in the selected window."
python -m opspilot --db reports.sqlite3 reports --limit 5
python -m opspilot --db reports.sqlite3 report TASK_ID --format markdown
```

把 `TASK_ID` 换成本次输出的任务 ID。从就绪的交接材料开始到读到第一份 Markdown 报告为止，记录实际耗时。把 `$case` 换成对应的窗口名称，重新读入起止时间后运行其余窗口。用 Python 读取 JSON 可保留带时区的时间字符串。

## 读报告和对比

先看 **Incident window** 的当前端点、服务和历史时间窗，再看 **Gateway failure evidence** 里的历史日志引用、分类、未知计数和覆盖范围。网关可以转发上游自己返回的 5xx。当日志缺乏支撑时，分类保留未知。日志样例中的行号指向该次 Loki 结果，采集用的请求标签无需作为追踪编号。

```powershell
python -m opspilot --db reports.sqlite3 compare-incident BEFORE_TASK_ID AFTER_TASK_ID --format markdown
```

选一组比较两个不同故障窗口，再选一组比较故障及后续健康窗口。记下各报告任务 ID、当前状态、历史分类或未知、样例证据及两组对比。如果你遇到接入障碍，也记录发生在哪一步和怎样解决。

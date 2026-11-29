# OpsPilot v2.0 历史故障调查可恢复

从 v1.9 `6f47fa8` 出发，给现有历史调查增加本地进度保存。用户可用原任务 ID 继续取证，也可对完成的任务重新观测相同的历史窗口。范围包括 HTTP 探针、JSONL 日志、Prometheus 指标和已显式启用的 Jaeger 追踪。

## 启用方式

| 方案 | 取舍 |
| --- | --- |
| 默认保存进度，已选 | 沿用原命令。第一次读取前保存任务并显示 ID，可直接查询进度。 |
| 通过 `--resumable` 启用 | 可以按任务选择保存，但忘记传参数时，中断后没有执行记录。 |

```powershell
python -m opspilot --db reports.sqlite3 diagnose-auto --config target.json --incident-start $start --incident-end $end --follow-traces "调查故障"
python -m opspilot --db reports.sqlite3 task TASK_ID
python -m opspilot --db reports.sqlite3 resume TASK_ID
python -m opspilot --db reports.sqlite3 report TASK_ID --format markdown
python -m opspilot --db reports.sqlite3 recheck TASK_ID
```

## 恢复语义

- `--plan` 只预览。实际运行先保存任务 ID、固定窗口、解析后的来源和预算，再把 ID 写到标准错误，诊断 JSON 仍从标准输出返回。恢复和复查使用已保存的来源与窗口，令牌从当前环境读取。
- 复用 SQLite 的任务 ID、执行锁、原子写入报告和完成状态的机制。分别保存 HTTP、日志、每项指标和每条精确追踪的结果及实际观测时间。一次追踪的查询结果、跨度和所引用的证据一起保存。旧队列任务继续按原契约读取，旧历史报告仍可按任务 ID 回读与对比。
- `task` 显示已保存证据及尝试记录。`resume` 检查执行锁后从首个未完成步骤继续。若进程在写入结果前结束，该次尝试标记为中断；预算允许时同一步最多重试一次。已保存的成功、超时或缺失都作为该次观测保留。已完成任务重复执行 `resume` 时回读原报告。
- 日志一旦落盘，追踪候选就以该次日志证据为准。每个追踪结果的证据索引在同一份报告内保持稳定。`recheck` 新建任务、重新取证，保留 `previous_task_id` 以便用 `compare-incident` 对比。

## 查询预算

- 每个任务最多开始 3 次精确 Jaeger 查询，合计追踪预算 10 秒。已开始的中断尝试占一个名额，即使进程没来得及保存结果。重试也占一个名额，剩余候选可能因而跳过。报告说明次数或时间不足。
- 指标沿用已配置的共享预算。启动受限读取前，把本次可用超时和开始记录一起写入。正常返回按实际读取耗时记账，中断按预留上限记账。恢复时按持久化余量继续，两次运行之间的停顿不计入预算。预算不足时保存缺口，并保留已经落盘的证据。

## 验收

- 本机样例先保存 HTTP、日志、指标及第一条追踪，再在下一次追踪读取中真实终止进程。核对原 ID 续跑、请求实际次数、跳过原因、跨度索引和故障证据时间。用同一库验证并发锁、重复恢复，以及新 ID 复查和报告对比。
- 离线用例覆盖两次中断、超时、来源缺失或预算耗尽、空计划预览、读取失败及写入回滚。复验 v0.5 真实旧库、v1.5 离线回归和 v1.9 历史报告。按任务存储、执行与 CLI、隔离验收拆成细粒度本地提交，提交前运行 `python -m opspilot` 和 `python -m pytest`。推送另行授权。

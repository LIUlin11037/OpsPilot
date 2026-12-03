# OpsPilot 整体代码审查

2026-12-03，基线提交 `93b2d341661b1c722a7cba2e538318fb2c74d6c9`（v3.5 PetClinic 验收）。核实了 8 项缺陷，4 项高优先级、4 项中优先级。对定时告警影响最大的是两种误判：已有样本记录的异常可能消失，无法求值的规则也可能给出正常结论。应先修正证据语义，再用它触发通知。

## 范围和方法

以整个提交为审查对象，清点了 59 个包内文件和 62 个测试模块。三位独立审查者分别从诊断和适配器、连接器和配置、存储和命令行沿实际调用路径抽查，主审核对交叉发现、既有文档和应用入口。覆盖 LangGraph 编排、队列及 HTTP 检查、日志与指标、追踪归因、报告比较、任务恢复、离线交接及最低支持的 Python 版本。采用静态检查、固定响应、临时 SQLite、正常 CLI 和默认测试。真实服务表现引用既有 PetClinic 验收，本轮未重启外部系统。结果适用于这份源码和所列条件；依赖供应链、长期生产负载和所有第三方目标的现场行为均超出本轮证据范围。

## 高优先级

| 编号 | 可核实的条件和后果 | 修复与回归判据 |
| --- | --- | --- |
| H1 历史指标覆盖 | 10 分钟窗口、15 秒步长、阈值 10%，另有清晰的健康和日志证据。仅在第 60 秒返回错误率 80% 时，连接器返回 `stale_samples` 且没有峰值，窗口为 `undetermined`。仅在第 600 秒返回零时，窗口却为 `no_anomaly_observed` 且没有覆盖缺口。同一套固定响应经实际连接器和汇总代码复核。[指标处理](../src/opspilot/connectors/prometheus.py#L131) · [窗口判断](../src/opspilot/core/incident_report.py#L33) | 对历史窗口分别记录实际取到的值与求值点覆盖。已有超阈值样本应产生 `anomaly_observed` 并保留缺口。只有零值且覆盖不足应为 `undetermined`。用两组稀疏序列和完整零值序列回归，实时规则另行判断新鲜度。[现有窗口约定](v1.2-incident-window.md) |
| H2 日志字段失效会漏报 | Loki 规则关注 422，日志为 INFO，配置从 `httpStatus` 读取状态，实际记录使用 `status`。同一响应在预检中是 `partial / unverified_log_fields`，在历史调查中却得出 `scope_complete=true`、零命中。其余来源正常时，窗口写作未观察到异常。[字段映射](../src/opspilot/connectors/loki.py#L281) · [预检](../src/opspilot/target_preflight.py#L93) | 正式取证也要记录规则能否求值，保留已读的日志级别及已匹配记录。用可解析的 200、422、整组字段改名、部分记录缺字段四组输入，核对预检、历史报告和覆盖提示。 |
| H3 导入能占用进行中任务的 ID | 从未完成调查库复制一份，在副本中完成调查、导出，导回原库。导入成功，同一 ID 既有报告又列为未完成。随后恢复原调查时写最终报告触发唯一键冲突，重试仍失败。[导入冲突检查](../src/opspilot/task_store.py#L176) · [调查完成事务](../src/opspilot/investigation_store.py#L229) | 在同一写事务中检查报告 ID 和已预留的调查 ID，兼容仅有报告表的旧库。测试一批中含冲突项时整批回滚，原任务仍可完成，正常旧包仍可导入。 |
| H4 RabbitMQ 远端明文认证 | 队列入口从环境读取管理账号。连接器接受远端 HTTP 管理地址，并在请求中发送可复用的 Basic 凭据。读队列的权限和传输中的凭据保密性是两个独立问题。此项通过代码路径确认。[凭据入口](../src/opspilot/__main__.py#L139) · [构造请求](../src/opspilot/connectors/rabbitmq.py#L100) | 远端带凭据请求要求 HTTPS，若保留本机演示例外则使用既有回环判断。用请求替身验证非回环明文在联网前被拒绝，检查错误消息不含凭据。[既有传输检查](../src/opspilot/connectors/prometheus.py#L57) |

## 中优先级

| 编号 | 可核实的条件和后果 | 修复与回归判据 |
| --- | --- | --- |
| M1 合法日志时间使整窗取证失败 | Python 3.10 上，JSONL 日志秒的小数为 1、2 或 4 位时（如 `.1Z`），当前解析器报错，整个窗口成为 `invalid_log_record`，错误数与候选 Trace ID 一并丢失。[时间解析](../src/opspilot/core/incident_window.py#L11) · [日志读取](../src/opspilot/connectors/jsonl_service_log.py) | 将参与日期解析的小数统一到微秒，保留后续精度用于边界和排序。用 1 至 9 位及等价时区输入在 Python 3.10 验证同一条日志的窗口归属。 |
| M2 快照证据全部失败时工具仍显示成功 | 在 OpsPilot 的 HireHub 适配器中，仅含投递查询超时的快照，文件路径输出工具结果 `observed`，唯一证据为 `timeout`。相同数据经实时路径汇总为 `timeout`。[快照汇总](../src/opspilot/adapters/hirehub_snapshot.py#L241) | 两条路径复用检查结果的汇总语义。分别验证全部超时、全部缺失、部分成功和成功查得零行。修复位置仅涉及 OpsPilot 的适配器。 |
| M3 中断后的合法报告无法比较 | 首个 HTTP 调查读取连续两次中断，恢复流程可以保存带 `interruption_retry_exhausted` 的缺失证据。随后执行 `compare-http` 或同服务的 `compare-http-latest`，比较器访问缺少的 `health` 字段，引发 `KeyError`。[中断证据](../src/opspilot/core/investigation.py#L197) · [比较器](../src/opspilot/report_comparison.py#L366) | 新证据显式写入 `unknown`，回读既有缺失证据时也要兼容。用该报告与同端点正常报告比较，断言能看到未知到健康的变化和原中断原因。 |
| M4 组合调查丢失显式消息筛选键 | 两次组合调查均显式指定同一个消息 ID，计划和处理证据都保存了它。报告缺少顶层 `requested_message_id`，按消息 ID 列表返回空，跨报告比较处理结果也会被拒绝。[报告生成](../src/opspilot/core/investigation.py#L149) · [历史筛选](../src/opspilot/task_store.py#L125) · [比较](../src/opspilot/report_comparison.py#L312) | 新报告写显式请求 ID，旧调查只从已保存的显式计划恢复。加一条 CLI 测试从执行调查走到筛选和比较，再验证偶然出现在样本中的 ID 不会被视为用户请求。 |

## 修复顺序与验证范围

本轮在 Windows、Python 3.10.11 上运行应用入口，输出 `OpsPilot is ready.`。默认 pytest 全量收集 706 项，701 项通过，5 项按配置跳过，耗时 580.28 秒。跳过项为 HireHub 现场 1 项、Java 处理目标 1 项、RabbitMQ 现场 2 项和 Voting 现场 1 项。表中缺陷依据另行核对的调用路径和边界案例，当前测试通过仍可与这些缺陷同时成立。

先处理 H1、H2，防止将覆盖缺口解释为健康。并行处理 H3、H4，分别阻止任务状态冲突和远端凭据明文传输。M1 至 M4 适合各自一条修复提交。每个修复先固化该行给出的失败条件，再跑全量回归。当前 `check-target` 能单独描述可读性，调查流程能保存证据和工具调用，报告也能按 ID 离线回读，这三项可以直接作为后续告警验收的基础。[接入预检](v3.3-target-preflight.md) · [PetClinic 验收](v3.5-petclinic-acceptance.md)

# OpsPilot v2.1 集中日志只读接入

从 v2.0 `60d547d` 出发，让已有集中日志的服务沿用历史调查入口。第一种后端选 Loki。现有 JSONL 配置、任务和历史报告继续可读。

## 配置和查询范围

- 历史调查使用 `health.service_log_path` 或顶层 `loki` 之一，服务仍取自 `prometheus.service`。`loki` 配置 `base_url`、可选 `service_label`（默认 `service_name`）、可选单一 `tenant`、`timeout_seconds`（默认 5 秒，最多 10 秒）及 `max_entries`（默认和上限均为 500）。普通 HTTP 诊断沿用现有行为。
- `--plan` 展示后端、目标服务、精确标签、时间窗、租户及读取上限，全程离线。真实调查通过一次 `GET /loki/api/v1/query_range` 查询精确服务标签。OpsPilot 构造查询，保持现有起止时刻均包含的语义，将 Loki 请求的排他结束边界设为结束时间加 1 纳秒。每次读取最多请求 `max_entries + 1` 条用于检测截断，最多接收 1 MiB。沿用 v2.0 对中断步骤的有限重试规则。[Loki 查询接口](https://grafana.com/docs/loki/latest/reference/loki-http-api/#query-logs-within-a-range-of-time)
- 无鉴权的单租户实例可省略租户。多租户接入显式配置单一租户，使用 `X-Scope-OrgID`。鉴权网关可从环境变量 `OPSPILOT_LOKI_TOKEN` 读取只读 Bearer 凭据。令牌仅经 HTTPS 或本机回环 HTTP 发送，查询不跟随重定向。任务保存来源与非密钥配置，报告、任务和查询计划均不记录令牌。[Loki 租户隔离](https://grafana.com/docs/loki/latest/operations/multi-tenancy/)

## 证据与任务

- 再次校验返回的流标签和纳秒时间戳，仅归属目标服务与窗口内的记录。日志正文使用包含 `level` 和可选 `trace_id` 的 JSON 对象。报告保留实际取证时间、查询范围、汇总计数和追踪依据，候选可定位到 Loki 行记录及原始时间戳。JSONL 候选保留原行号。报告不保存原始日志正文。
- 分开记录完整查询返回零条、来源不可用（连接失败、超时或权限不足）以及结果不完整（记录无效、超出范围或截断）。响应超出字节上限时记录取证缺口。可用的部分证据仍入库，缺失或不完整的日志不能支持无异常结论；对比报告不会把部分计数当成整窗计数。
- 追踪仍由 `--follow-traces` 显式启用，按最近的错误记录选择不同 Trace ID，每个任务沿用 3 次查询、合计 10 秒的预算。持久化每步取证结果和来源。`resume` 复用已落盘日志，`recheck` 用保存的范围重新取证并生成新 ID。`report` 和 `compare-incident` 可离线使用，对比校验服务、端点、租户和标签选择器是否一致。

## 验收与提交

- 用固定版本的官方 Loki 容器及现有 Jaeger 在隔离环境走通完整空窗口、错误、恢复、来源不可用与范围隔离。种入相邻服务及窗口边界记录，至少一次用日志里的真实 Trace ID 取得 Jaeger 结果。核对 Loki 原始响应、实际任务 ID 和离线对比，并记录复现步骤。
- 默认 pytest 离线覆盖预览、权限与连接错误、超限和部分响应、时间边界、落盘后恢复、复查与历史兼容。复验 v2.0 中断恢复与 v1.9 报告对比。沿用连接器、调查集成、隔离验收的细粒度提交，每次提交前运行 `python -m opspilot` 和 `python -m pytest`。推送另行授权。

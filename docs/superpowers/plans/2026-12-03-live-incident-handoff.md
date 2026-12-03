# v3.1 Live Incident Handoff Implementation Plan

**Goal** 验证首次使用者能否靠只读入口调查真实跨服务故障，并交接可离线查证的报告。

**Architecture** 在专属 Compose 项目运行固定版本的 Astronomy Shop 结账服务和观测后端。已有 OpsPilot CLI 读取现场证据，独立验收使用自己的 SQLite 库。

**Tech Stack** Docker Compose、OpenTelemetry Collector、Loki、Jaeger、Prometheus、Python 3.10+。

**Spec** [验收设计](../specs/2026-12-03-live-incident-handoff-design.md)

## 1. 实验环境与原始观测

- [x] 固定上游 `3.1.0` 与镜像版本。验证 Compose 只起结账所需服务，宿主机入口限于回环，采集器无宿主机根目录和 Docker 管道挂载。
- [x] 用上游结账 HTTP API 生成健康、故障、恢复三组流量。使用 `paymentFailure` 切换故障。同窗采集另一有效请求作为对照。保存实际响应、OTLP 日志、Jaeger 原始查询和 Prometheus 样本。
- [x] 校验可追踪的入口日志、直接调用支付服务的跨度以及支付端同 Trace ID 的日志。实际入口状态为 HTTP 422 且日志级别为 `INFO`。增加可配置状态匹配、报告计数及追踪候选，并以 CLI 和保存的报告验证范围。

## 2. 自测与独立验收

- [x] 编写仅含现有 CLI 命令和参数的首次上手指南。用目标配置预览并调查三个历史窗口，核对证据和故障到恢复的差异。
- [x] 对已有报告执行补查预览和实际读取。核对查询服务、时间窗、Trace ID 以及每条匹配记录。保存故障报告和补查的任务 ID。
- [x] 冻结指南、配置、窗口。由全新上下文的 Codex 独自运行，记录就绪到首份 Markdown 的耗时和实际障碍，与原始记录对照打分。

## 3. 离线复验与提交

- [x] 导出独立验收的原报告和补查，关闭本次隔离服务，导入新 SQLite，比较 JSON 和 Markdown 统一视图及证据引用。
- [x] 写明版本、命令、任务 ID、耗时、结果及观察范围。运行 `python -m opspilot` 和 `python -m pytest`。

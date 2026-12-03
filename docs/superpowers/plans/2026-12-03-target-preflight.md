# v3.3 Target Preflight Implementation Plan

**Goal** 在保存正式诊断任务之前检查 HTTP 历史调查目标的只读数据源。

**Architecture** `target_preflight.py` 复用现有配置与连接器，把结果投影为精简的检查明细。CLI 只在明确执行时调用连接器，直接显示预览或结果。历史诊断入口继续负责创建任务和保存报告。

**Tech Stack** Python 3.10+、pytest、现有 HTTP、Prometheus、Loki、JSONL 和 Jaeger 连接器。

**Spec** [验收设计](../specs/2026-12-03-target-preflight-design.md)

## 实施与验收

- [x] 在 `tests/test_target_preflight_cli.py` 固定预览无请求、执行限于配置的请求、分项结果和数据库不变的行为。覆盖可读、无样本、部分覆盖、权限拒绝、不可连接、超时和跳过。
- [x] 在 `target_preflight.py` 组织现有读取，按 `config_field`、`source`、`status`、`reason`、`next_step` 和必要计数输出。网络来源仅显示源站，凭据与原始正文留在连接器内。添加 `check-target`、`--plan`、`--format` 和显式范围参数。退出状态 `0` 表示运行成功，`1` 表示有失败或部分覆盖，`2` 表示参数或配置无效。复核后增加显式 Loki 字段的有效、缺失及无效样本数。远程 Prometheus 的 Bearer 凭据沿用 Loki 与 Jaeger 的 HTTPS 要求。
- [x] 使用 v3.2 的隔离 Loki 与本机样例 HTTP、指标和追踪端走通真实查询。验证误配修正后可用 `diagnose-auto` 创建任务并回读报告，归档预检及诊断证据。
- [x] 补充配置与复现指南，核对旧配置预览和报告。运行 `python -m opspilot` 与 `python -m pytest` 后分步本地提交。

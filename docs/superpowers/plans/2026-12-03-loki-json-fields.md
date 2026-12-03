# v3.2 Loki JSON Field Mapping Implementation Plan

**Goal** 通过配置读取 Loki 的原始 JSON 字段，贯通历史调查、追踪与下游补查。

**Architecture** Loki 连接器解释字段路径并产出既有规范证据。CLI 的预览及保存证据保留显式映射。历史查询读取正文，补查在 Loki 中精确筛选 Trace ID 并投影必要字段。

**Tech Stack** Python 3.10+、pytest、Loki 3.6.7、SQLite、现有 CLI。

**Spec** [验收设计](../specs/2026-12-03-loki-json-fields-design.md)

## 实施顺序

- [x] 在 `loki_config.py` 校验可选 `json_fields`。允许级别、Trace ID、状态码、错误码的显式路径。补充测试，验证嵌套对象、含点号的字面键、错误路径和未设置字段的默认值。
- [x] 在 `connectors/loki.py` 复用映射读取历史正文，并保持网关已有分类规则。补查查询只把正文中 Trace ID 匹配的记录投影成已有规范 JSON。验证服务、时窗、精确编号、同名标签和投影失败的边界。
- [x] 在历史和补查预览显示生效映射。保存证据中的显式映射，将不同入口映射标记为不可直接对比。验证新报告和旧报告都能回读和交接。
- [x] 用隔离 Loki 写入两种字段布局，配合已有 HTTP、指标和 Jaeger 试验响应跑通正常及负例。记录查询、任务 ID、原始和筛选响应。关停 Loki 后验证新报告离线回看和旧版 ZIP 导入。
- [x] 更新配置示例和验收文档。运行两条项目验证命令并按实际工作拆分本地提交。

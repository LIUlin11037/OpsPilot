# v3.5 陌生微服务项目独立验收

## 验收环境

选用 Spring PetClinic Microservices `v4.0.1`，验证入口网关调用客户服务并读取 MySQL 的路径。原版支持 MySQL 配置与链路追踪。部署时冻结源码提交、镜像及配置，使用单独的本机实验环境。通过独立的采集配置提供 Prometheus、Loki 和 Jaeger 只读观测，保留上游应用源码。 [项目文档](https://github.com/spring-petclinic/spring-petclinic-microservices/tree/v4.0.1) · [版本记录](https://github.com/spring-petclinic/spring-petclinic-microservices/releases/tag/v4.0.1)

应用固定在 `e8b747ab522721076cacb5cf688eb8a54ba8c5c9`，配置固定在 `323993ce2519c6d02df63e08bf4458d123d3b611`。原版 Compose 使用固定容器名和未标版本的镜像。Docker Hub 对验收所需四种应用镜像的 `4.0.1` 标签查询均返回 404，因此从固定提交构建网关、客户服务、配置服务和发现服务，并在专用项目中部署。 [上游 Compose](https://github.com/spring-petclinic/spring-petclinic-microservices/blob/v4.0.1/docker-compose.yml)

为客户服务启用 `mysql` 配置，从部署端指定独立 MySQL 地址。首次启动时核对网关的只读客户查询、同一 Trace ID 的客户端和服务端跨度，以及日志字段映射。可使用 Jaeger 2 的 Zipkin v2 接收入口接收原生追踪。验收方只访问精确健康与范围查询入口。 [固定 MySQL 与追踪配置](https://github.com/spring-petclinic/spring-petclinic-microservices-config/blob/323993ce2519c6d02df63e08bf4458d123d3b611/application.yml) · [Jaeger 2 接口](https://www.jaegertracing.io/docs/2.23/architecture/apis/)

由实验准备者在三个窗口调用同一个只读端点 `GET /api/customer/owners`，记录健康基准、隔离 MySQL 暂时不可用、恢复后的结果。故障期间保留客户服务进程，将数据库连接等待限制在网关请求期限以内，核对客户服务是否亲自记录错误。保留实际 HTTP 回执、数据库状态、追踪和日志原始观测。先验证故障和恢复可重现，再冻结接入材料。

## 独立接入

向一个全新上下文的 Codex 交付仓库指南、已就绪的 Python 环境、目标及 Loki 配置、时间窗与只读入口。实验操作权限和故障原因留在准备端。独立执行者从交付就绪开始计时，按文档运行预检，对三个窗口执行诊断，回读故障报告，再用 `continue-incident` 对证据支持的客户服务发起有限次只读补查。对比故障和恢复，并导出原报告、续查记录及补查报告。关闭观测入口后，用新库验证离线回读。

## 通过标准

- 30 分钟内按任务 ID 回读首份故障 Markdown 报告。记录实际耗时、任务 ID、执行命令、卡点以及是否需要额外帮助。
- 原始回执支持健康、故障与恢复的报告差异。至少一个已确认的下游错误和补查日志能通过同一 Trace ID 与窗口核对。补查 GET 落在服务授权和预算内。
- 用原始观测复核报告的说明。区分已观察到的失败、可能的原因与仍缺的证据，并确认离线回读一致。
- 只修复验收实际暴露的问题。交付指南、配置和复现步骤。运行 `python -m opspilot` 和 `python -m pytest`，按原粒度本地提交。

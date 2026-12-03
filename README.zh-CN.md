# Software Production Pipeline

[English](README.md) · [发行版本](https://github.com/dygod18/software-production-pipeline/releases)

发起 PR 后，可以等 GitHub 通知再处理。PR 可以合并、生产发布等待审批，以及发布有结果时，流水线都会在原 PR 下留言。订阅这个 PR，就能收到这些评论的 GitHub 通知。

**发起 PR 后，正常发布只需要两步。** 在 GitHub 合并，在控制台批准生产发布。流水线会测试实际合并的提交，验收预发，再把同一个镜像摘要部署到生产。生产上线后立即检查，观察期结束后再复查。

接入一个 GitHub Cloud 仓库、Kubernetes 的预发和生产 Deployment，以及兼容的模型端点。控制器运行在你自己的集群里。**[安装并跑通第一次发布](docs/quickstart.zh-CN.md)** · [试跑 Hello 示例](examples/hello)

## 发布流程

```mermaid
flowchart TD
    OPEN["发起 PR"] --> REVIEW["AI 审查与合并前测试"]
    REVIEW -->|评论提醒可以合并| MERGE["在 GitHub 合并"]
    REVIEW -->|受阻| STOP["需要处理"]
    MERGE --> TEST["测试实际合并的提交"]
    TEST -->|通过| STAGE["构建镜像并验收预发"]
    STAGE -->|评论提醒审批| APPROVE["在控制台批准生产发布"]
    APPROVE --> PROD["部署同一镜像摘要"]
    PROD --> HEALTH["检查生产健康，观察期结束后复查"]
    HEALTH -->|通过| DONE["评论告知发布结果"]
    TEST -->|确认测试回归| FIX["诊断、生成修复并重新测试"]
    FIX -->|通过| DRAFT["创建修复草稿 PR"]
    FIX -->|修复未通过验证| STOP
    DRAFT --> READY["在 GitHub 标记为待评审"]
    READY --> REVIEW
    classDef human fill:#dbeafe,color:#172554,stroke:#3b82f6
    class OPEN,MERGE,APPROVE,READY human
```

如果流水线创建了通过测试的修复草稿，可以在 GitHub 将它标记为待评审，启动一轮独立的发布。运行报告会记录提交、测试、镜像摘要、审批和健康检查。

## 系统架构

```mermaid
flowchart LR
    OP["操作者使用 Web 控制台"] --> SPP["Kubernetes 中的 SPP 控制器"]
    SPP <-->|PR、评论和 CI 证据| GH["GitHub App 与 Actions"]
    GH -->|发布镜像| REG["GHCR"]
    REG -->|按摘要拉取| TARGET["预发与生产"]
    SPP <-->|部署镜像、核对滚动更新和 HTTP 健康| TARGET
    SPP <-->|用选定代码和证据执行审查与修复| MODEL["配置的模型"]
    SPP <--> PV[("持久卷<br/>检查点、操作记录、证据")]
```

控制器重启后会从持久卷恢复等待中的任务。[架构和审批规则](docs/architecture.md)

[Helm 设置](charts/software-production-pipeline/README.md) · [演练清单](docs/acceptance.md) · [问题反馈](https://github.com/dygod18/software-production-pipeline/issues) · [MIT 许可证](LICENSE)

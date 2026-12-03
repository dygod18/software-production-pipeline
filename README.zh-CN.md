# Software Production Pipeline

[English](README.md) · [发行版本](https://github.com/dygod18/software-production-pipeline/releases)

发起 PR 后，不需要一直盯着发版进度。流水线会通过 **Slack / 飞书 / 钉钉 / 企业微信 Webhook** 与 **GitHub PR 评论** 在真正需要你介入的节点（可合并、生产审批、发布异常、验收完成）主动通知你；授权操作人既可以在控制台点击，也可以直接在 PR 下回复 `/spp approve <digest>` 就地完成审批或回滚。

**渐进接入，零侵入起步：**
- **3 分钟本地试跑**：运行 `spp init` 生成最小配置，直接复用本机 `~/.kube/config`，`spp doctor` + `spp serve` 即可跑通；生产环境仍支持 Helm 部署到 K8s。
- **按需启用**：`staging` 与 `model`（AI Review / 自动修复）均为**可选项**；支持复用仓库现有 CI（`ci_mode: "external"`）或自定义托管 Workflow（`allow_custom_workflow: true`），支持任意受信任 OCI 镜像仓库（GHCR / ACR / ECR / Harbor 等）。
- **真正敢放手不管**：支持 GitHub Webhook 实时响应（不漏秒合 PR）、同环境部署互斥排队、观察期持续巡检（HTTP 探针 + Pod 重启次数增量检测 + 自定义验收 Webhook）、异常立即告警与可选自动回滚、新版上线优雅替代旧观察期，以及一键 Retry / Override / 首次发布基线回滚。

**[安装并跑通第一次发布](docs/quickstart.zh-CN.md)** · [试跑 Hello 示例](examples/hello)

## 控制台预览

![发布总览工作台](docs/assets/console-overview.png)

<details open>
<summary><strong>生产审批与 Checks &amp; Diagnostics 现场</strong>（AI 审查、测试证据、预发健康与一键审批）</summary>

![生产审批与检查详情](docs/assets/console-run-approval.png)

</details>

<details>
<summary><strong>观察期异常诊断与一键止血回滚</strong>（Pod 重启异常捕获、Retry 与回滚上一稳定镜像）</summary>

![故障诊断与回滚](docs/assets/console-run-recovery.png)

</details>

<details>
<summary><strong>渐进式接入与预检中心</strong>（BYO-CI / 托管模式、环境健康检查与可选模型）</summary>

![接入与预检中心](docs/assets/console-connections.png)

</details>

## 快速开始（本地模式）

```sh
pip install -e .
spp init --output config.local.json
spp doctor --config config.local.json
spp serve --config config.local.json
```

## 发布流程

```mermaid
flowchart TD
    OPEN["发起 PR（Webhook / 轮询接入）"] --> REVIEW["可选 AI 审查与合并前测试（托管或已有 CI）"]
    REVIEW -->|评论 + IM 提醒可以合并| MERGE["在 GitHub 合并"]
    REVIEW -->|受阻| STOP["告警并展示现场（可 Retry / Override）"]
    MERGE --> TEST["测试实际合并的提交"]
    TEST -->|通过| STAGE["构建/发现镜像并验收可选预发"]
    STAGE -->|评论 + IM 提醒审批| APPROVE["控制台或 PR 指令 /spp approve 批准"]
    APPROVE --> PROD["互斥排队并部署同一镜像摘要"]
    PROD --> HEALTH["即时验收 + 观察期持续巡检（重启/HTTP/自定义验收器）"]
    HEALTH -->|通过| DONE["通知发布成功"]
    HEALTH -->|异常| ALERT["立即强告警 + 一键/自动回滚"]
    TEST -->|确认测试回归| FIX["诊断、生成修复并重新测试"]
    FIX -->|通过| DRAFT["创建修复草稿 PR"]
    FIX -->|修复未通过验证| STOP
    DRAFT --> READY["在 GitHub 标记为待评审"]
    READY --> REVIEW
    classDef human fill:#dbeafe,color:#172554,stroke:#3b82f6
    class OPEN,MERGE,APPROVE,READY human
```

## 系统架构

```mermaid
flowchart LR
    OP["操作者（Web 控制台 / IM / PR 指令）"] --> SPP["SPP 控制器（本地或 K8s）"]
    SPP <-->|Webhook、PR、CI 证据| GH["GitHub App 与 Actions"]
    GH -->|发布镜像| REG["OCI Registry（GHCR / ACR / ECR / Harbor）"]
    REG -->|按摘要拉取| TARGET["可选预发与生产"]
    SPP <-->|CAS 部署、Pod 重启与健康/自定义验收| TARGET
    SPP -->|分级告警与审批卡片| IM["Slack / 飞书 / 钉钉 / 企业微信"]
    SPP <-->|可选审查与修复| MODEL["配置的模型（可选）"]
    SPP <--> PV[("持久化存储<br/>检查点、幂等账本、可查看证据")]
```

控制器重启后会从持久化存储恢复等待中的任务；调整 `operator_ids`、`poll_seconds`、通知渠道等运维参数不会中断在途发布。[架构和审批规则](docs/architecture.md)

[Helm 设置](charts/software-production-pipeline/README.md) · [演练清单](docs/acceptance.md) · [问题反馈](https://github.com/dygod18/software-production-pipeline/issues) · [MIT 许可证](LICENSE)

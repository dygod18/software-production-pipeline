# Software Production Pipeline

[简体中文](README.zh-CN.md) · [Releases](https://github.com/dygod18/software-production-pipeline/releases)

Open a PR and stop babysitting releases. Software Production Pipeline notifies you via **Slack, Feishu, DingTalk, WeCom, or generic webhooks** alongside **GitHub PR comments** only when action is needed (ready to merge, production approval, failure alerts, verified completion). Authorized operators can act in the console or directly on the PR via `/spp approve <digest>`, `/spp retry`, or `/spp rollback`.

**Fast, incremental adoption:**
- **Run locally in minutes**: `spp init` generates a minimal config and automatically uses your local `~/.kube/config`. Deploy via Helm when ready for shared cluster operation.
- **No all-or-nothing lock-in**: both `staging` and `model` (AI review/repair) are **optional**. Use either the bundled managed workflow or your existing GitHub Actions checks (`ci_mode: "external"`), and allow any trusted OCI registry (GHCR, ACR, ECR, Harbor, etc.).
- **Built for unattended confidence**: GitHub Webhook ingestion (no missed fast-merges), per-environment deployment serialization, continuous observation monitoring (HTTP probe + Pod restart delta + pluggable external verifier webhook), instant failure alerts with optional auto-rollback, graceful superseding on newer releases, and audited Retry / Override / baseline rollback controls.

**[Install and run your first release](docs/quickstart.md)** · [Try the Hello example](examples/hello)

## Console preview

![Release Console Overview](docs/assets/console-overview.png)

<details open>
<summary><strong>Production approval &amp; Checks &amp; Diagnostics</strong> (AI review, test counts, staging health, and inspectable evidence)</summary>

![Production Approval and Diagnostics](docs/assets/console-run-approval.png)

</details>

<details>
<summary><strong>Observation failure diagnostics &amp; one-click rollback</strong> (Pod restart delta detection, Retry, and baseline rollback)</summary>

![Failure Recovery and Rollback](docs/assets/console-run-recovery.png)

</details>

<details>
<summary><strong>Connections &amp; preflight checks</strong> (External/managed CI mode, live health verification, and optional model)</summary>

![Connections and Preflight](docs/assets/console-connections.png)

</details>

## Quick start (local)

```sh
pip install -e .
spp init --output config.local.json
spp doctor --config config.local.json
spp serve --config config.local.json
```

## Release workflow

```mermaid
flowchart TD
    OPEN["Open a PR (Webhook / poll)"] --> REVIEW["Optional AI review & pre-merge tests"]
    REVIEW -->|PR comment + IM notice| MERGE["Merge in GitHub"]
    REVIEW -->|Blocked| STOP["Alert with diagnostics (Retry / Override)"]
    MERGE --> TEST["Verify exact merged commit"]
    TEST -->|Pass| STAGE["Build/resolve digest & optional staging check"]
    STAGE -->|Approval notice| APPROVE["Approve in console or /spp approve"]
    APPROVE --> PROD["Queued CAS deploy of exact image digest"]
    PROD --> HEALTH["Immediate check + continuous observation (restarts/HTTP/verifier)"]
    HEALTH -->|Pass| DONE["Notify release verified"]
    HEALTH -->|Degraded| ALERT["Critical alert + manual/auto rollback"]
    TEST -->|Confirmed test regression| FIX["Diagnose, patch and test the repair"]
    FIX -->|Pass| DRAFT["Open a draft fix PR"]
    FIX -->|No verified repair| STOP
    DRAFT --> READY["Mark the draft ready in GitHub"]
    READY --> REVIEW
    classDef human fill:#dbeafe,color:#172554,stroke:#3b82f6
    class OPEN,MERGE,APPROVE,READY human
```

## Architecture

```mermaid
flowchart LR
    OP["Operator (Console / IM / PR commands)"] --> SPP["SPP controller (local or K8s)"]
    SPP <-->|Webhooks, PRs and CI evidence| GH["GitHub App and Actions"]
    GH -->|Publish image| REG["OCI Registry (GHCR / ACR / ECR / Harbor)"]
    REG -->|Pull by digest| TARGET["Optional staging & production"]
    SPP <-->|CAS deploy, Pod restarts & health/verifier checks| TARGET
    SPP -->|Tiered alerts & approval cards| IM["Slack / Feishu / DingTalk / WeCom"]
    SPP <-->|Optional review & repair| MODEL["Configured model (optional)"]
    SPP <--> PV[("Persistent store<br/>Checkpoints, action ledger, inspectable evidence")]
```

The controller resumes waiting runs after restart, and operational config updates (`operator_ids`, `poll_seconds`, notification webhooks) never invalidate in-flight runs. [Architecture and approval rules](docs/architecture.md)

[Helm settings](charts/software-production-pipeline/README.md) · [Rehearsal checklist](docs/acceptance.md) · [Report an issue](https://github.com/dygod18/software-production-pipeline/issues) · [MIT license](LICENSE)

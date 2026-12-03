# Software Production Pipeline

[简体中文](README.zh-CN.md) · [Releases](https://github.com/dygod18/software-production-pipeline/releases)

Open a PR and let GitHub tell you when to act. Software Production Pipeline comments when the PR is ready to merge, when production needs approval, and when there’s a release result. Subscribe to the PR to receive GitHub notifications for these comments.

**Two actions after opening the PR.** Merge in GitHub and approve production in the console. The pipeline tests the merged commit, verifies staging, and promotes the same image digest to production. It checks production immediately and again after the observation window.

Connect a GitHub Cloud repository, your staging and production Kubernetes Deployments, and a compatible model endpoint. The controller runs in your cluster. **[Install and run your first release](docs/quickstart.md)** · [Try the Hello example](examples/hello)

## Release workflow

```mermaid
flowchart TD
    OPEN["Open a PR"] --> REVIEW["AI review and pre-merge tests"]
    REVIEW -->|Ready to merge comment| MERGE["Merge in GitHub"]
    REVIEW -->|Blocked| STOP["Needs attention"]
    MERGE --> TEST["Test the exact merged commit"]
    TEST -->|Pass| STAGE["Build the image and verify staging"]
    STAGE -->|Approval comment| APPROVE["Approve production in the console"]
    APPROVE --> PROD["Deploy the same image digest"]
    PROD --> HEALTH["Check production now and after the observation window"]
    HEALTH -->|Pass| DONE["Post the release result"]
    TEST -->|Confirmed test regression| FIX["Diagnose, patch and test the repair"]
    FIX -->|Pass| DRAFT["Open a draft fix PR"]
    FIX -->|No verified repair| STOP
    DRAFT --> READY["Mark the draft ready in GitHub"]
    READY --> REVIEW
    classDef human fill:#dbeafe,color:#172554,stroke:#3b82f6
    class OPEN,MERGE,APPROVE,READY human
```

If the pipeline opens a tested fix draft, mark it ready in GitHub to start its own release run. The run report records the commit, tests, image digest, approval and health checks.

## Architecture

```mermaid
flowchart LR
    OP["Operator in the web console"] --> SPP["SPP controller in Kubernetes"]
    SPP <-->|PRs, comments and CI evidence| GH["GitHub App and Actions"]
    GH -->|Publish image| REG["GHCR"]
    REG -->|Pull by digest| TARGET["Staging and production"]
    SPP <-->|Deploy image, verify rollout and HTTP health| TARGET
    SPP <-->|Review and repair with selected code and evidence| MODEL["Configured model"]
    SPP <--> PV[("Persistent volume<br/>Checkpoints, action records, evidence")]
```

The controller resumes waiting runs from its persistent volume after a restart. [Architecture and approval rules](docs/architecture.md)

[Helm settings](charts/software-production-pipeline/README.md) · [Rehearsal checklist](docs/acceptance.md) · [Report an issue](https://github.com/dygod18/software-production-pipeline/issues) · [MIT license](LICENSE)

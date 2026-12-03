# Software Production Pipeline

[English](README.md) · [发行版本](https://github.com/dygod18/software-production-pipeline/releases) · [问题反馈](https://github.com/dygod18/software-production-pipeline/issues)

一套可自托管的软件生产流水线。接入自己的 GitHub 仓库、两套 Kubernetes 环境和模型端点，就能复用从 PR 审查、合并后验证到生产发布的流程。GitHub Actions 构建实际合并的提交，预发验收后，由人工审批把同一个 GHCR 镜像摘要晋级到生产。

## 主要能力

- **预发和生产使用同一份制品。** 控制器核对两套环境实际运行的 Pod 镜像和 HTTP 健康状态。运行报告记录生产的即时检查和延迟检查。
- **生成经过测试的修复草稿。** 流水线复现具体的应用测试失败后，可以生成范围受限的修复。可信 CI 通过后才会创建草稿 PR，标记为待评审后会启动关联运行。
- **发布过程可追溯。** 控制台显示 PR、合并提交、测试、镜像摘要、审批与部署记录。控制器状态保存在 Kubernetes 持久卷。

## 快速开始

### 1. 准备仓库、环境和模型

| 接入项 | 要求 |
| --- | --- |
| GitHub 与 GHCR | 每个控制器连接一个 GitHub Cloud 仓库，开启 Actions 和 GHCR 发布。流水线处理同仓库分支发往默认分支的 PR。仓库根目录需要 `Dockerfile`，包含名为 `test` 的阶段和可运行的最终阶段。测试容器在无网络条件下运行，必须成功退出，并写出至少含一条已执行用例的有效 JUnit XML 至 `/tmp/spp-junit.xml`。 |
| Kubernetes | 准备 `kubectl` 可访问的集群、支持 OCI 的 Helm 3，以及用于控制器状态的默认 StorageClass 或已有 PVC。提前部署预发和生产的 Deployment、可用的基线镜像，以及控制器可访问的 HTTP 健康地址。两套环境使用同一架构，对应构建平台 `linux/amd64` 或 `linux/arm64`。如果应用镜像在私有 GHCR 包中，为目标工作负载配置镜像拉取凭据。 |
| 模型 | 使用兼容 Chat Completions 的 API，支持 `response_format: {"type":"json_object"}`。提供包含 API 前缀的基础地址（如 `/v1`）、模型名和 API Key。控制器会向这个端点发送选定的代码差异、源码和测试证据。 |

首次试跑可以使用 [Hello 示例](examples/hello) 和[私有仓演练清单](docs/acceptance.md)。应用示例清单前需要先填入基线镜像摘要。

### 2. 创建并安装 GitHub App

1. 为控制器创建 GitHub App。本地试跑的回调地址填 `http://127.0.0.1:8080/auth/github/callback`。团队共用控制台时，使用 HTTPS 地址和相同回调路径，并将 `public_url` 设置为该 HTTPS 站点地址。控制器通过轮询读取 GitHub，可以关闭 App 的 Webhook。
2. 授予仓库权限 **Metadata**（只读）、**Actions**、**Contents**、**Pull requests**、**Workflows**（读写）。将 App 仅安装到准备接入的仓库。
3. 记录 App ID、Installation ID、Client ID，并生成 App 私钥和 Client Secret。控制台操作者需要仓库管理员权限，且其 GitHub 数字用户 ID 要写入 `operator_ids`。如果已登录 GitHub CLI，可以用 `gh api user --jq .id` 查询当前账号的 ID。

### 3. 配置并安装控制器

控制器镜像 `ghcr.io/dygod18/software-production-pipeline:0.1.0` 和 Helm Chart 均可公开拉取。克隆发行版本以取得对应的[配置模板](config.example.json)。

```sh
git clone --branch v0.1.0 --single-branch https://github.com/dygod18/software-production-pipeline.git spp-v0.1.0
spp_config_dir=$(mktemp -d)
cp spp-v0.1.0/config.example.json "$spp_config_dir/config.json"
```

编辑 `$spp_config_dir/config.json`，填入 GitHub App、操作者、模型和两套环境的实际配置。把 App 私钥保存到 `$spp_config_dir/github-app.pem`、Client Secret 保存到 `$spp_config_dir/github-client-secret`、模型 API Key 保存到 `$spp_config_dir/model-api-key`。两个单行凭据文件末尾不要加换行。这些文件在 Git 仓库外保存。

```sh
kubectl create namespace spp
kubectl -n spp create secret generic spp-config \
  --from-file=config.json="$spp_config_dir/config.json"
kubectl -n spp create secret generic spp-credentials \
  --from-file=SPP_GITHUB_PRIVATE_KEY="$spp_config_dir/github-app.pem" \
  --from-file=SPP_GITHUB_CLIENT_SECRET="$spp_config_dir/github-client-secret" \
  --from-file=SPP_MODEL_API_KEY="$spp_config_dir/model-api-key"
```

将下面的内容保存为 `$spp_config_dir/values.yaml`。把两套环境的 Namespace 和 Deployment 名称改成与 JSON 一致。使用已有 PVC 时，再设置 `persistence.existingClaim`。

```yaml
config:
  existingSecret: spp-config
secrets:
  environmentSecret: spp-credentials
access:
  environments:
    staging:
      namespace: hello-staging
      deployment: hello
    production:
      namespace: hello-production
      deployment: hello
```

```sh
helm upgrade --install spp oci://ghcr.io/dygod18/charts/software-production-pipeline \
  --version 0.1.0 --namespace spp --values "$spp_config_dir/values.yaml"
kubectl -n spp rollout status deployment/spp-spp --timeout=5m
kubectl -n spp port-forward svc/spp-spp 8080:8080
```

### 4. 跑通第一次发布

1. 打开 `http://127.0.0.1:8080`，选择 **Continue with GitHub**。进入 **Connections**，用 **Open setup pull request** 创建工作流安装 PR。在 GitHub 上审核并合并，然后点击 **Run preflight** 检查仓库、环境和模型。
2. 在接入的仓库里，从同仓库分支向默认分支提交应用 PR。在控制台确认模型审查和合并前测试结果，再按你的 GitHub 分支规则完成合并。
3. 等待合并后测试、GHCR 构建和预发部署。核对镜像摘要，在控制台批准生产发布，并在运行报告中检查即时健康和延迟观测。仅在演练时，可在安装前把 `policy.observation_seconds` 设为 `60` 秒。默认值为 `86400` 秒（24 小时）。

控制器更新指定 Deployment 中的容器镜像并记录审批。需要关闭自动生成修复时，将 `policy.fix_rounds` 设为 `0`。

## 文档与开发

- [Helm 配置和升级](charts/software-production-pipeline/README.md)
- [架构和决策边界](docs/architecture.md)
- [真实接入演练清单](docs/acceptance.md)

本地开发使用 Python 3.11 或更高版本，CI 使用 Python 3.12。

```sh
python -m pip install -e '.[dev]'
python -m pytest
helm lint --strict ./charts/software-production-pipeline
spp --help
```

用 [GitHub Issues](https://github.com/dygod18/software-production-pipeline/issues) 提交问题和改进建议。项目采用 [MIT 许可证](LICENSE)。

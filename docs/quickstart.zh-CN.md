# 跑通第一次发布

[English](quickstart.md) · [项目 README](../README.zh-CN.md)

用 Hello 示例从空 GitHub 仓库开始，跑到生产审批和验收。如果你的仓库和两套 Deployment 已符合要求，直接进入[接入和安装控制器](#接入和安装控制器)。

## 开始前

- GitHub Cloud 账号须能创建私有演练仓库、GitHub App 和带 `read:packages` 权限的 classic PAT。仓库开启 GitHub Actions，并有适合所选架构的运行器。
- 准备可用于演练的 Kubernetes 上下文，以及创建 Namespace、工作负载、Secret 和命名空间级 RBAC 的权限。控制器需要动态 StorageClass 或已有 PVC。两套环境使用相同架构的节点。请使用演练环境和未占用的命名空间。
- 准备兼容 Chat Completions 的 API 地址、模型名和 API Key。模型端点须支持 JSON 对象响应。控制器会发送选定的代码差异、源码和测试证据。
- 执行示例命令需要 `git`、`gh`、`kubectl`、支持 OCI 的 Helm 3 和 Python 3。用 `gh auth login` 登录并配置 GitHub 的 Git 鉴权。账号须能推送工作流文件。如果 GitHub CLI 凭据缺少该权限，用 `gh auth refresh --hostname github.com --scopes workflow` 补充。 [GitHub CLI 登录](https://cli.github.com/manual/gh_auth_login) · [Helm OCI 支持](https://helm.sh/docs/topics/registries/)

如果接入已有应用，先在默认分支的仓库根目录放置 `Dockerfile`，需要名为 `test` 的阶段和可运行的最终阶段。测试容器在无网络条件下运行，必须成功退出，并在 `/tmp/spp-junit.xml` 生成至少包含一个已执行用例的有效 JUnit 报告。控制器处理同仓库分支发往默认分支的 PR。

## 创建 Hello 演练仓库

本指南的控制器 Chart 和托管工作流使用同一版本。在同一个终端执行下面的代码块。替换仓库所有者和 Kubernetes 上下文。构建平台要与两套工作负载一致，选 `linux/amd64` 或 `linux/arm64`。

```sh
spp_trial_repo='YOUR-OWNER/spp-hello-trial'
spp_context='YOUR-TRIAL-CONTEXT'
spp_platform='linux/amd64'
spp_version='0.1.1'
kubectl config get-contexts
kubectl --context "$spp_context" get nodes -L kubernetes.io/arch

umask 077
spp_trial_dir=$(mktemp -d)
spp_app_dir="$spp_trial_dir/hello"
spp_config_dir="$spp_trial_dir/private"
mkdir -p "$spp_app_dir/.github/workflows" "$spp_config_dir"

git clone --branch "v$spp_version" --single-branch \
  https://github.com/dygod18/software-production-pipeline.git "$spp_trial_dir/spp"
spp_release_dir="$spp_trial_dir/spp"
cp "$spp_release_dir/examples/hello/Dockerfile" "$spp_app_dir/"
cp -R "$spp_release_dir/examples/hello/src" "$spp_release_dir/examples/hello/tests" "$spp_app_dir/"
cp "$spp_release_dir/src/spp/templates/software-production.yml" "$spp_app_dir/.github/workflows/"

git -C "$spp_app_dir" init -b main
git -C "$spp_app_dir" add Dockerfile src tests .github/workflows/software-production.yml
git -C "$spp_app_dir" commit -m 'Set up Hello for the release pipeline'
gh repo create "$spp_trial_repo" --private --source "$spp_app_dir" --remote origin --push
```

Hello 应用在 8000 端口提供 `/health`。上面的命令也会把该控制器版本对应的工作流放进演练仓库的默认分支。[GitHub CLI 建仓](https://cli.github.com/manual/gh_repo_create)

## 发布基线镜像

安装控制器之前，在 GitHub 里直接跑一次托管工作流。工作流使用自己的 GitHub 令牌发布第一份镜像，无需本机 Docker 构建器，也无需额外配置仓库写权限凭据。

```sh
spp_default_branch=$(gh repo view "$spp_trial_repo" --json defaultBranchRef --jq '.defaultBranchRef.name')
spp_seed_sha=$(git -C "$spp_app_dir" rev-parse HEAD)
spp_operation=$(python3 -c 'import secrets; print(secrets.token_hex(32))')
spp_run_title="spp-publish-$spp_operation-$spp_seed_sha"

gh workflow run software-production.yml --repo "$spp_trial_repo" --ref "$spp_default_branch" \
  --raw-field "source_sha=$spp_seed_sha" --raw-field "operation=$spp_operation" \
  --raw-field mode=publish --raw-field "platform=$spp_platform"
```

等待运行出现在 Actions。下面的命令用本次触发的完整标题定位运行。如果输出为空，稍后只重跑查询，无需再次触发工作流。

```sh
spp_baseline_run=$(gh run list --repo "$spp_trial_repo" --workflow software-production.yml \
  --event workflow_dispatch --limit 30 --json databaseId,displayTitle \
  --jq '.[] | select(.displayTitle == "'"$spp_run_title"'") | .databaseId')
printf '%s\n' "$spp_baseline_run"
```

拿到单个运行 ID 后，等待成功并下载构建回执。

```sh
gh run watch "$spp_baseline_run" --repo "$spp_trial_repo" --exit-status
spp_attempt=$(gh api "repos/$spp_trial_repo/actions/runs/$spp_baseline_run" --jq .run_attempt)
gh run download "$spp_baseline_run" --repo "$spp_trial_repo" \
  --name "spp-receipt-$spp_attempt" --dir "$spp_config_dir/baseline-receipt"

spp_baseline_image=$(python3 - "$spp_config_dir/baseline-receipt/receipt.json" "$spp_trial_repo" "$spp_seed_sha" "$spp_platform" "$spp_operation" <<'PY'
import json
import re
import sys
from pathlib import Path

path, repository, revision, platform, operation = sys.argv[1:]
record = json.loads(Path(path).read_text())
image = record.get("image", "")
prefix = re.escape(f"ghcr.io/{repository.lower()}@sha256:")
if (
    record.get("repository", "").lower() != repository.lower()
    or record.get("source_sha") != revision
    or record.get("platform") != platform
    or record.get("mode") != "publish"
    or record.get("action_id") != operation
    or not re.fullmatch(prefix + r"[a-f0-9]{64}", image)
):
    raise SystemExit("The receipt does not match the trial repository, commit, platform, or digest.")
print(image)
PY
)
printf '%s\n' "$spp_baseline_image"
```

取回执中的 `image` 字段，它指向所选平台可运行的镜像清单。[GitHub CLI 触发工作流](https://cli.github.com/manual/gh_workflow_run) · [GitHub CLI 下载产物](https://cli.github.com/manual/gh_run_download)

## 启动两套 Hello 工作负载

GHCR 新建的包默认为私有。为有该演练镜像读取权限的账号创建 classic PAT，将它保存到 `$spp_config_dir/ghcr-read-token`。组织要求 SSO 时，为令牌授权对应组织。将 `spp_pull_user` 设为令牌持有人的 GitHub 登录名。Kubernetes 节点使用该凭据拉取应用镜像。[GHCR 鉴权](https://docs.github.com/en/packages/working-with-a-github-packages-registry/working-with-the-container-registry#authenticating-to-the-container-registry)

```sh
spp_pull_user='YOUR-GITHUB-LOGIN'
python3 - "$spp_config_dir/ghcr-read-token" "$spp_pull_user" > "$spp_config_dir/ghcr-auth.json" <<'PY'
import base64
import json
import sys
from pathlib import Path

token_file, username = sys.argv[1:]
token = Path(token_file).read_text().strip()
if not token:
    raise SystemExit("The GHCR read token file is empty.")
auth = base64.b64encode(f"{username}:{token}".encode()).decode()
print(json.dumps({"auths": {"ghcr.io": {"auth": auth}}}))
PY

python3 - "$spp_release_dir/examples/hello/workload.yaml" "$spp_baseline_image" > "$spp_config_dir/hello.yaml" <<'PY'
import re
import sys
from pathlib import Path

path, image = sys.argv[1:]
if not re.fullmatch(r"ghcr\.io/[a-z0-9._/-]+@sha256:[a-f0-9]{64}", image):
    raise SystemExit("A pinned GHCR baseline image is required.")
workload = Path(path).read_text()
workload = workload.replace("__BASELINE_IMAGE_DIGEST__", image, 1)
workload = workload.replace("      containers:\n", "      imagePullSecrets:\n        - name: hello-ghcr-pull\n      containers:\n", 1)
print(workload, end="")
PY

for spp_namespace in hello-staging hello-production; do
  kubectl --context "$spp_context" create namespace "$spp_namespace" &&
  kubectl --context "$spp_context" -n "$spp_namespace" create secret generic hello-ghcr-pull \
    --type=kubernetes.io/dockerconfigjson --from-file=.dockerconfigjson="$spp_config_dir/ghcr-auth.json" &&
  kubectl --context "$spp_context" -n "$spp_namespace" apply -f "$spp_config_dir/hello.yaml" &&
  kubectl --context "$spp_context" -n "$spp_namespace" rollout status deployment/hello --timeout=5m || break
done
```

等两套 Deployment 均成功后再继续。如果接入自己的应用，使用已有的基线镜像和工作负载，并确认控制器可以访问健康检查地址。

## 接入和安装控制器

### 创建 GitHub App

本地端口转发演练的回调地址使用 `http://127.0.0.1:8080/auth/github/callback`。团队共享控制台时使用 HTTPS 地址，回调路径保持一致。控制器通过轮询读取 GitHub，App 的 Webhook 可以关闭。

授予仓库权限 **Metadata**（只读），以及 **Actions**、**Contents**、**Pull requests**、**Workflows**（读写）。仅将 App 安装到目标仓库。记录 App ID、Installation ID 和 Client ID，再生成 App 私钥与 Client Secret。控制台操作者须有仓库管理员权限，且数字用户 ID 要列入 `operator_ids`。用 `gh api user --jq .id` 查看已登录用户的 ID。[创建 GitHub App](https://docs.github.com/en/apps/creating-github-apps/registering-a-github-app/registering-a-github-app)

### 填写配置和创建 Secret

如果跳过了 Hello 步骤，把 `spp_context` 设为自己的目标上下文、`spp_version` 设为 `0.1.1`，并将 `spp_release_dir` 设为该发行标签的检出目录。用 `mktemp -d` 创建私有的 `spp_config_dir`。

```sh
cp "$spp_release_dir/config.example.json" "$spp_config_dir/config.json"
```

填写 GitHub App 和操作者配置。将 `repository.repository` 和 `repository.platform` 改成目标仓库和平台。`model.base_url` 填 API 前缀，例如 `https://your-provider.example/v1`，控制器会追加 `/chat/completions`。`model.name` 填对应模型名。Hello 演练可保留示例中的命名空间、目标容器 `web` 和 `/health` 地址，在启动前将 `policy.observation_seconds` 设为 `60`。默认值为 24 小时。接入自己的应用时填写实际工作负载和所需观测时间。

将 App 私钥保存为 `$spp_config_dir/github-app.pem`、Client Secret 保存为 `$spp_config_dir/github-client-secret`、模型 API Key 保存为 `$spp_config_dir/model-api-key`。两个单行凭据文件末尾不要加换行。

```sh
kubectl --context "$spp_context" create namespace spp
kubectl --context "$spp_context" -n spp create secret generic spp-config \
  --from-file=config.json="$spp_config_dir/config.json"
kubectl --context "$spp_context" -n spp create secret generic spp-credentials \
  --from-file=SPP_GITHUB_PRIVATE_KEY="$spp_config_dir/github-app.pem" \
  --from-file=SPP_GITHUB_CLIENT_SECRET="$spp_config_dir/github-client-secret" \
  --from-file=SPP_MODEL_API_KEY="$spp_config_dir/model-api-key"
```

将以下内容保存为 `$spp_config_dir/values.yaml`。接入自己的工作负载时，两套 Namespace 和 Deployment 需与 JSON 一致。使用已有 PVC 时设置 `persistence.existingClaim`。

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
helm --kube-context "$spp_context" upgrade --install spp \
  oci://ghcr.io/dygod18/charts/software-production-pipeline \
  --version "$spp_version" --namespace spp --values "$spp_config_dir/values.yaml"
kubectl --context "$spp_context" -n spp rollout status deployment/spp-spp --timeout=5m
printf '%s\n' "${spp_app_dir:-/path/to/your/repository}"
kubectl --context "$spp_context" -n spp port-forward service/spp-spp 8080:8080
```

打开 `http://127.0.0.1:8080`，选择 **Continue with GitHub**。进入 **Connections**，点击 **Run preflight**。Hello 仓库已安装工作流。接入已有仓库时，如果缺少工作流，就点 **Open setup pull request**，在 GitHub 审核合并，然后再跑预检。自 v0.1.1 起，预检也会访问两套环境实际的 HTTP 健康地址，并显示失败的检查项。接入检查通过后再创建演练 PR。共享控制台和凭据轮换见 [Helm Chart 文档](../charts/software-production-pipeline/README.md)。

## 发布一次小改动

保持端口转发运行。在另一个终端中从目标仓库的分支创建 PR。使用 Hello 示例时，把 `/path/to/hello` 换成启动端口转发前打印的仓库路径。

```sh
cd /path/to/hello
git switch -c trial/update-greeting
python3 - <<'PY'
from pathlib import Path

path = Path("src/app.py")
text = path.read_text()
old = "Hello from a verified release."
if old not in text:
    raise SystemExit("The expected Hello sample greeting was not found.")
path.write_text(text.replace(old, "Hello from a verified release, now checked end to end.", 1))
PY
git add src/app.py
git commit -m 'Update the Hello greeting'
git push -u origin HEAD
gh pr create --title 'Update the Hello greeting' --body 'Exercise the first release and production approval.'
```

1. 如果希望收到 GitHub 对新评论的提醒，在 PR 上订阅通知。自 v0.1.1 起，App 会把关键进度发到 PR 评论区。收到 **Ready to merge** 更新，并在控制台核对审查和合并前测试结果后，再按仓库分支规则合并。
2. 等待实际合并提交的测试、GHCR 构建和预发验证。核对镜像摘要，在控制台批准后晋级生产。
3. 打开运行报告，核对预发和生产的摘要一致，等生产即时检查和延迟观测通过。同一生产工作负载须有上一次成功发布后，回滚入口才可用。

如果没有创建运行，先去 **Connections** 检查默认分支上的托管工作流、根 Dockerfile 和三项接入。镜像拉取失败时核对包读取权限、工作负载命名空间中的拉取 Secret 和节点平台。[演练清单](acceptance.md)还包括恢复和验证修复 PR 的步骤。

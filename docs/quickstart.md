# Run your first release

[简体中文](quickstart.zh-CN.md) · [Project README](../README.md)

Follow the Hello trial from an empty GitHub repository to a production approval. If you already have a compatible repository and two working Deployments, skip to [Connect and install the controller](#connect-and-install-the-controller).

## Before you start

- A GitHub Cloud account that can create a private trial repository, a GitHub App, and a GitHub Packages classic PAT with `read:packages`. Your repository needs GitHub Actions enabled and runners for the architecture you choose.
- A Kubernetes context you can use for the trial, with permission to create namespaces, workloads, Secrets, and namespaced RBAC. The controller needs a dynamic StorageClass or an existing PVC. Both targets need nodes for the same architecture. Use a trial environment and unused namespace names.
- A Chat Completions-compatible API URL, model name, and API key. The provider must support JSON object responses. The controller sends selected source diffs, source files, and test evidence to this endpoint.
- `git`, `gh`, `kubectl`, Helm 3 with OCI support, and Python 3 for the sample preparation commands. Sign in with `gh auth login` and configure Git to authenticate to GitHub. The account must be able to push workflow files. When your GitHub CLI authentication lacks that scope, use `gh auth refresh --hostname github.com --scopes workflow`. [GitHub CLI authentication](https://cli.github.com/manual/gh_auth_login) · [Helm OCI registry support](https://helm.sh/docs/topics/registries/)

For an existing application, put a `Dockerfile` in the default branch at the root. It needs a stage named `test` and a runnable final stage. Tests run without network access. They must exit successfully and write a valid JUnit report with at least one executed test to `/tmp/spp-junit.xml`. The controller handles same-repository PRs targeting the default branch.

## Create the Hello trial repository

This guide uses the same version for the controller chart and bundled workflow. Run the blocks in the same shell. Replace the repository owner and Kubernetes context. Set the platform to match the workloads, either `linux/amd64` or `linux/arm64`.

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

The Hello app serves `/health` on port 8000. These commands put the exact workflow from the controller release on your trial repository's default branch. [GitHub CLI repository creation](https://cli.github.com/manual/gh_repo_create)

## Publish the baseline image

Run the managed workflow once directly from GitHub before installing the controller. This creates the first runnable image with the workflow's GitHub token and avoids setting up a local Docker builder or registry write credential.

```sh
spp_default_branch=$(gh repo view "$spp_trial_repo" --json defaultBranchRef --jq '.defaultBranchRef.name')
spp_seed_sha=$(git -C "$spp_app_dir" rev-parse HEAD)
spp_operation=$(python3 -c 'import secrets; print(secrets.token_hex(32))')
spp_run_title="spp-publish-$spp_operation-$spp_seed_sha"

gh workflow run software-production.yml --repo "$spp_trial_repo" --ref "$spp_default_branch" \
  --raw-field "source_sha=$spp_seed_sha" --raw-field "operation=$spp_operation" \
  --raw-field mode=publish --raw-field "platform=$spp_platform"
```

Wait for the run to appear in Actions. The command below selects the run with the exact title from the dispatch. If the ID is empty, retry the lookup without dispatching again.

```sh
spp_baseline_run=$(gh run list --repo "$spp_trial_repo" --workflow software-production.yml \
  --event workflow_dispatch --limit 30 --json databaseId,displayTitle \
  --jq '.[] | select(.displayTitle == "'"$spp_run_title"'") | .databaseId')
printf '%s\n' "$spp_baseline_run"
```

After the command returns one ID, wait for success and download its receipt.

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

Use the receipt's `image` value. It identifies the runnable platform manifest. [GitHub CLI workflow run](https://cli.github.com/manual/gh_workflow_run) · [GitHub CLI run download](https://cli.github.com/manual/gh_run_download)

## Start the two Hello workloads

New GHCR packages are private by default. Create a classic PAT for an account with read access to the trial image package, and save it as `$spp_config_dir/ghcr-read-token`. For an organization that uses SSO, authorize the token for that organization. Set `spp_pull_user` to the account that owns this PAT. The Kubernetes nodes use this credential to pull application images. [GitHub Container registry authentication](https://docs.github.com/en/packages/working-with-a-github-packages-registry/working-with-the-container-registry#authenticating-to-the-container-registry)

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

Continue after both Deployments report a successful rollout. For your own repository, use your existing baseline and workloads, and ensure their health URLs are reachable from the controller.

## Connect and install the controller

### Create a GitHub App

For the port-forwarded trial, register `http://127.0.0.1:8080/auth/github/callback` as the callback URL. A shared console needs an HTTPS origin with the same callback path. The controller polls GitHub. It can run with the App webhook turned off.

Give the App repository permissions **Metadata** (read) and **Actions**, **Contents**, **Pull requests**, and **Workflows** (read and write). Install the App only on your target repository. Record the App ID, installation ID, and client ID. Generate an App private key and a client secret. Console operators need repository admin access and a matching numeric user ID in `operator_ids`. Get the signed-in user's ID with `gh api user --jq .id`. [Creating a GitHub App](https://docs.github.com/en/apps/creating-github-apps/registering-a-github-app/registering-a-github-app)

### Configure and create Secrets

If you skipped the Hello steps, set `spp_context` to your target context, set `spp_version` to `0.1.1`, and set `spp_release_dir` to a checkout of that release tag. Create a private `spp_config_dir` with `mktemp -d`.

```sh
cp "$spp_release_dir/config.example.json" "$spp_config_dir/config.json"
```

Edit the copy using your App values and operator IDs. Set `repository.repository` and `repository.platform` to the target repo and platform. Set `model.base_url` to your API prefix, such as `https://your-provider.example/v1`, and set `model.name` to your model. The controller appends `/chat/completions`. For Hello, keep the example target names, container `web` and `/health` URLs, and set `policy.observation_seconds` to `60` before starting. The default is 24 hours. For your own application, fill in the actual target settings and use its intended observation interval.

Save the App private key to `$spp_config_dir/github-app.pem`, the client secret to `$spp_config_dir/github-client-secret`, and the model key to `$spp_config_dir/model-api-key`. Save the two single-line secrets without a trailing newline.

```sh
kubectl --context "$spp_context" create namespace spp
kubectl --context "$spp_context" -n spp create secret generic spp-config \
  --from-file=config.json="$spp_config_dir/config.json"
kubectl --context "$spp_context" -n spp create secret generic spp-credentials \
  --from-file=SPP_GITHUB_PRIVATE_KEY="$spp_config_dir/github-app.pem" \
  --from-file=SPP_GITHUB_CLIENT_SECRET="$spp_config_dir/github-client-secret" \
  --from-file=SPP_MODEL_API_KEY="$spp_config_dir/model-api-key"
```

Save this as `$spp_config_dir/values.yaml`. For your own workloads, match each namespace and Deployment to your config. Set `persistence.existingClaim` if using an existing PVC.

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

Open `http://127.0.0.1:8080` and choose **Continue with GitHub**. From **Connections**, use **Run preflight**. The Hello workflow is already installed. For an existing repository without it, choose **Open setup pull request**, review and merge the PR in GitHub, then run preflight again. From v0.1.1, preflight also checks the real HTTP health URL of each environment and reports which check needs attention. Fix any failing connection before opening the trial PR. For a shared console or to rotate credentials, see the [chart documentation](../charts/software-production-pipeline/README.md).

## Release a small change

Leave port forwarding running. In another terminal, open a PR from a branch in your connected repository. For the Hello trial, replace `/path/to/hello` with the repository path printed when you started port forwarding.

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

1. Subscribe to notifications on the GitHub PR if you want GitHub to notify you of new comments. From v0.1.1 the App posts release milestones to the PR. Wait for its **Ready to merge** update and check the review and pre-merge test in the console, then merge in GitHub under your branch rules.
2. Wait for tests of the actual merged commit, a GHCR build, and staging verification. Approve the proposed image digest in the console to proceed to production.
3. Open the run report and confirm staging and production have the same digest. Wait for both immediate and delayed production health. A previous successful release for the same production workload is required before rollback becomes available.

If the run does not start, check **Connections** for the exact managed workflow, the root Dockerfile, and all three providers. If a workload cannot pull its image, check package access, the namespace pull Secret and the runtime platform. The [rehearsal checklist](acceptance.md) covers recovery and the verified-repair path.

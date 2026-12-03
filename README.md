# Software Production Pipeline

[简体中文](README.zh-CN.md) · [Releases](https://github.com/dygod18/software-production-pipeline/releases) · [Issues](https://github.com/dygod18/software-production-pipeline/issues)

A self-hosted release pipeline that connects your GitHub repository, two Kubernetes environments, and a model endpoint. It reviews a pull request, verifies the exact merged commit in GitHub Actions, and promotes the same GHCR image digest from staging to production after a human approval.

## What you get

- **One artifact from staging to production.** The controller verifies the running Pod image and HTTP health in each environment. The run report records immediate and delayed production health.
- **A tested draft PR for a supported regression.** When managed CI reproduces a named application test failure, the controller can propose a bounded patch. It opens a draft only after trusted CI passes. Mark the draft ready for review to start a linked run.
- **A record you can inspect.** The console shows the PR, merge SHA, checks, image digest, approval, and deployment receipts. The controller stores its state on a Kubernetes persistent volume.

## Quick start

### 1. Prepare your repository, cluster, and model

| Connection | Requirements |
| --- | --- |
| GitHub and GHCR | One GitHub Cloud repository per controller, with Actions and GHCR publishing enabled. The pipeline watches same-repository PRs targeting the default branch. Put a `Dockerfile` at the repository root with a stage named `test` and a runnable final stage. The test container runs offline and must exit successfully and write valid JUnit XML with at least one executed test to `/tmp/spp-junit.xml`. |
| Kubernetes | A cluster reachable through `kubectl`, Helm 3 with OCI support, and a default StorageClass or an existing PVC for controller state. Provision staging and production Deployments separately, with a working baseline image, a Service or other reachable HTTP health URL, and the same node architecture in both targets. Set the application build platform to `linux/amd64` or `linux/arm64` accordingly. For a private application image on GHCR, configure registry pull credentials on the target workloads. |
| Model | A Chat Completions-compatible API that supports `response_format: {"type":"json_object"}`. Supply its base URL (including the API prefix, such as `/v1`), model name, and an API key. The controller sends selected diff, source, and test evidence to this endpoint. |

For a first trial, use the [Hello example](examples/hello) and the [rehearsal checklist](docs/acceptance.md). The example workload needs a baseline image digest before it can be applied.

### 2. Create and install a GitHub App

1. Create a GitHub App for the controller. Use `http://127.0.0.1:8080/auth/github/callback` as the callback URL for a local trial. For a shared console, use the same callback path on your HTTPS origin and set `public_url` to that origin. The controller polls GitHub, so you can turn off the App webhook.
2. Grant repository permissions **Metadata** (read), **Actions**, **Contents**, **Pull requests**, and **Workflows** (read/write). Install the App on the selected repository only.
3. Record the App ID, installation ID, and client ID. Generate an App private key and a client secret. Console operators need repository admin access and their numeric GitHub user IDs in `operator_ids`. If you use GitHub CLI, `gh api user --jq .id` returns the current account's ID.

### 3. Configure and install the controller

The controller image `ghcr.io/dygod18/software-production-pipeline:0.1.0` and Helm chart are public. Clone the release to get the matching [configuration template](config.example.json).

```sh
git clone --branch v0.1.0 --single-branch https://github.com/dygod18/software-production-pipeline.git spp-v0.1.0
spp_config_dir=$(mktemp -d)
cp spp-v0.1.0/config.example.json "$spp_config_dir/config.json"
```

Edit `$spp_config_dir/config.json` with your GitHub App, operator IDs, model and the two actual target workloads. Put your App private key in `$spp_config_dir/github-app.pem`, client secret in `$spp_config_dir/github-client-secret`, and model key in `$spp_config_dir/model-api-key`. Save the two single-line secrets without a trailing newline. Keep these files outside your Git checkout.

```sh
kubectl create namespace spp
kubectl -n spp create secret generic spp-config \
  --from-file=config.json="$spp_config_dir/config.json"
kubectl -n spp create secret generic spp-credentials \
  --from-file=SPP_GITHUB_PRIVATE_KEY="$spp_config_dir/github-app.pem" \
  --from-file=SPP_GITHUB_CLIENT_SECRET="$spp_config_dir/github-client-secret" \
  --from-file=SPP_MODEL_API_KEY="$spp_config_dir/model-api-key"
```

Save the following as `$spp_config_dir/values.yaml`. Change both namespace and Deployment pairs to match your JSON. For an existing PVC, also set `persistence.existingClaim`.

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

### 4. Run the first release

1. Open `http://127.0.0.1:8080` and choose **Continue with GitHub**. From **Connections**, use **Open setup pull request** to install the bundled workflow. Review and merge that PR in GitHub. Select **Run preflight** to check the repository, environments, and model.
2. Open an application PR from a branch in the connected repository. Check the model review and pre-merge test result in the console, then merge through GitHub under your branch rules.
3. Wait for the merged-commit tests, GHCR build, and staging rollout. Verify the image digest and approve production in the console. Check immediate and delayed health in the run report. For a rehearsal only, set `policy.observation_seconds` to `60` before installing. The default is `86400` seconds (24 hours).

The controller updates the selected Deployment container image and records the decision. Set `policy.fix_rounds` to `0` if you want to turn off generated repairs.

## Documentation and development

- [Helm configuration and updates](charts/software-production-pipeline/README.md)
- [Architecture and decision boundaries](docs/architecture.md)
- [Real-connector rehearsal checklist](docs/acceptance.md)

Use Python 3.11 or later to work on the controller. CI runs on Python 3.12.

```sh
python -m pip install -e '.[dev]'
python -m pytest
helm lint --strict ./charts/software-production-pipeline
spp --help
```

Report bugs and propose changes in [GitHub Issues](https://github.com/dygod18/software-production-pipeline/issues). The project uses the [MIT license](LICENSE).

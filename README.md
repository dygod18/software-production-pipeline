# Software Production Pipeline

Connect a GitHub repository, two Kubernetes targets, and a model endpoint. The pipeline reviews a proposed change, builds the merged revision, verifies staging, and promotes the same image to production after approval. An independently verified regression can produce a tested draft PR that goes back through the same pipeline.

## Supported first release

- One GitHub Cloud repository per controller. Same-repository PRs target the default branch.
- GitHub Actions runs the bundled workflow. A root Dockerfile supplies a `test` target and a final runnable image. Use its test command to produce JUnit XML at `/tmp/spp-junit.xml`.
- GHCR supplies the immutable application image. Both Kubernetes targets run the same Linux architecture, configured as `linux/amd64` or `linux/arm64`.
- A Kubernetes Deployment and HTTP health URL in each of two target namespaces. Provision the workloads and their registry pull credentials first.
- A Chat Completions-compatible model endpoint that supports JSON object responses. The configured endpoint receives source diff, bounded source files, and selected evidence. It never receives the controller's deployment identity.

## Install

After the controller image and chart are available, copy `config.example.json` to a private local file. Configure the three connections described below. Provide the JSON and the referenced credential environment variables as two Kubernetes Secrets in the controller namespace. A local development installation can build the image using the root Dockerfile and set its repository and tag below.

```sh
helm upgrade --install spp ./charts/software-production-pipeline \
  -n spp --create-namespace -f /path/to/private-values.yaml
kubectl -n spp port-forward svc/spp-spp 8080:8080
```

For the Helm values, set `image.repository` and either `image.tag` or `image.digest`, `config.existingSecret`, and `secrets.environmentSecret`. Set `access.environments.staging` and `access.environments.production` to the namespace and Deployment in each target. The chart starts with no workload-write roles until those targets are declared.

### Connect the repository

Create and install a GitHub App only on the selected repository. Give it repository permissions for metadata (read), Actions (read/write), contents (read/write), pull requests (read/write) and workflows (read/write). Its callback URL is `<public_url>/auth/github/callback`. Configure the App and installation identifiers, client ID, and Kubernetes Secret references. The HTTP console uses GitHub user authorization and the numeric user IDs listed in `operator_ids` for decisions. For loopback, `public_url` is `http://127.0.0.1:8080`. Use HTTPS for a non-loopback origin.

Open the Connections page and run Preflight. Use **Open setup PR** to add the exact bundled Actions workflow. Review and merge that workflow before opening an application PR. The controller requires that workflow on the default branch. Use the existing GitHub branch rules for merging code.

### Connect the environments

Set the namespace, Deployment, container name and internal HTTP health URL for each environment. The controller uses its in-cluster service account. Private GHCR applications need their own image pull Secret on the workloads. Preflight checks rollout reads and performs a dry-run update against each selected Deployment.

### Connect the model

Set the API base URL, model name and API-key environment variable. Preflight checks the model returns structured JSON. The external model is only called when the configured operator enables the relevant connection by supplying credentials.

## Release a change

1. Open a normal PR. The controller freezes its head and base, reviews the diff and starts the managed test workflow. Inspect the run before merging through GitHub.
2. The controller tests and builds the exact merged revision, then deploys its digest to staging, and observes the actual Pod images and the HTTP health check.
3. Open the production approval. Verify the pinned image and approve. The controller updates production and records rollout, immediate health and a fresh observation after the configured delay. Export the report from the run page.
4. A test failure demonstrated by the managed workflow can trigger a bounded patch to application sources. The controller pushes the repair to its own branch, reruns the trusted tests and only then opens a draft PR. Mark the draft ready for review to enter the main pipeline.

Recovery uses the action ledger to look up accepted builds and deployments after a disconnect. A manual rollback can restore a prior pipeline-verified image when production still matches the release being rolled back. The controller only changes the selected image; deployments that need changes to databases or other resources should arrange those independently.

See [the real-connector acceptance checklist](docs/acceptance.md) for the example and [the architecture](docs/architecture.md) for version, authority and evidence rules.

## Development

```sh
python -m pip install -e '.[dev]'
python -m pytest
helm lint --strict ./charts/software-production-pipeline
spp --help
```

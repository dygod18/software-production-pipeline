# Kubernetes installation

[Quick start](../../docs/quickstart.md) · [中文快速上手](../../docs/quickstart.zh-CN.md)

Install the published chart after creating the configuration and credential Secrets described in the quick start. The chart defaults to the public controller image matching the chart's app version.

```sh
helm upgrade --install spp oci://ghcr.io/dygod18/charts/software-production-pipeline \
  --version 0.1.1 --namespace spp --values "$spp_config_dir/values.yaml"
kubectl -n spp rollout status deployment/spp-spp --timeout=5m
kubectl -n spp port-forward svc/spp-spp 8080:8080
```

The namespace `spp` must contain both Secrets. The configuration Secret needs a key named `config.json` unless you set `config.key` to another key. The credential Secret provides the environment variables referenced in that JSON. For a locally built controller image, set `image.repository` and `image.tag`. To pin a digest, set `image.digest`. When working from a source checkout, the same Helm command also accepts `./charts/software-production-pipeline` as the chart path.

Set `access.environments.staging` and `access.environments.production` to match the namespace and Deployment pairs in your controller config. Provision each workload separately. The configuration also selects a container and a reachable HTTP health URL for each environment. Private application images need image pull credentials on the application workloads.

The chart grants Deployment patch access for the named targets and read access for rollout evidence. A cluster admission policy can further restrict which workload fields the service account may patch. Use a single-platform manifest for pipeline-managed application releases so the runtime Pod digest can be checked against the approved digest.

SQLite state and receipts live on a persistent volume. The chart uses one controller replica and recreates it during an update. Use the cluster's default StorageClass, set `persistence.storageClass`, or provide `persistence.existingClaim` in the controller namespace. Changes to existing Secrets require restarting the controller. For shared access, use an HTTPS reverse proxy and configure the matching public origin and GitHub App callback.

# Kubernetes installation

Install the chart with a published or locally loaded controller image. A default installation starts the sign-in page; configure the GitHub App before signing in with an empty configuration and no access to application Deployments.

```sh
helm install pipeline charts/software-production-pipeline \
  --namespace pipeline --create-namespace \
  --set image.repository=software-production-pipeline
kubectl -n pipeline port-forward svc/pipeline-spp 8080:8080
```

For connected environments, place the application config JSON in an existing Secret and provide any referenced environment variables through a second existing Secret in the controller namespace. Set the chart's `config.existingSecret`, `secrets.environmentSecret`, and `access.environments` entries. The namespaces and application Deployments must already exist. The application containers' registry pull credentials are configured on those workloads.

```yaml
image:
  repository: software-production-pipeline
config:
  existingSecret: pipeline-config
secrets:
  environmentSecret: pipeline-secrets
access:
  environments:
    staging:
      namespace: app-staging
      deployment: app
    production:
      namespace: app-production
      deployment: app
```

Configure the same Deployment and namespace for each connection in the controller configuration. Each connection also supplies its selected container name and HTTP health URL. Environment authorization is generated per namespace for the named Deployments and read-only rollout evidence. For cluster-enforced field restrictions, use a workload admission policy. The controller writes the approved immutable image and action metadata. A user with Deployment patch access outside the controller can still change a workload.

Use a single-platform manifest for the first deployment integration. Runtime evidence compares the reported Pod image digest with the approved digest. OCI indexes require a separate platform-manifest mapping to verify this evidence reliably.

SQLite state and receipts live on a single persistent volume. The chart intentionally uses one controller replica and recreates it during an update. Changes to existing Config Secrets or environment Secrets require restarting the controller. Route authenticated access through a trusted HTTPS reverse proxy for regular use.

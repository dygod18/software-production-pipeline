# Execution and authority

The release graph keeps one SQLite checkpoint per repository, pull request, source SHA, base SHA and policy fingerprint. The separate action ledger holds the stable operation identifier for writes. A resumed process looks up waiting or unknown operations before it can make another request. Artifact references point to content-addressed JSON.

The model emits review and repair suggestions under a JSON contract. The controller freezes the trusted workflow identity, validates actual Actions receipts, constrains repair paths, and requires a new trusted test run before allowing a draft fix PR. Build and test jobs receive no deployment credentials. The trusted publication job only loads image output from its own immutable workflow run.

A production approval binds the staging result, actual merged commit, deployable OCI digest, target baseline, and policy fingerprint. A compare-and-set update prevents deployment against a replaced or changed workload. The adapter requires an authoritative rollout and a health response bound to that workload; it refuses stale or mismatched evidence. Until delayed acceptance passes the release stays open.

Use one controller replica on a persistent volume. Preserve the configuration, checkpoint store, action ledger and artifacts together when backing up. Restart the controller with that same volume to resume known waits. Sessions are local to the process, so sign in again after restart.

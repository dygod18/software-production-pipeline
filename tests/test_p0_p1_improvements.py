from __future__ import annotations

import base64
import hashlib
import hmac
import io
import json
import textwrap
from unittest.mock import MagicMock, patch
from urllib.parse import urlencode
from wsgiref.util import setup_testing_defaults

import pytest

from spp.cli import main as cli_main
from spp.config import contract_policy_digest, load, normalize
from spp.github import GitHub, verify_webhook_signature
from spp.kubernetes import Kubernetes
from spp.notifications import Notifier, format_payload, parse_pr_command
from spp.pipeline import Pipeline
from spp.web import WebApp

from tests.test_pipeline import (
    BASE,
    FIXED,
    HEAD,
    IMAGE_A,
    IMAGE_B,
    IMAGE_C,
    MERGED,
    Clock,
    GitHubAdapter,
    KubernetesAdapter,
    ModelAdapter,
    config,
    merge,
    until,
)


ACR_IMAGE_A = "registry.cn-hangzhou.aliyuncs.com/acme/app@sha256:" + "1" * 64
ACR_IMAGE_B = "registry.cn-hangzhou.aliyuncs.com/acme/app@sha256:" + "2" * 64


class FakeNotifier:
    def __init__(self):
        self.webhooks = [{"type": "feishu", "url": "https://open.feishu.invalid/hook"}]
        self.events = []

    def configured_channels(self):
        return ["feishu"]

    def send(self, event):
        self.events.append(dict(event))
        return {"status": "SUCCEEDED", "delivered": 1, "errors": []}


# ---------------------------------------------------------------------------
# P0: Policy digest decoupling & incremental adoption (no model / no staging / multi-registry)
# ---------------------------------------------------------------------------

def test_operational_config_changes_do_not_block_inflight_runs(tmp_path):
    clock = Clock()
    github, kube, model = GitHubAdapter(), KubernetesAdapter(clock), ModelAdapter()
    cfg = config()
    pipe = Pipeline(cfg, tmp_path, github=github, kube=kube, model=model, clock=clock)
    merge(pipe, clock, github)
    approval = until(pipe, clock, "APPROVAL")
    pipe.close()

    # Change operational fields: add operator, change poll_seconds, observation_seconds, add webhook
    updated_cfg = {
        **cfg,
        "operator_ids": ["42", "99"],
        "public_url": "https://spp.example.com",
        "notifications": {"pr_comments": True, "pr_commands": True, "webhooks": [{"type": "slack", "url": "https://hooks.slack.invalid/a"}]},
        "policy": {**cfg["policy"], "poll_seconds": 15, "observation_seconds": 120, "observation_check_seconds": 30},
    }
    assert contract_policy_digest(normalize(cfg)) == contract_policy_digest(normalize(updated_cfg))

    restarted = Pipeline(updated_cfg, tmp_path, github=github, kube=kube, model=model, clock=clock)
    try:
        # New operator 99 can approve the in-flight run without it becoming BLOCKED
        restarted.decide(approval["id"], "99", "APPROVE", approval["wait"]["binding"])
        done = until(restarted, clock, "SUCCEEDED", attempts=40)
        assert done["phase"] == "SUCCEEDED"
    finally:
        restarted.close()


def test_minimal_adoption_without_model_without_staging_and_with_custom_registry(tmp_path):
    clock = Clock()
    github = GitHubAdapter()
    github.image = ACR_IMAGE_B
    kube = KubernetesAdapter(clock)
    kube.state["production"]["image"] = ACR_IMAGE_A

    cfg = {
        "repository": {
            "repository": "acme/example",
            "allowed_registries": ["registry.cn-hangzhou.aliyuncs.com/"],
        },
        "environments": {
            "production": {
                "namespace": "prod",
                "deployment": "example",
                "container": "web",
                "health_url": "https://example.invalid/health",
            }
        },
        "operator_ids": ["42"],
        "policy": {"poll_seconds": 1, "observation_seconds": 5, "action_timeout_seconds": 40},
    }
    pipe = Pipeline(cfg, tmp_path, github=github, kube=kube, model=None, clock=clock)
    try:
        kube.preflight = lambda: {"status": "SUCCEEDED", "production": {"status": "SUCCEEDED", "http_status": 200}}
        pre = pipe.preflight()
        assert pre["ok"] is True
        assert pre["model"]["ok"] is True

        until(pipe, clock, "AWAIT_MERGE")
        github.items[0].update(merged=True, merge_sha=MERGED)
        approval = until(pipe, clock, "APPROVAL")
        assert approval["image"] == ACR_IMAGE_B
        # Staging was never deployed
        assert kube.calls == []
        pipe.decide(approval["id"], "42", "APPROVE", approval["wait"]["binding"])
        done = until(pipe, clock, "SUCCEEDED")
        assert done["image"] == ACR_IMAGE_B
        assert kube.calls == [("production", ACR_IMAGE_B)]
    finally:
        pipe.close()


# ---------------------------------------------------------------------------
# P0: BYO-CI (external mode) & custom workflow flag
# ---------------------------------------------------------------------------

def test_external_ci_mode_consumes_github_check_runs_and_image_digest():
    class FakeGH(GitHub):
        def __init__(self, settings):
            super().__init__(settings, {})
            self.routes = {}

        def _api(self, method, path, body=None, *, accept=None):
            return self.routes[(method, path)]

    gh = FakeGH({
        "repository": "acme/service",
        "ci_mode": "external",
        "allowed_registries": ["registry.cn-hangzhou.aliyuncs.com/"],
    })
    gh.routes[("GET", "/repos/acme/service")] = {
        "id": 9, "full_name": "acme/service", "default_branch": "main", "archived": False,
    }
    disc = gh.discover()
    assert disc["managed_workflow_ready"] is True
    assert disc["dockerfile_ready"] is True
    assert disc["ci_mode"] == "external"

    assert gh.dispatch(HEAD, "op-1", publish=False)["status"] == "RUNNING"
    gh.routes[("GET", f"/repos/acme/service/commits/{HEAD}/check-runs?per_page=100")] = {
        "check_runs": [
            {"name": "unit-tests", "status": "completed", "conclusion": "success",
             "html_url": "https://github.com/acme/service/runs/1",
             "output": {"summary": f"Published {ACR_IMAGE_B}"}},
        ]
    }
    test_res = gh.inspect_build("op-1", HEAD, publish=False)
    assert test_res["status"] == "SUCCEEDED"
    pub_res = gh.inspect_build("op-2", HEAD, publish=True)
    assert pub_res["status"] == "SUCCEEDED"
    assert pub_res["image"] == ACR_IMAGE_B


# ---------------------------------------------------------------------------
# P0: Human recovery (OVERRIDE_REVIEW, RETRY) & pre-existing baseline rollback
# ---------------------------------------------------------------------------

def test_review_override_retry_and_first_release_baseline_rollback(tmp_path):
    clock = Clock()
    github, kube = GitHubAdapter(), KubernetesAdapter(clock)

    class BlockingModel(ModelAdapter):
        def review(self, **_):
            return {"verdict": "CHANGES_REQUESTED", "summary": "Potential null dereference in handler."}

    pipe = Pipeline(config(), tmp_path, github=github, kube=kube, model=BlockingModel(), clock=clock)
    try:
        blocked = until(pipe, clock, "BLOCKED")
        # PR comment includes actual AI review reason
        assert any("Potential null dereference" in body for _, body in github.notice_posts)
        assert "OVERRIDE_REVIEW" in blocked["recovery"]["actions"]
        assert "RETRY" in blocked["recovery"]["actions"]

        resumed = pipe.decide(blocked["id"], "42", "OVERRIDE_REVIEW", blocked["recovery"]["binding"])
        assert resumed["id"] != blocked["id"]
        assert resumed["phase"] == "PR_TEST"

        # Merge and push to production, then fail health check on the VERY FIRST release
        until(pipe, clock, "AWAIT_MERGE")
        github.items[0].update(merged=True, merge_sha=MERGED)
        approval = until(pipe, clock, "APPROVAL")
        assert approval["previous_stable"] == {"image": IMAGE_A, "source": "pre_existing_baseline"}

        kube.smoke = lambda env, img: {
            "status": "FAILED", "http_status": 503, "reason": "Health endpoint returned HTTP 503",
            "observed_at": clock().isoformat(), **kube.state[env],
        }
        pipe.decide(approval["id"], "42", "APPROVE", approval["wait"]["binding"])
        failed = until(pipe, clock, "FAILED")
        assert failed["rollback"]["actions"] == ["ROLLBACK"]
        assert "503" in github.notice_posts[-1][1]

        # Restore healthy smoke on previous baseline and trigger rollback
        kube.smoke = lambda env, img: {
            "status": "SUCCEEDED", "http_status": 200, "observed_at": clock().isoformat(), **kube.state[env],
        }
        rb = pipe.decide(failed["id"], "42", "ROLLBACK", failed["rollback"]["binding"])
        rolled = until(pipe, clock, "ROLLED_BACK")
        assert rolled["id"] == rb["id"]
        assert rolled["image"] == IMAGE_A
    finally:
        pipe.close()


# ---------------------------------------------------------------------------
# P0/P1: Kubeconfig loading, restart delta failure, pod diagnostics & external verifier
# ---------------------------------------------------------------------------

def test_kubernetes_kubeconfig_restart_delta_and_verifier(tmp_path):
    kubeconfig = tmp_path / "kubeconfig.yaml"
    kubeconfig.write_text(json.dumps({
        "current-context": "local",
        "contexts": [{"name": "local", "context": {"cluster": "c1", "user": "u1"}}],
        "clusters": [{"name": "c1", "cluster": {"server": "https://127.0.0.1:6443"}}],
        "users": [{"name": "u1", "user": {"token": "local-dev-token"}}],
    }), encoding="utf-8")

    kube = Kubernetes({
        "kubeconfig": str(kubeconfig),
        "production": {
            "namespace": "prod", "deployment": "api", "container": "app",
            "verify_webhook_url": "https://verifier.example.invalid/check",
            "max_restart_delta": 0,
        },
    }, {})
    assert kube._api_origin() == "https://127.0.0.1:6443"
    assert kube._token() == "local-dev-token"

    # Restart delta check triggers FAILED even before hitting external verifier
    with patch.object(kube, "observe", return_value={
        "status": "SUCCEEDED", "uid": "u1", "generation": 2, "image": IMAGE_B,
        "action_id": "act-1", "restart_count": 3, "pods": [],
    }):
        res = kube.smoke("production", IMAGE_B, baseline_restarts=1, check_kind="observation")
        assert res["status"] == "FAILED"
        assert "restart count increased by 2" in res["reason"].lower()

    # External verifier webhook decides PASS / FAIL
    with patch.object(kube, "observe", return_value={
        "status": "SUCCEEDED", "uid": "u1", "generation": 2, "image": IMAGE_B,
        "action_id": "act-1", "restart_count": 1, "pods": [],
    }), patch.object(kube, "_read", return_value={
        "metadata": {"uid": "u1", "generation": 2, "resourceVersion": "9", "annotations": {"spp.dev/action-id": "act-1"}},
        "spec": {"replicas": 1, "template": {"spec": {"containers": [{"name": "app", "image": IMAGE_B}]}}},
    }), patch.object(kube, "_run_verifier", return_value={"status": "FAILED", "summary": "Error rate 8.5% > 1%"}):
        res = kube.smoke("production", IMAGE_B, baseline_restarts=1, check_kind="observation")
        assert res["status"] == "FAILED"
        assert "8.5%" in res["reason"]


# ---------------------------------------------------------------------------
# P1: Continuous observation degradation + auto-rollback + graceful superseding + env lock
# ---------------------------------------------------------------------------

def test_observation_detects_mid_window_degradation_and_auto_rolls_back(tmp_path):
    clock = Clock()
    github, kube, model = GitHubAdapter(), KubernetesAdapter(clock), ModelAdapter()
    notifier = FakeNotifier()
    cfg = config()
    cfg["policy"].update({
        "observation_seconds": 3600,
        "observation_check_seconds": 60,
        "auto_rollback_on_failure": True,
    })
    pipe = Pipeline(cfg, tmp_path, github=github, kube=kube, model=model, notifier=notifier, clock=clock)
    try:
        merge(pipe, clock, github)
        approval = until(pipe, clock, "APPROVAL")
        assert any(e["milestone"] == "production_approval" for e in notifier.events)
        pipe.decide(approval["id"], "42", "APPROVE", approval["wait"]["binding"])
        obs = until(pipe, clock, "OBSERVATION")

        # Advance only 120s (far before 3600s) and simulate production degradation
        def failing_smoke(env, img, **_):
            if img == IMAGE_B:
                return {"status": "FAILED", "http_status": 500, "reason": "OOMKilled crash loop",
                        "observed_at": clock().isoformat(), **kube.state[env]}
            return {"status": "SUCCEEDED", "http_status": 200, "observed_at": clock().isoformat(), **kube.state[env]}

        kube.smoke = failing_smoke
        clock.advance(120)
        pipe.tick()
        assert pipe.get_run(obs["id"])["phase"] == "FAILED"
        assert any(e["severity"] == "critical" and "OOMKilled" in (e.get("detail") or "") for e in notifier.events)

        # Auto-rollback should have spawned and rolled back to IMAGE_A
        rolled = until(pipe, clock, "ROLLED_BACK")
        assert rolled["image"] == IMAGE_A
    finally:
        pipe.close()


def test_newer_production_release_gracefully_supersedes_old_observation(tmp_path):
    clock = Clock()
    github, kube, model = GitHubAdapter(), KubernetesAdapter(clock), ModelAdapter()
    cfg = config()
    cfg["policy"].update({"observation_seconds": 3600, "observation_check_seconds": 60})
    pipe = Pipeline(cfg, tmp_path, github=github, kube=kube, model=model, clock=clock)
    try:
        merge(pipe, clock, github)
        app1 = until(pipe, clock, "APPROVAL", number=1)
        pipe.decide(app1["id"], "42", "APPROVE", app1["wait"]["binding"])
        obs1 = until(pipe, clock, "OBSERVATION", number=1)

        # Ship PR #2 while PR #1 is still in 1h observation
        github.items.append({"number": 2, "head_sha": FIXED, "base_sha": MERGED, "title": "Second release"})
        github.image = IMAGE_C
        until(pipe, clock, "AWAIT_MERGE", number=2)
        github.items[1].update(merged=True, merge_sha="e" * 40)
        app2 = until(pipe, clock, "APPROVAL", number=2)
        pipe.decide(app2["id"], "42", "APPROVE", app2["wait"]["binding"])
        until(pipe, clock, "OBSERVATION", number=2)

        clock.advance(120)
        pipe.tick()
        assert pipe.get_run(obs1["id"])["phase"] == "SUPERSEDED"
    finally:
        pipe.close()


def test_staging_concurrency_lock_queues_second_release(tmp_path):
    clock = Clock()
    github, kube, model = GitHubAdapter(), KubernetesAdapter(clock), ModelAdapter()
    pipe = Pipeline(config(), tmp_path, github=github, kube=kube, model=model, clock=clock)
    try:
        # Hold PR #1 in STAGING_CHECK by making staging smoke inconclusive temporarily
        original_smoke = kube.smoke
        hold = {"active": True}

        def gated_smoke(env, img):
            if env == "staging" and hold["active"]:
                return {"status": "INCONCLUSIVE", "observed_at": clock().isoformat(), **kube.state[env]}
            return original_smoke(env, img)

        kube.smoke = gated_smoke
        merge(pipe, clock, github)
        until(pipe, clock, "STAGING_CHECK", number=1)

        # Admit and merge PR #2 while PR #1 still owns staging
        github.items.append({"number": 2, "head_sha": FIXED, "base_sha": MERGED, "title": "PR 2"})
        github.image = IMAGE_C
        until(pipe, clock, "AWAIT_MERGE", number=2)
        github.items[1].update(merged=True, merge_sha="e" * 40)
        queued = until(pipe, clock, "PREPARE_STAGING", number=2)
        clock.advance()
        pipe.tick()
        pr2 = pipe.get_run(queued["id"])
        assert pr2["phase"] == "PREPARE_STAGING"
        assert "Queued behind active staging deployment" in (pr2.get("problem") or "")
        # Staging image must still be PR #1's IMAGE_B
        assert kube.state["staging"]["image"] == IMAGE_B

        # Release PR #1 from staging; PR #2 should proceed cleanly
        hold["active"] = False
        until(pipe, clock, "APPROVAL", number=1)
        until(pipe, clock, "APPROVAL", number=2)
    finally:
        pipe.close()


# ---------------------------------------------------------------------------
# P1: PR commands, webhooks, multi-channel formatting, read-only viewer & CLI init
# ---------------------------------------------------------------------------

def test_pr_command_parser_and_operator_pr_approval(tmp_path):
    assert parse_pr_command("LGTM!\n/spp approve bbbbbbbb\n") == ("approve", "bbbbbbbb")
    assert parse_pr_command("```\n/spp approve bbbbbbbb\n```") is None
    assert parse_pr_command("> /spp approve bbbbbbbb") is None
    assert parse_pr_command("/spp rollback") == ("rollback", "")

    clock = Clock()
    github, kube, model = GitHubAdapter(), KubernetesAdapter(clock), ModelAdapter()
    comments = []
    github.list_pr_comments = lambda number: list(comments)
    cfg = config()
    cfg["notifications"] = {"pr_comments": True, "pr_commands": True, "webhooks": []}
    pipe = Pipeline(cfg, tmp_path, github=github, kube=kube, model=model, clock=clock)
    try:
        merge(pipe, clock, github)
        approval = until(pipe, clock, "APPROVAL")
        # Unauthorized user cannot approve
        comments.append({"id": "c1", "actor": "999", "login": "stranger", "body": f"/spp approve {'b' * 12}"})
        pipe.tick()
        assert pipe.get_run(approval["id"])["phase"] == "APPROVAL"
        # Authorized operator with wrong digest cannot approve
        comments.append({"id": "c2", "actor": "42", "login": "op", "body": "/spp approve deadbeef1234"})
        pipe.tick()
        assert pipe.get_run(approval["id"])["phase"] == "APPROVAL"
        # Authorized operator with matching digest prefix approves in place
        comments.append({"id": "c3", "actor": "42", "login": "op", "body": f"/spp approve {'b' * 12}"})
        pipe.tick()
        assert pipe.get_run(approval["id"])["phase"] in {"DEPLOY_PRODUCTION", "PRODUCTION_CHECK", "OBSERVATION"}
    finally:
        pipe.close()


def test_github_webhook_endpoint_verifies_signature_and_admits_fast_merged_pr(tmp_path):
    clock = Clock()
    github, kube, model = GitHubAdapter(), KubernetesAdapter(clock), ModelAdapter()
    secret = "top-secret-webhook"
    github.webhook_secret = lambda: secret
    cfg = config()
    cfg["public_url"] = "https://spp.example.test"
    pipe = Pipeline(cfg, tmp_path, github=github, kube=kube, model=model, clock=clock)
    app = WebApp(pipe)
    try:
        payload = json.dumps({
            "action": "closed",
            "repository": {"id": 123, "full_name": "acme/example", "default_branch": "main"},
            "pull_request": {
                "number": 77, "title": "Fast hotfix", "state": "closed", "merged": True, "draft": False,
                "merge_commit_sha": MERGED,
                "head": {"sha": HEAD, "ref": "hotfix", "repo": {"full_name": "acme/example"}},
                "base": {"sha": BASE, "ref": "main", "repo": {"full_name": "acme/example"}},
            },
        }).encode("utf-8")

        def send_webhook(sig):
            env = {}
            setup_testing_defaults(env)
            env.update(
                REQUEST_METHOD="POST", PATH_INFO="/webhooks/github",
                CONTENT_TYPE="application/json", CONTENT_LENGTH=str(len(payload)),
                HTTP_X_GITHUB_EVENT="pull_request", HTTP_X_HUB_SIGNATURE_256=sig,
                **{"wsgi.input": io.BytesIO(payload)},
            )
            result = {}
            body = b"".join(app(env, lambda status, headers: result.update(status=int(status.split()[0]))))
            result["body"] = body.decode()
            return result

        assert send_webhook("sha256=invalid")["status"] == 403
        good_sig = "sha256=" + hmac.new(secret.encode(), payload, hashlib.sha256).hexdigest()
        assert verify_webhook_signature(secret, payload, good_sig)
        resp = send_webhook(good_sig)
        assert resp["status"] == 200
        runs = [r for r in pipe.list_runs() if r["number"] == 77]
        assert len(runs) == 1
        assert runs[0]["merge_sha"] == MERGED
    finally:
        pipe.close()


def test_notifier_formats_all_channels_and_junit_preserves_parametrized_failures(tmp_path, monkeypatch):
    event = {
        "milestone": "stopped", "severity": "critical", "title": "[ALERT] PR #5 Failed",
        "summary": "Production check failed", "repository": "acme/app", "pr_number": 5,
        "image": IMAGE_B, "rollback_image": IMAGE_A, "detail": "HTTP 500", "console_url": "https://spp.test/runs/1",
    }
    assert format_payload("feishu", event)["card"]["header"]["template"] == "red"
    assert format_payload("slack", event)["blocks"][0]["type"] == "header"
    assert format_payload("dingtalk", event)["msgtype"] == "markdown"
    assert format_payload("wecom", event)["msgtype"] == "markdown"
    assert format_payload("generic", event)["rollback_image"] == IMAGE_A

    # Verify parametrized pytest/Jest failure name & failure message survive workflow template JUnit parser
    workdir = tmp_path / "spp-test"
    workdir.mkdir()
    (workdir / "junit.xml").write_text(
        '<testsuite><testcase classname="tests.test_app" name="test_greet[zh-CN]">'
        '<failure message="AssertionError: expected 200 got 500"/></testcase></testsuite>'
    )
    output = tmp_path / "output"
    for key, value in {
        "RUNNER_TEMP": str(tmp_path), "GITHUB_OUTPUT": str(output), "RESULT": "test_failed", "OPERATION": "op",
        "SOURCE_SHA": HEAD, "PLATFORM": "linux/amd64", "GITHUB_REPOSITORY": "acme/app",
        "GITHUB_SHA": BASE, "GITHUB_RUN_ID": "9", "GITHUB_RUN_ATTEMPT": "1",
    }.items():
        monkeypatch.setenv(key, value)
    workflow = GitHub({"repository": "acme/app"}, {}).template.decode()
    step = workflow.split("Write test receipt outside the source tree", 1)[1]
    script = step.split("python3 - <<'PY'\n", 1)[1].split("\n          PY\n", 1)[0]
    exec(compile(textwrap.dedent(script), "<trusted workflow receipt>", "exec"), {})
    receipt = json.loads((workdir / "receipt.json").read_text())
    assert receipt["failed_tests"] == [{
        "name": "test_greet[zh-CN]", "suite": "tests.test_app", "message": "AssertionError: expected 200 got 500",
    }]


def test_cli_init_generates_valid_minimal_config(tmp_path):
    target = tmp_path / "spp.json"
    code = cli_main([
        "init", "--non-interactive", "--output", str(target),
        "--repo", "acme/demo", "--operator-id", "42",
        "--ci-mode", "external", "--notify-type", "feishu",
    ])
    assert code == 0
    loaded = load(target)
    assert loaded["repository"]["repository"] == "acme/demo"
    assert loaded["repository"]["ci_mode"] == "external"
    assert "staging" not in loaded["environments"]
    assert loaded["notifications"]["webhooks"][0]["type"] == "feishu"


def test_web_evidence_viewer_and_readonly_viewer_role(tmp_path):
    from tests.test_web import Client, FixtureService

    class ExtendedService(FixtureService):
        def __init__(self):
            super().__init__()
            self.config["viewer_ids"] = ["202"]

        def login(self, code, redirect_uri):
            self.login_calls.append((code, redirect_uri))
            if code == "viewer":
                return {"id": 202, "login": "dev-viewer", "permission": "write"}
            return {"id": 101, "login": "release-owner", "permission": "admin"}

        def read_evidence(self, run_id, idx):
            return {"kind": "review", "at": "2026-12-03T01:00:16Z", "uri": "artifact://1", "content": {"verdict": "PASS"}}

    svc = ExtendedService()
    app = WebApp(svc)

    # Viewer can sign in and inspect runs + evidence, but cannot submit approval POST
    viewer = Client(app)
    _, state = viewer.begin_login()
    cb = viewer.request("/auth/github/callback?" + urlencode({"code": "viewer", "state": state}))
    assert cb["status"] == 303
    detail = viewer.request("/runs/run-1")
    assert detail["status"] == 200
    assert "Read-only" in detail["body"]
    assert 'value="APPROVE"' not in detail["body"]

    ev = viewer.request("/runs/run-1/evidence/0")
    assert ev["status"] == 200
    assert "PASS" in ev["body"]

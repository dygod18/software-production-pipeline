import base64
from hashlib import sha256

import pytest

from spp.github import GitHub, GitHubError, _run_title


SHA = "a" * 40
DEFAULT_SHA = "b" * 40
FIX_SHA = "c" * 40
IMAGE = "ghcr.io/example/service@sha256:" + "e" * 64


class FakeGitHub(GitHub):
    def __init__(self, *, platform="linux/amd64"):
        super().__init__({"repository": "example/service", "platform": platform}, {})
        self.calls = []
        self.routes = {}

    def _api(self, method, path, body=None, *, accept=None):
        self.calls.append((method, path, body))
        response = self.routes[(method, path)]
        if isinstance(response, Exception):
            raise response
        return response


def add_trusted_workflow(github, *, matching=True):
    github.routes[("GET", "/repos/example/service")] = {
        "id": 14, "full_name": "example/service", "default_branch": "main", "archived": False,
    }
    github.routes[("GET", "/repos/example/service/contents/Dockerfile?ref=main")] = {
        "content": base64.b64encode(b"FROM python:3.12 AS test\n").decode(), "encoding": "base64",
    }
    github.routes[("GET", "/repos/example/service/contents/.github/workflows/software-production.yml?ref=main")] = {
        "content": base64.b64encode(github.template if matching else b"replaced").decode(),
        "encoding": "base64",
    }


def test_pr_notice_marker_is_required_and_must_belong_to_the_app():
    github = FakeGitHub()
    github._pr_notice_bot = lambda: "pipeline[bot]"
    endpoint = "/repos/example/service/issues/42/comments"
    marker = "<!-- spp-pr-notice:" + sha256(b"notice-id").hexdigest() + " -->"
    forged = {"id": 6, "body": marker, "user": {"type": "User", "login": "somebody"}}
    github.routes[("GET", endpoint + "?per_page=100&page=1")] = [forged]
    assert github.find_pr_notice(42, "notice-id") is None

    actual = {"id": 7, "body": "Ready for review.\n\n" + marker,
              "user": {"type": "Bot", "login": "pipeline[bot]"}}
    github.routes[("POST", endpoint)] = actual
    assert github.create_pr_notice(42, "notice-id", "Ready for review.") == {
        "status": "SUCCEEDED", "external_id": "7",
    }
    assert github.calls[-1] == ("POST", endpoint, {"body": actual["body"]})
    github.routes[("GET", endpoint + "?per_page=100&page=1")] = [forged, actual]
    assert github.find_pr_notice(42, "notice-id") == {"status": "SUCCEEDED", "external_id": "7"}


def test_discovery_and_dispatch_trust_default_workflow_and_record_run():
    github = FakeGitHub(platform="linux/arm64")
    add_trusted_workflow(github)
    dispatch_path = "/repos/example/service/actions/workflows/software-production.yml/dispatches"
    github.routes[("GET", "/repos/example/service/actions/workflows/software-production.yml")] = {
        "id": 41, "path": ".github/workflows/software-production.yml", "state": "active",
    }
    github.routes[("POST", dispatch_path)] = {"workflow_run_id": 7}
    discovery = github.discover()
    assert discovery["managed_workflow_ready"] is True
    assert discovery["dockerfile_ready"] is True
    assert github.dispatch(SHA, "action", publish=False) == {"status": "RUNNING", "external_id": "7"}
    sent = github.calls[-1]
    assert sent[1] == dispatch_path
    assert sent[2] == {
        "ref": "main", "inputs": {
            "source_sha": SHA, "operation": sha256(b"action").hexdigest(),
            "mode": "test", "platform": "linux/arm64",
        },
    }


def test_workflow_with_unreviewed_changes_cannot_dispatch():
    github = FakeGitHub()
    add_trusted_workflow(github, matching=False)
    assert github.discover()["managed_workflow_ready"] is False
    result = github.dispatch(SHA, "action", publish=False)
    assert result["status"] == "FAILED"
    assert not any(method == "POST" for method, _, _ in github.calls)


def test_pulls_discard_forks_and_keep_merged_commit_binding():
    github = FakeGitHub()
    base = {"sha": DEFAULT_SHA, "ref": "main", "repo": {"full_name": "example/service"}}
    own = {"number": 4, "title": "own", "head": {"sha": SHA, "repo": {"full_name": "example/service"}},
           "base": base, "merge_commit_sha": FIX_SHA, "merged_at": "2026-01-01T00:00:00Z", "state": "closed",
           "user": {"login": "owner"}}
    fork = {**own, "number": 5, "head": {"sha": SHA, "repo": {"full_name": "fork/service"}}}
    github.routes[("GET", "/repos/example/service/pulls?state=all&sort=updated&direction=desc&per_page=100&page=1")] = [own, fork]
    assert github.pulls() == [{"number": 4, "title": "own", "author": "owner", "head_sha": SHA,
                               "base_sha": DEFAULT_SHA, "merge_sha": FIX_SHA, "merged": True,
                               "closed": True, "draft": False, "head_ref": "", "base_ref": "main"}]


def test_build_receipt_requires_expected_sha_and_platform_and_subsets_ghcr():
    github = FakeGitHub()
    add_trusted_workflow(github)
    github.routes[("GET", "/repos/example/service/actions/workflows/software-production.yml")] = {
        "id": 41, "path": ".github/workflows/software-production.yml", "state": "active",
    }
    action_id = "action"
    run = {"id": 7, "workflow_id": 41, "event": "workflow_dispatch", "head_branch": "main",
           "head_sha": DEFAULT_SHA, "repository": {"id": 14}, "run_attempt": 1,
           "display_title": _run_title(action_id, SHA, True), "status": "completed", "conclusion": "success"}
    github.routes[("GET", "/repos/example/service/actions/workflows/software-production.yml/runs?event=workflow_dispatch&per_page=100&page=1")] = {
        "workflow_runs": [run],
    }
    github.routes[("GET", f"/repos/example/service/contents/.github/workflows/software-production.yml?ref={DEFAULT_SHA}")] = (
        github.routes[("GET", "/repos/example/service/contents/.github/workflows/software-production.yml?ref=main")]
    )
    receipt = {"schema_version": 1, "action_id": sha256(action_id.encode()).hexdigest(), "source_sha": SHA,
               "mode": "publish", "platform": "linux/amd64", "repository": "example/service",
               "workflow_sha": DEFAULT_SHA, "run_id": 7, "run_attempt": 1, "image": IMAGE}
    github._artifact = lambda run_id, attempt: receipt
    assert github.inspect_build(action_id, SHA, publish=True)["image"] == IMAGE
    receipt["source_sha"] = FIX_SHA
    assert github.inspect_build(action_id, SHA, publish=True)["status"] == "UNKNOWN"


def test_fix_reconciliation_is_bound_to_hash_marked_pr():
    github = FakeGitHub()
    action_id = "repair"
    token = sha256(action_id.encode()).hexdigest()
    branch = f"spp/fix-{token[:32]}"
    path = f"/repos/example/service/pulls?state=all&head=example%3A{branch.replace('/', '%2F')}&per_page=100"
    github.routes[("GET", path)] = [
        {"number": 15, "body": "different", "head": {"ref": branch, "sha": SHA, "repo": {"full_name": "example/service"}}},
        {"number": 16, "body": f"<!-- spp-action:{token} -->\n<!-- spp-head:{FIX_SHA} -->", "html_url": "https://github.com/example/service/pull/16",
         "head": {"ref": branch, "sha": FIX_SHA, "repo": {"full_name": "example/service"}}},
    ]
    result = github.inspect_fix(action_id)
    assert result["number"] == 16 and result["head_sha"] == FIX_SHA


def test_fix_rejects_changes_to_workflows_before_remote_write():
    github = FakeGitHub()
    with pytest.raises(GitHubError, match="patch path"):
        github.prepare_fix_revision(SHA, [{"path": ".github/workflows/x.yml", "content": "name: injected"}], "repair")
    assert not github.calls


def test_diff_refuses_a_base_advanced_since_case_creation():
    github = FakeGitHub()
    own = {"repo": {"full_name": "example/service"}}
    github.routes[("GET", "/repos/example/service/pulls/9")] = {
        "number": 9, "head": {**own, "sha": SHA}, "base": {**own, "sha": DEFAULT_SHA, "ref": "main"},
    }
    with pytest.raises(GitHubError, match="base changed"):
        github.diff(9, SHA, expected_base=FIX_SHA)
    assert [call[1] for call in github.calls] == ["/repos/example/service/pulls/9"]


def test_draft_creation_never_prepares_an_unverified_repair_branch():
    github = FakeGitHub()
    own = {"repo": {"full_name": "example/service"}}
    github.routes[("GET", "/repos/example/service/pulls/9")] = {
        "number": 9, "head": {**own, "sha": SHA}, "base": {**own, "sha": DEFAULT_SHA, "ref": "main"},
    }
    github.inspect_fix_revision = lambda action: {"status": "UNKNOWN"}
    patch = [{"path": "app.py", "content": "print(1)"}]
    assert github.draft_fix(9, SHA, patch, "repair", expected_head=FIX_SHA)["status"] == "UNKNOWN"
    assert not any(method == "POST" for method, _, _ in github.calls)


def test_verified_named_ci_failure_is_evidence_for_repair():
    github = FakeGitHub()
    add_trusted_workflow(github)
    github.routes[("GET", "/repos/example/service/actions/workflows/software-production.yml")] = {
        "id": 41, "path": ".github/workflows/software-production.yml", "state": "active",
    }
    action_id = "tests"
    workflow_path = "/repos/example/service/actions/workflows/software-production.yml/runs?event=workflow_dispatch&per_page=100&page=1"
    github.routes[("GET", workflow_path)] = {"workflow_runs": [
        {"id": 7, "workflow_id": 41, "event": "workflow_dispatch", "head_branch": "main",
         "head_sha": DEFAULT_SHA, "repository": {"id": 14}, "run_attempt": 1,
         "display_title": _run_title(action_id, SHA, False), "status": "completed", "conclusion": "failure"},
    ]}
    github.routes[("GET", f"/repos/example/service/contents/.github/workflows/software-production.yml?ref={DEFAULT_SHA}")] = (
        github.routes[("GET", "/repos/example/service/contents/.github/workflows/software-production.yml?ref=main")]
    )
    receipt = {"schema_version": 1, "action_id": sha256(action_id.encode()).hexdigest(), "source_sha": SHA,
               "mode": "test", "platform": "linux/amd64", "repository": "example/service", "test_result": "test_failed",
               "workflow_sha": DEFAULT_SHA, "run_id": 7, "run_attempt": 1, "failed_tests": [{"name": "test_service", "suite": "tests"}]}
    github._artifact = lambda run_id, attempt: receipt
    result = github.inspect_build(action_id, SHA, publish=False)
    assert result["status"] == "FAILED" and result["reproducible"] is True
    assert result["evidence"]["failed_tests"] == [{"name": "test_service", "suite": "tests", "sha": SHA}]
    receipt["test_result"] = "build_failed"
    assert github.inspect_build(action_id, SHA, publish=False)["reproducible"] is False


def test_repair_commits_only_the_checked_base_files_to_a_managed_branch():
    github = FakeGitHub()
    action_id = "prepare patch"
    branch = f"spp/fix-{sha256(action_id.encode()).hexdigest()[:32]}"
    tree_sha, original_blob, new_tree = "d" * 40, "e" * 40, "f" * 40
    path = "/repos/example/service"
    github.routes[("GET", f"{path}/git/ref/heads/{branch}")] = GitHubError("Not found", status=404)
    github.routes[("GET", f"{path}/git/commits/{SHA}")] = {"sha": SHA, "tree": {"sha": tree_sha}}
    github.routes[("GET", f"{path}/git/trees/{tree_sha}?recursive=1")] = {
        "tree": [{"path": "src/app.py", "type": "blob", "mode": "100644", "sha": original_blob}],
    }
    github.routes[("POST", f"{path}/git/trees")] = {"sha": new_tree}
    github.routes[("POST", f"{path}/git/commits")] = {"sha": FIX_SHA}
    github.routes[("POST", f"{path}/git/refs")] = {"ref": f"refs/heads/{branch}", "object": {"sha": FIX_SHA}}
    patch = [{"path": "src/app.py", "old_sha": original_blob, "content": "print(42)\n"}]
    result = github.prepare_fix_revision(SHA, patch, action_id)
    assert result["head_sha"] == FIX_SHA and result["base_sha"] == SHA
    writes = [(route, body) for method, route, body in github.calls if method == "POST"]
    assert writes[0] == (f"{path}/git/trees", {"base_tree": tree_sha, "tree": [
        {"path": "src/app.py", "mode": "100644", "type": "blob", "content": "print(42)\n"},
    ]})
    assert writes[1][1]["parents"] == [SHA]
    assert writes[2] == (f"{path}/git/refs", {"ref": f"refs/heads/{branch}", "sha": FIX_SHA})


def test_artifact_archive_checks_digest_and_drops_credentials_on_redirect():
    import io
    import json
    import zipfile

    github = FakeGitHub()
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w") as zipped:
        zipped.writestr("receipt.json", json.dumps({"schema_version": 1}))
    contents = stream.getvalue()
    github.routes[("GET", "/repos/example/service/actions/runs/7/artifacts?name=spp-receipt-1&per_page=100")] = {
        "artifacts": [{"id": 17, "name": "spp-receipt-1", "workflow_run": {"id": 7},
                       "digest": "sha256:" + sha256(contents).hexdigest()}],
    }
    destination = "https://example.blob.core.windows.net/artifact.zip?signature=private"
    github._api_response = lambda method, path: (302, {"Location": destination}, b"")
    requests = []

    def fetch(method, url, *, limit, headers=None):
        requests.append((method, url, headers))
        return 200, {}, contents

    github._http = fetch
    assert github._artifact(7, 1) == {"schema_version": 1}
    assert requests == [("GET", destination, None)]
    contents += b"tampered"
    with pytest.raises(GitHubError, match="digest verification"):
        github._artifact(7, 1)


def test_installation_token_signs_short_lived_jwt_and_only_requests_the_selected_repo():
    import json
    import time

    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import padding, rsa

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                            serialization.NoEncryption()).decode()
    github = GitHub({"repository": "example/service", "app_id": 151, "installation_id": 102,
                     "private_key_env": "APP_PEM"}, {"APP_PEM": pem})
    count = 0

    def grant(method, path, body, *, token):
        nonlocal count
        count += 1
        assert (method, path, body) == ("POST", "/app/installations/102/access_tokens", {"repositories": ["service"]})
        header, claims, raw_signature = token.split(".")
        base64url = lambda value: base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))
        assert json.loads(base64url(header))["alg"] == "RS256"
        identity = json.loads(base64url(claims))
        assert identity["iss"] == "151" and int(time.time()) < identity["exp"] <= int(time.time()) + 600
        key.public_key().verify(base64url(raw_signature), f"{header}.{claims}".encode(),
                                padding.PKCS1v15(), hashes.SHA256())
        return 201, {}, b'{"token":"fixture-installation","expires_at":"2099-01-01T00:00:00Z"}'

    github._api_response = grant
    assert github._installation_token() == github._installation_token() == "fixture-installation"
    assert count == 1

    def unselected(*args, **kwargs):
        raise GitHubError("GitHub returned HTTP 422", status=422)

    github._installation_cache = ("", 0)
    github._api_response = unselected
    with pytest.raises(GitHubError, match="selected in the GitHub App installation settings"):
        github._installation_token()


@pytest.mark.parametrize(("junit", "expected"), [
    (None, "evidence_invalid"),
    ("<testsuite>", "evidence_invalid"),
    ("<testsuite><testcase name='skip'><skipped/></testcase></testsuite>", "evidence_invalid"),
    ("<testsuite><testcase name='bad'><error/></testcase></testsuite>", "evidence_invalid"),
    ("<testsuite failures='-1'><testcase name='real'/></testsuite>", "evidence_invalid"),
    ("<testsuite><testcase name='real'/><error/></testsuite>", "evidence_invalid"),
    ("<testsuites><testsuite><testcase name='real'/></testsuite></testsuites>", "passed"),
])
def test_zero_exit_needs_verifiable_junit_from_the_managed_workflow(tmp_path, monkeypatch, junit, expected):
    import json
    import textwrap

    workdir = tmp_path / "spp-test"
    workdir.mkdir()
    if junit is not None:
        (workdir / "junit.xml").write_text(junit)
    output = tmp_path / "output"
    for key, value in {
        "RUNNER_TEMP": str(tmp_path), "GITHUB_OUTPUT": str(output), "RESULT": "passed", "OPERATION": "op",
        "SOURCE_SHA": SHA, "PLATFORM": "linux/amd64", "GITHUB_REPOSITORY": "example/service",
        "GITHUB_SHA": DEFAULT_SHA, "GITHUB_RUN_ID": "42", "GITHUB_RUN_ATTEMPT": "1",
    }.items():
        monkeypatch.setenv(key, value)
    workflow = FakeGitHub().template.decode()
    step = workflow.split("Write test receipt outside the source tree", 1)[1]
    script = step.split("python3 - <<'PY'\n", 1)[1].split("\n          PY\n", 1)[0]
    exec(compile(textwrap.dedent(script), "<trusted workflow receipt>", "exec"), {})
    artifact = json.loads((workdir / "receipt.json").read_text())
    assert artifact["test_result"] == expected
    assert output.read_text() == f"verified={str(expected == 'passed').lower()}\n"


def test_discovery_reports_missing_test_stage():
    github = FakeGitHub()
    add_trusted_workflow(github)
    github.routes[("GET", "/repos/example/service/contents/Dockerfile?ref=main")] = {
        "content": base64.b64encode(b"FROM python:3.12 AS application\n").decode(), "encoding": "base64",
    }
    assert github.discover()["dockerfile_ready"] is False


def bind_graphql_merge(github):
    repository = {"id": 14, "full_name": "example/service"}
    github.routes[("GET", "/repos/example/service/pulls/8")] = {
        "number": 8, "state": "closed", "merged": True, "merged_at": "2026-01-01T00:00:00Z",
        "merge_commit_sha": None, "head": {"sha": SHA, "repo": repository},
        "base": {"sha": DEFAULT_SHA, "ref": "main", "repo": repository},
    }
    merge = {
        "number": 8, "merged": True, "mergedAt": "2026-01-01T00:00:00Z",
        "headRefOid": SHA, "baseRefName": "main", "mergeCommit": {"oid": FIX_SHA},
    }
    data = {"databaseId": 14, "nameWithOwner": "example/service", "pullRequest": merge}
    github.routes[("POST", "/graphql")] = {"data": {"repository": data}}
    return data, merge


def test_merged_rest_pull_with_null_sha_resolves_exact_graphql_commit():
    github = FakeGitHub()
    bind_graphql_merge(github)
    pull = github.pull(8)
    assert pull["merge_sha"] == FIX_SHA
    assert github.calls[-1][2]["variables"] == {"owner": "example", "name": "service", "number": 8}


@pytest.mark.parametrize(("key", "value"), [
    ("number", 9), ("merged", False), ("headRefOid", DEFAULT_SHA), ("baseRefName", "other"),
])
def test_graphql_refuses_a_merge_for_another_pull_or_revision(key, value):
    github = FakeGitHub()
    _, merge = bind_graphql_merge(github)
    merge[key] = value
    with pytest.raises(GitHubError, match="merge identity"):
        github.pull(8)


def test_graphql_refuses_a_different_repository_id():
    github = FakeGitHub()
    data, _ = bind_graphql_merge(github)
    data["databaseId"] = 15
    with pytest.raises(GitHubError, match="merge identity"):
        github.pull(8)


def test_draft_fix_recovers_a_parent_merge_sha_before_checking_tested_branch():
    github = FakeGitHub()
    bind_graphql_merge(github)
    github.inspect_fix_revision = lambda action_id: {"status": "UNKNOWN", "error": "branch not ready"}
    patch = [{"path": "src/app.py", "content": "print(1)"}]
    assert github.draft_fix(8, FIX_SHA, patch, "fix", expected_head=SHA)["error"] == "branch not ready"
    with pytest.raises(GitHubError, match="parent merge commit"):
        github.draft_fix(8, DEFAULT_SHA, patch, "fix", expected_head=SHA)

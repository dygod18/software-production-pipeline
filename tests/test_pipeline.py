from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json

import pytest

from spp._core.runtime.engine import InvalidResumeEventError
from spp.pipeline import Pipeline

IMAGE_A = "ghcr.io/acme/example@sha256:" + "a" * 64
IMAGE_B = "ghcr.io/acme/example@sha256:" + "b" * 64
IMAGE_C = "ghcr.io/acme/example@sha256:" + "c" * 64
HEAD, BASE, MERGED, FIXED = (piece * 40 for piece in "abcd")


class Clock:
    def __init__(self):
        self.value = datetime(2026, 1, 1, tzinfo=timezone.utc)

    def __call__(self):
        return self.value

    def advance(self, seconds=4):
        self.value += timedelta(seconds=seconds)


class GitHubAdapter:
    repo_id = "123"
    image = IMAGE_B
    diff_text = "+message = 'Hello'"
    fail_build = False
    fail_dispatch_receipt = False

    def __init__(self):
        self.items = [{"number": 1, "head_sha": HEAD, "base_sha": BASE, "title": "Presentation"}]
        self.calls, self.builds, self.branches, self.fixes = [], {}, {}, {}
        self.file_reads = []
        self.notices = {}
        self.notice_posts = []
        self.lose_notice_receipt = False
        self.fail_notice_lookup = False
        self.failed_tests = [{"name": "test_response", "suite": "tests.test_app", "sha": MERGED}]
        self.test_sources = {"tests/test_app.py": "def test_response():\n    assert greeting() == 'verified release'\n"}

    def discover(self):
        return {"repo_id": self.repo_id, "default_branch": "main"}

    def pulls(self):
        return [{**row, "base_ref": row.get("base_ref", "main")} for row in self.items]

    def pull(self, number):
        return next(row for row in self.pulls() if row["number"] == number)

    def diff(self, number, expected_head, *, expected_base=None):
        return self.diff_text

    def file_at(self, sha, path):
        self.file_reads.append((sha, path))
        assert sha == MERGED
        if path == "src/app.py":
            return "REVISION = 'broken'\n"
        if path not in self.test_sources:
            raise RuntimeError("Test source is missing")
        return self.test_sources[path]

    def dispatch(self, sha, action_id, *, publish):
        self.calls.append((sha, publish))
        self.builds[action_id] = sha
        if self.fail_dispatch_receipt:
            self.fail_dispatch_receipt = False
            raise TimeoutError("connection dropped after dispatch")
        return {"status": "RUNNING", "external_id": action_id}

    def inspect_build(self, action_id, sha, *, publish):
        if self.builds.get(action_id) != sha:
            return {"status": "UNKNOWN"}
        if not publish and sha == MERGED and self.fail_build:
            return {"status": "FAILED", "reproducible": True,
                    "evidence": {"sha": sha, "failed_tests": self.failed_tests}}
        return {"status": "SUCCEEDED", "revision": sha, **({"image": self.image} if publish else {})}

    def prepare_fix_revision(self, sha, patch, action_id):
        assert sha == MERGED and patch == [{"path": "src/app.py", "content": "REVISION = 'fixed'\n"}]
        self.branches[action_id] = {"status": "SUCCEEDED", "head_sha": FIXED}
        return self.branches[action_id]

    def inspect_fix_revision(self, action_id):
        return self.branches.get(action_id, {"status": "UNKNOWN"})

    def draft_fix(self, number, sha, patch, action_id, *, expected_head):
        assert self.branches[action_id]["head_sha"] == expected_head
        self.fixes[action_id] = {"status": "SUCCEEDED", "number": 2, "head_sha": FIXED}
        return self.fixes[action_id]

    def inspect_fix(self, action_id, *, expected_head=None):
        return self.fixes.get(action_id, {"status": "UNKNOWN"})

    def find_pr_notice(self, number, action_id):
        if self.fail_notice_lookup:
            raise ConnectionError("Temporary read failure")
        return self.notices.get((number, action_id))

    def create_pr_notice(self, number, action_id, body):
        self.notice_posts.append((number, body))
        receipt = {"status": "SUCCEEDED", "external_id": str(len(self.notice_posts))}
        self.notices[(number, action_id)] = receipt
        if self.lose_notice_receipt:
            self.lose_notice_receipt = False
            raise TimeoutError("Comment accepted before the response was lost")
        return receipt


class KubernetesAdapter:
    def __init__(self, clock):
        self.clock = clock
        self.state = {key: {"uid": key, "image": IMAGE_A, "generation": 3} for key in ("staging", "production")}
        self.calls, self.deployments = [], {}
        self.stale_smoke = None
        self.wrong_runtime = False
        self.fail_rollout = False

    def current(self, environment):
        return self.state[environment].copy()

    def deploy(self, environment, image, action_id, *, expected_uid, expected_image, expected_generation):
        before = self.state[environment]
        if (before["uid"], before["image"], before["generation"]) != (expected_uid, expected_image, expected_generation):
            return {"status": "FAILED"}
        self.calls.append((environment, image))
        before.update(image=image, generation=before["generation"] + 1, action_id=action_id)
        self.deployments[action_id] = {"status": "SUCCEEDED", "image": image, "uid": before["uid"],
                                       "generation": before["generation"], "action_id": action_id,
                                       "deployed_at": self.clock().isoformat()}
        return {"status": "RUNNING", "external_id": action_id}

    def inspect_deploy(self, environment, image, action_id):
        result = dict(self.deployments.get(action_id, {"status": "UNKNOWN"}))
        if self.fail_rollout and environment == "production":
            result["status"] = "FAILED"
        return result

    def observe(self, environment, image):
        return {"status": "SUCCEEDED" if not self.wrong_runtime and self.state[environment]["image"] == image
                else "INCONCLUSIVE", "uid": self.state[environment]["uid"], "image": image,
                "generation": self.state[environment]["generation"],
                "action_id": self.state[environment].get("action_id")}

    def smoke(self, environment, image):
        return {"status": "SUCCEEDED", "observed_at": (self.stale_smoke or self.clock()).isoformat(),
                **self.state[environment]}


class ModelAdapter:
    def review(self, **_):
        return {"verdict": "PASS", "summary": "Confirmed."}

    def diagnose(self, **_):
        return {"category": "application_regression", "confidence": 0.97,
                "paths": ["src/app.py"], "summary": "Restore the verified release greeting."}

    def patch(self, **request):
        self.patch_request = request
        return [{"path": "src/app.py", "content": "REVISION = 'fixed'\n"}]


def config():
    return {
        "repository": {"repository": "acme/example"},
        "environments": {key: {"namespace": key, "deployment": "example", "container": "web",
                               "health_url": "https://example.invalid/health"}
                         for key in ("staging", "production")},
        "model": {"name": "example", "base_url": "https://api.example.invalid/v1"},
        "operator_ids": ["42"],
        "policy": {"poll_seconds": 1, "observation_seconds": 10, "action_timeout_seconds": 40},
    }


@pytest.fixture
def lab(tmp_path):
    clock = Clock()
    options = dict(github=GitHubAdapter(), kube=KubernetesAdapter(clock), model=ModelAdapter(), clock=clock)
    with_instances = []

    def open_pipeline():
        pipeline = Pipeline(config(), tmp_path, **options)
        with_instances.append(pipeline)
        return pipeline

    yield clock, options, open_pipeline
    for pipeline in with_instances:
        pipeline.close()


def until(pipe, clock, phase, *, number=1, attempts=25):
    for _ in range(attempts):
        match = next((run for run in pipe.list_runs() if run["number"] == number and run["phase"] == phase), None)
        if match:
            return match
        clock.advance()
        result = pipe.tick()
        assert not result["errors"], result
    pytest.fail(str([(run["number"], run["phase"], run.get("problem")) for run in pipe.list_runs()]))


def merge(pipe, clock, github):
    until(pipe, clock, "AWAIT_MERGE")
    github.items[0].update(merged=True, merge_sha=MERGED)


def test_verified_release_enforces_fresh_evidence_and_reconciles_after_restart(lab):
    clock, options, open_pipeline = lab
    pipe = open_pipeline()
    options["github"].fail_dispatch_receipt = True
    until(pipe, clock, "PR_TEST")
    clock.advance()
    pipe.tick()
    pipe.close()
    pipe = open_pipeline()
    merge(pipe, clock, options["github"])
    approval = until(pipe, clock, "APPROVAL")
    with pytest.raises(PermissionError):
        pipe.decide(approval["id"], "43", "APPROVE", approval["wait"]["binding"])
    with pytest.raises(InvalidResumeEventError):
        pipe.decide(approval["id"], "42", "APPROVE", "old")
    pipe.decide(approval["id"], "42", "APPROVE", approval["wait"]["binding"])
    with pytest.raises(InvalidResumeEventError):
        pipe.decide(approval["id"], "42", "APPROVE", approval["wait"]["binding"])
    observation = until(pipe, clock, "OBSERVATION")
    options["kube"].stale_smoke = clock()
    clock.advance(11)
    pipe.tick()
    assert pipe.get_run(observation["id"])["phase"] == "OBSERVATION"
    options["kube"].stale_smoke = None
    completed = until(pipe, clock, "SUCCEEDED")
    assert completed["facts"]["delayed_acceptance"]["image"] == IMAGE_B
    assert options["github"].calls == [(HEAD, False), (MERGED, False), (MERGED, True)]
    assert options["kube"].calls == [("staging", IMAGE_B), ("production", IMAGE_B)]


def test_pr_milestones_survive_restart_without_duplicate_notifications(lab):
    clock, options, open_pipeline = lab
    github, kube = options["github"], options["kube"]
    pipe = open_pipeline()
    github.lose_notice_receipt = True
    until(pipe, clock, "PR_TEST")
    assert len(github.notice_posts) == 1
    assert "wait for" in github.notice_posts[0][1].lower()
    assert "before" in github.notice_posts[0][1].lower()
    pipe.close()
    pipe = open_pipeline()
    pipe.tick()
    assert len(github.notice_posts) == 1

    merge(pipe, clock, github)
    assert "Ready to merge" in github.notice_posts[-1][1]
    github.fail_notice_lookup = True
    approval = until(pipe, clock, "APPROVAL")
    assert not any("Production approval required" in body for _, body in github.notice_posts)
    assert kube.calls == [("staging", IMAGE_B)]
    github.fail_notice_lookup = False
    pipe.tick()
    assert "Production approval required" in github.notice_posts[-1][1]
    assert IMAGE_B in github.notice_posts[-1][1]
    assert kube.calls == [("staging", IMAGE_B)]
    pipe.decide(approval["id"], "42", "APPROVE", approval["wait"]["binding"])
    completed = until(pipe, clock, "SUCCEEDED")
    assert "Production verified" in github.notice_posts[-1][1]
    assert len(github.notice_posts) == 4
    report = json.loads(pipe.report(completed["id"], "json"))
    assert {notice["milestone"]: notice["github_comment_id"] for notice in report["pr_notifications"]} == {
        "admitted": "1", "ready_to_merge": "2", "production_approval": "3", "production_verified": "4",
    }
    assert "https://github.com/acme/example/pull/1#issuecomment-4" in pipe.report(completed["id"], "md")
    pipe.close()
    pipe = open_pipeline()
    pipe.tick()
    assert len(github.notice_posts) == 4


def test_new_pr_revision_conflicts_with_predecessor(lab):
    clock, options, open_pipeline = lab
    pipe = open_pipeline()
    old = until(pipe, clock, "PR_TEST")
    options["github"].items[0]["head_sha"] = FIXED
    until(pipe, clock, "SUPERSEDED")
    assert any(run["head_sha"] == FIXED and run["id"] != old["id"] for run in pipe.list_runs())


def test_failed_merge_build_only_opens_draft_after_passing_fix_tests(lab):
    clock, options, open_pipeline = lab
    pipe = open_pipeline()
    options["github"].fail_build = True
    merge(pipe, clock, options["github"])
    run = until(pipe, clock, "FIX_DISPATCHED")
    assert list(options["github"].fixes.values()) == [{"status": "SUCCEEDED", "number": 2, "head_sha": FIXED}]
    assert any(number == 1 and "Tested repair draft" in body and "#2" in body
               for number, body in options["github"].notice_posts)
    assert options["github"].calls == [(HEAD, False), (MERGED, False), (FIXED, False)]
    model = options["model"]
    request = model.patch_request["failure"]
    assert request["failed_tests"] == options["github"].failed_tests
    assert request["frozen_diff"] == options["github"].diff_text
    assert request["diagnosis"]["summary"] == "Restore the verified release greeting."
    assert request["test_sources"] == options["github"].test_sources
    assert set(model.patch_request["files"]) == {"src/app.py"}
    assert (MERGED, "tests/test_app.py") in options["github"].file_reads
    options["github"].items.append({"number": 2, "head_sha": FIXED, "base_sha": MERGED, "title": "Repair"})
    child = until(pipe, clock, "PR_TEST", number=2)
    assert child["parent"] == run["id"] and child["fix_round"] == 1


def test_production_image_cannot_be_inferred_from_http_health(lab):
    clock, options, open_pipeline = lab
    pipe = open_pipeline()
    merge(pipe, clock, options["github"])
    approval = until(pipe, clock, "APPROVAL")
    pipe.decide(approval["id"], "42", "APPROVE", approval["wait"]["binding"])
    options["kube"].wrong_runtime = True
    run = until(pipe, clock, "BLOCKED")
    assert "immediate_acceptance" not in run["facts"]

def test_applied_broken_rollout_can_be_rolled_back_to_verified_digest(lab):
    clock, options, open_pipeline = lab
    pipe = open_pipeline()
    github, kube = options["github"], options["kube"]
    merge(pipe, clock, github)
    approval = until(pipe, clock, "APPROVAL")
    pipe.decide(approval["id"], "42", "APPROVE", approval["wait"]["binding"])
    until(pipe, clock, "SUCCEEDED")
    github.items.append({"number": 2, "head_sha": FIXED, "base_sha": MERGED, "title": "Next release"})
    github.image = IMAGE_C
    until(pipe, clock, "AWAIT_MERGE", number=2)
    github.items[1].update(merged=True, merge_sha="e" * 40)
    approval = until(pipe, clock, "APPROVAL", number=2)
    kube.fail_rollout = True
    pipe.decide(approval["id"], "42", "APPROVE", approval["wait"]["binding"])
    bad = until(pipe, clock, "BLOCKED", number=2)
    assert bad["facts"]["production_applied"]["image"] == IMAGE_C
    assert bad["previous_stable"]["image"] == IMAGE_B
    generation = kube.state["production"]["generation"]
    kube.state["production"]["generation"] += 1
    with pytest.raises(InvalidResumeEventError):
        pipe.decide(bad["id"], "42", "ROLLBACK", bad["rollback"]["binding"])
    kube.state["production"]["generation"] = generation
    kube.fail_rollout = False
    rollback = pipe.decide(bad["id"], "42", "ROLLBACK", bad["rollback"]["binding"])
    assert rollback["id"] != bad["id"]
    assert until(pipe, clock, "ROLLED_BACK", number=2)["image"] == IMAGE_B
    assert kube.calls[-1] == ("production", IMAGE_B)


def test_acceptance_rejects_health_from_replacement_workload(lab):
    clock, options, open_pipeline = lab
    pipe = open_pipeline()
    kube = options["kube"]
    merge(pipe, clock, options["github"])
    approval = until(pipe, clock, "APPROVAL")
    pipe.decide(approval["id"], "42", "APPROVE", approval["wait"]["binding"])
    until(pipe, clock, "OBSERVATION")
    original = kube.smoke
    kube.smoke = lambda env, image: {**original(env, image), "uid": "replacement"}
    clock.advance(11)
    pipe.tick()
    assert pipe.get_run(approval["id"])["phase"] == "OBSERVATION"
    assert "delayed_acceptance" not in pipe.get_run(approval["id"])["facts"]


def test_process_crash_after_submission_recovers_the_original_external_action(tmp_path):
    import multiprocessing
    import os

    clock = Clock()
    github, kube, model = GitHubAdapter(), KubernetesAdapter(clock), ModelAdapter()
    options = dict(github=github, kube=kube, model=model, clock=clock)
    pipe = Pipeline(config(), tmp_path, **options)
    until(pipe, clock, "PR_TEST")
    pipe.close()
    clock.advance()
    marker = tmp_path / "external-receipt"

    def crash_after_accepting():
        def dispatch(sha, operation, *, publish):
            assert sha == HEAD and not publish
            marker.write_text(operation, encoding="utf-8")
            os._exit(19)

        github.dispatch = dispatch
        Pipeline(config(), tmp_path, **options).tick()

    child = multiprocessing.get_context("fork").Process(target=crash_after_accepting)
    child.start()
    child.join(10)
    if child.is_alive():
        child.kill()
        child.join()
    assert child.exitcode == 19
    operation = marker.read_text(encoding="utf-8")
    github.builds[operation] = HEAD
    recovered = Pipeline(config(), tmp_path, **options)
    try:
        run = until(recovered, clock, "AWAIT_MERGE")
        assert run["receipts"]["pr_test"]["action_id"] == operation
        assert github.calls == []
    finally:
        recovered.close()



def test_repair_reads_only_bounded_test_modules_from_verified_merge(lab):
    import json

    clock, options, open_pipeline = lab
    pipe = open_pipeline()
    github = options["github"]
    github.fail_build = True
    github.diff_text = "+api_key = known_test_value\n+" + "h" * 5000
    github.failed_tests = [
        {"name": "test_outside", "suite": "src.config", "sha": MERGED},
        {"name": "test_traversal", "suite": "tests..test_environment", "sha": MERGED},
        {"name": "test_stale", "suite": "tests.test_stale", "sha": HEAD},
        {"name": "test_response", "suite": "tests.test_app.TestGreeting", "sha": MERGED},
        {"name": "test_missing", "suite": "test.test_missing", "sha": MERGED},
        {"name": "test_excess", "suite": "tests.test_excess", "sha": MERGED},
    ]
    github.test_sources["tests/test_app.py"] = "private_token = fake_secret_value\n" + "x" * 6000
    merge(pipe, clock, github)
    until(pipe, clock, "FIX_DISPATCHED")
    assert github.file_reads == [(MERGED, "src/app.py"), (MERGED, "tests/test_app.py"), (MERGED, "test/test_missing.py")]
    evidence = options["model"].patch_request["failure"]
    assert list(evidence["test_sources"]) == ["tests/test_app.py"]
    assert all(len(text) <= 4000 for text in evidence["test_sources"].values())
    assert "test_stale" not in repr(evidence["failed_tests"])
    assert "fake_secret_value" not in repr(evidence)
    assert "known_test_value" not in repr(evidence)
    assert len(json.dumps(evidence, ensure_ascii=False)) <= 9000


def test_repair_refuses_named_failures_from_another_revision(lab):
    clock, options, open_pipeline = lab
    pipe = open_pipeline()
    github = options["github"]
    github.fail_build = True
    github.failed_tests = [{"name": "test_stale", "suite": "tests.test_stale", "sha": HEAD}]
    merge(pipe, clock, github)
    until(pipe, clock, "FAILED")
    assert not github.file_reads
    assert not hasattr(options["model"], "patch_request")

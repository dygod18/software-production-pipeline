"""The public release graph and its durable control surface."""

from __future__ import annotations

import json
import logging
import os
import re
import threading
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Mapping, TypedDict
from urllib.parse import quote

from langgraph.graph import END, START, StateGraph
from langgraph.types import interrupt

from spp._core.runtime.action_coordinator import ActionCoordinator
from spp._core.runtime.action_ledger import SQLiteActionLedger
from spp._core.runtime.artifact_store import LocalArtifactStore
from spp._core.runtime.engine import InvalidResumeEventError, LangGraphRuntime
from spp._core.runtime.thread_index import SQLiteThreadIndex
from spp._core.state import WorkflowState, new_workflow_state, patch_runtime

from .config import binding, normalize
from .contracts import GRAPH, IMAGE, SHA, TERMINAL, instant, is_repair_path
from .model import filtered

LOG = logging.getLogger("spp")
_JUNIT_NAME = re.compile(r"[A-Za-z0-9_.-]{1,160}\Z")
_PYTHON_TEST_SUITE = re.compile(
    r"(?P<module>tests?(?:\.[A-Za-z][A-Za-z0-9_]*)*\.test_[A-Za-z0-9_]+)(?:\.[A-Z][A-Za-z0-9_]*)?\Z"
)


def _patch_text(value: str, limit: int) -> str:
    """Filter repository text and fit it in the serialized model input budget."""
    text = filtered(value, limit)
    while text:
        escaped_length = len(json.dumps(text, ensure_ascii=False)) - 2
        if escaped_length <= limit:
            break
        text = text[: (len(text) * limit) // escaped_length]
    return text


def _verified_failed_tests(failure: Mapping[str, Any], revision: str) -> list[dict[str, str]]:
    evidence = failure.get("evidence")
    if (
        failure.get("status") != "FAILED" or failure.get("reproducible") is not True
        or not isinstance(evidence, Mapping) or evidence.get("sha") != revision
        or not isinstance(evidence.get("failed_tests"), list)
    ):
        return []
    result = []
    for case in evidence["failed_tests"]:
        if not isinstance(case, Mapping) or case.get("sha") != revision:
            continue
        name, suite = case.get("name"), case.get("suite")
        if not isinstance(name, str) or not _JUNIT_NAME.fullmatch(name):
            continue
        suite = suite if isinstance(suite, str) and _JUNIT_NAME.fullmatch(suite) else ""
        result.append({"name": name, "suite": suite, "sha": revision})
        if len(result) >= 6:
            break
    return result


class State(WorkflowState, total=False):
    release: dict[str, Any]


class Pipeline:
    def __init__(
        self, config: Mapping[str, Any], data_dir: str | Path, *,
        github: Any, kube: Any, model: Any, clock: Callable[[], datetime] | None = None,
    ) -> None:
        self.config = normalize(config)
        self.policy = self.config["policy"]
        self.policy_digest = binding(self.config)
        self.data_dir = Path(data_dir)
        self.github, self.kube, self.model = github, kube, model
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self.artifacts = LocalArtifactStore(self.data_dir / "artifacts")
        self.ledger = SQLiteActionLedger(self.data_dir / "actions.sqlite3")
        self.actions = ActionCoordinator(self.ledger, self.artifacts)
        self.index = SQLiteThreadIndex(self.data_dir / "index.sqlite3")
        self.runtime = LangGraphRuntime(
            checkpoint_database=self.data_dir / "checkpoints.sqlite3",
            index=self.index,
            graph_factories={GRAPH: self._graph},
        )
        self._tick_lock = threading.Lock()
        self._last_worker: dict[str, Any] = {"ok": False, "detail": "waiting for worker"}

    def close(self):
        self.runtime.close()

    def now(self) -> str:
        return self.clock().astimezone(timezone.utc).isoformat()

    def _graph(self, saver):
        graph = StateGraph(State)
        graph.add_node("advance", self._advance)
        graph.add_node("wait", self._wait)
        graph.add_edge(START, "advance")
        graph.add_conditional_edges("advance", lambda state: "end" if state["release"]["phase"] in TERMINAL else "wait",
                                    {"end": END, "wait": "wait"})
        graph.add_edge("wait", "advance")
        return graph.compile(checkpointer=saver)

    @staticmethod
    def _entry(run: dict, stage: str, at: str, message: str) -> None:
        run.setdefault("timeline", []).append({"at": at, "stage": stage, "message": message})

    def _transition(self, run: dict, phase: str, message: str) -> None:
        run["phase"] = phase
        run["stage_started"] = self.now()
        self._entry(run, phase, run["stage_started"], message)

    def _evidence(self, run: dict, kind: str, value: Mapping[str, Any]) -> None:
        evidence = self.artifacts.put_json(dict(value), logical_name=f"{kind}.json")
        run.setdefault("evidence", []).append({"at": self.now(), "kind": kind, "uri": evidence["uri"]})
        run.setdefault("facts", {})[kind] = dict(value)

    def _wait(self, state: State) -> dict:
        spec = (state.get("runtime") or {})["wait_spec"]
        event = interrupt(spec)
        run = deepcopy(state["release"])
        if spec["kind"] == "HUMAN":
            self._evidence(run, "approval", {
                "actor": event["actor"], "occurred_at": event["occurred_at"],
                "decision": event["decision"], "binding": spec["binding"]["digest"],
                "image": run["image"], "target": run["targets"]["production"],
            })
            self._transition(
                run, "DEPLOY_PRODUCTION" if event["decision"] == "APPROVE" else "CANCELLED",
                "Deployment approved" if event["decision"] == "APPROVE" else "Release cancelled",
            )
        return {"release": run}

    def _advance(self, state: State) -> dict:
        run = deepcopy(state["release"])
        phase = run["phase"]
        if phase not in TERMINAL and run["policy_digest"] != self.policy_digest:
            self._transition(run, "BLOCKED", "Connection or policy changed since this run was frozen.")
        if phase not in TERMINAL and run["phase"] not in TERMINAL:
            try:
                self._step(run)
                run.pop("problem", None)
            except (ConnectionError, TimeoutError, OSError, RuntimeError) as exc:
                run["problem"] = filtered(str(exc), 300)
                if self._expired(run, phase):
                    self._transition(run, "BLOCKED", "Stage deadline expired without authoritative evidence.")
        phase = run["phase"]
        run["updated_at"] = self.now()
        if phase in TERMINAL:
            status = "SUCCEEDED" if phase in {"SUCCEEDED", "FIX_DISPATCHED", "ROLLED_BACK"} else (
                "FAILED" if phase == "FAILED" else "CANCELLED" if phase in {"CANCELLED", "SUPERSEDED"} else "BLOCKED"
            )
            return {"release": run, **patch_runtime(state, phase=phase, status=status, wait_spec=None)}
        run["sequence"] = int(run.get("sequence", 0)) + 1
        approval = phase == "APPROVAL"
        wait_id = f"{phase.lower()}-{run['sequence']}"
        spec: dict[str, Any] = {
            "kind": "HUMAN" if approval else "TIMER",
            "wait_id": wait_id,
            "reason": "Production approval required" if approval else "Scheduled state recheck",
            "expected_event": "release.approval" if approval else "release.tick",
        }
        if approval:
            spec["binding"] = {"digest": binding({
                "wait": wait_id, "image": run["image"], "commit": run["merge_sha"],
                "target": run["targets"]["production"], "staging": run["facts"]["staging_acceptance"],
                "policy": run["policy_digest"],
            })}
        else:
            spec["next_check_at"] = str(run["accept_after"]) if phase == "OBSERVATION" else (
                self.clock() + timedelta(seconds=self.policy["poll_seconds"])
            ).isoformat()
            if phase == "OBSERVATION" and instant(spec["next_check_at"]) <= self.clock():
                spec["next_check_at"] = (self.clock() + timedelta(seconds=self.policy["poll_seconds"])).isoformat()
        return {"release": run, **patch_runtime(
            state, phase=phase, status="WAITING_HUMAN" if approval else "WAITING_EXTERNAL", wait_spec=spec
        )}

    def _expired(self, run: Mapping[str, Any], phase: str) -> bool:
        start = run.get("accept_after") if phase == "OBSERVATION" else run["stage_started"]
        return self.clock() >= instant(start) + timedelta(seconds=self.policy["action_timeout_seconds"])

    def _action(self, run: dict, name: str, request: dict, invoke, inspect, *, key: str | None = None):
        action_id = key or self._action_key(run, name)
        previous = self.ledger.get(action_id)
        if previous and previous["status"] == "RUNNING":
            outcome = self.actions.poll(action_id, lambda: inspect(action_id))
        elif previous and previous["status"] in {"UNKNOWN", "SUBMITTING"}:
            outcome = self.actions.reconcile(action_id, lambda: inspect(action_id))
        else:
            outcome = self.actions.perform(
                workflow_task_id=run["source_key"], action_name=name, idempotency_key=action_id,
                request=request, invoke=lambda: invoke(action_id), reconcile=lambda: inspect(action_id),
            )
        receipt = outcome["receipt"]
        result = outcome.get("result")
        if result is None and receipt.get("response_ref"):
            result = self.artifacts.read_json(receipt["response_ref"])
        run.setdefault("receipts", {})[name] = {
            "status": outcome["status"], "external_id": receipt.get("external_id"),
            "receipt_uri": receipt.get("response_ref"), "action_id": action_id,
        }
        return outcome["status"], result or {}

    @staticmethod
    def _action_key(run: Mapping[str, Any], name: str) -> str:
        return binding({"source": run["source_key"], "name": name})[:32]

    def _pull(self, number: int) -> Mapping[str, Any] | None:
        method = getattr(self.github, "pull", None)
        if callable(method):
            return method(number)
        return next((item for item in self.github.pulls() if item["number"] == number), None)

    def _step(self, run: dict) -> None:
        phase = run["phase"]
        if phase in {"REVIEW", "PR_TEST", "AWAIT_MERGE"}:
            pull = self._pull(run["number"])
            if pull and run.get("base_ref") and pull.get("base_ref") != run["base_ref"]:
                self._transition(run, "SUPERSEDED", "The PR target branch changed.")
                return
            if pull and pull["head_sha"] != run["head_sha"]:
                self._transition(run, "SUPERSEDED", "This PR has a newer head revision.")
                return
            if pull and not pull.get("merged") and pull.get("base_sha") != run["base_sha"]:
                self._transition(run, "SUPERSEDED", "This PR has a newer base revision.")
                return
            if pull and pull.get("closed") and not pull.get("merged"):
                self._transition(run, "CANCELLED", "PR closed without a merge.")
                return
        if phase == "REVIEW":
            diff = self.github.diff(run["number"], run["head_sha"], expected_base=run["base_sha"])
            result = self.model.review(title=run["title"], diff=diff)
            run["review_diff_ref"] = self.artifacts.put_text(filtered(diff), logical_name="review-input.diff")["uri"]
            self._evidence(run, "review", result)
            verdict = result.get("verdict")
            self._transition(run, "PR_TEST" if verdict == "PASS" else "BLOCKED", str(result.get("summary") or verdict))
        elif phase == "PR_TEST":
            self._build(run, "pr_test", run["head_sha"], False, "AWAIT_MERGE")
        elif phase == "AWAIT_MERGE":
            if pull and pull.get("merged") and SHA.fullmatch(str(pull.get("merge_sha") or "")):
                run["merge_sha"] = pull["merge_sha"]
                self._transition(run, "MERGED_TEST", "Verified the merged revision on GitHub.")
            elif self._expired(run, phase):
                self._transition(run, "BLOCKED", "The approved revision did not merge within the stage deadline.")
        elif phase == "MERGED_TEST":
            self._build(run, "merged_test", run["merge_sha"], False, "BUILD", repairable=True)
        elif phase == "BUILD":
            self._build(run, "build", run["merge_sha"], True, "PREPARE_STAGING")
        elif phase == "PREPARE_STAGING":
            run["targets"]["staging"] = self._target("staging")
            self._transition(run, "DEPLOY_STAGING", "Captured staging workload before deployment.")
        elif phase == "DEPLOY_STAGING":
            self._deploy(run, "staging", run["image"], "STAGING_CHECK")
        elif phase == "STAGING_CHECK":
            if self._verify(run, "staging", "staging_acceptance"):
                run["targets"]["production"] = self._target("production")
                run["previous_stable"] = self._previous_stable(run["targets"]["production"])
                self._transition(run, "APPROVAL", "Staging verified. Production approval is required.")
        elif phase == "DEPLOY_PRODUCTION":
            self._deploy(run, "production", run["image"], "PRODUCTION_CHECK")
        elif phase == "PRODUCTION_CHECK":
            if self._verify(run, "production", "immediate_acceptance"):
                started = instant(run["facts"]["production_deployment"]["deployed_at"])
                run["accept_after"] = (started + timedelta(seconds=self.policy["observation_seconds"])).isoformat()
                self._transition(run, "OBSERVATION", "Production smoke passed. Waiting for a fresh observation.")
        elif phase == "OBSERVATION":
            if self.clock() >= instant(run["accept_after"]) and self._verify(run, "production", "delayed_acceptance"):
                self._transition(run, "SUCCEEDED", "Production image passed delayed acceptance.")
        elif phase == "FIX_PLAN":
            self._fix_plan(run)
        elif phase == "FIX_REVISION":
            self._fix_revision(run)
        elif phase == "FIX_TEST":
            self._build(run, "fix_test", run["fix_sha"], False, "FIX_PR")
        elif phase == "FIX_PR":
            self._fix_pr(run)
        elif phase == "ROLLBACK_DEPLOY":
            self._deploy(run, "production", run["image"], "ROLLBACK_CHECK")
        elif phase == "ROLLBACK_CHECK":
            if self._verify(run, "production", "rollback_acceptance"):
                self._transition(run, "ROLLED_BACK", "Previous verified image is running and healthy.")

    def _build(self, run: dict, name: str, sha: str, publish: bool, next_phase: str, *, repairable=False) -> None:
        status, result = self._action(
            run, name, {"revision": sha, "publish": publish},
            lambda aid: self.github.dispatch(sha, aid, publish=publish),
            lambda aid: self.github.inspect_build(aid, sha, publish=publish),
        )
        if status == "SUCCEEDED":
            image = result.get("image") or result.get("image_digest_ref")
            if publish and not IMAGE.fullmatch(str(image or "")):
                self._transition(run, "BLOCKED", "Build did not identify a pinned GHCR image.")
                return
            if publish:
                run["image"] = image
            self._evidence(run, name, result)
            self._transition(run, next_phase, f"{name.replace('_', ' ').capitalize()} verified.")
        elif status == "FAILED":
            self._evidence(run, name, result)
            can_fix = (
                repairable and result.get("reproducible") is True
                and run["fix_round"] < self.policy["fix_rounds"]
                and bool(self.policy["repair_paths"])
            )
            self._transition(run, "FIX_PLAN" if can_fix else "FAILED", "CI returned a verified failure.")
        elif self._expired(run, run["phase"]):
            self._transition(run, "BLOCKED", "CI deadline expired while reconciling the original action.")

    def _target(self, environment: str) -> dict:
        result = self.kube.current(environment)
        if not result.get("uid") or not result.get("image"):
            raise RuntimeError("Deployment identity or current image is missing")
        return {key: result[key] for key in ("uid", "image", "generation", "action_id") if key in result}

    def _deploy(self, run: dict, environment: str, image: str, next_phase: str) -> None:
        current = run["targets"][environment]
        name = f"{environment}_deployment"
        status, result = self._action(
            run, name, {"target": current, "desired_image": image},
            lambda aid: self.kube.deploy(
                environment, image, aid, expected_uid=current["uid"], expected_image=current["image"],
                expected_generation=current.get("generation"),
            ),
            lambda aid: self.kube.inspect_deploy(environment, image, aid),
        )
        if status == "SUCCEEDED":
            try:
                deployed_at = instant(str(result.get("deployed_at") or ""))
            except ValueError:
                self._transition(run, "BLOCKED", "Deployment has no trusted start time.")
                return
            if (result.get("image") != image or result.get("uid") != current["uid"]
                    or deployed_at > self.clock()):
                self._transition(run, "BLOCKED", "Deployment receipt does not match the frozen target.")
                return
            self._evidence(run, name, result)
            self._transition(run, next_phase, f"{environment.capitalize()} rollout verified.")
        elif status == "FAILED" or self._expired(run, run["phase"]):
            if environment == "production":
                self._record_applied_production(run, result)
            self._transition(run, "BLOCKED", f"{environment.capitalize()} rollout failed or could not be proven.")

    def _record_applied_production(self, run: dict, result: dict) -> None:
        target = run["targets"]["production"]
        action_id = run["receipts"]["production_deployment"]["action_id"]
        if (result.get("uid") == target["uid"] and result.get("image") == run["image"]
                and result.get("action_id") == action_id and result.get("generation") is not None):
            self._evidence(run, "production_applied", result)

    def _verify(self, run: dict, environment: str, label: str) -> bool:
        observe = self.kube.observe(environment, run["image"])
        deployed = run["facts"][f"{environment}_deployment"]
        if observe.get("status") != "SUCCEEDED" or not self._matches_deployment(observe, deployed):
            if self._expired(run, run["phase"]):
                self._transition(run, "BLOCKED", "The expected version could not be proven at validation time.")
            return False
        smoke = self.kube.smoke(environment, run["image"])
        try:
            observed = instant(str(smoke.get("observed_at") or ""))
            valid_time = observed <= self.clock() and observed >= instant(
                run.get("accept_after") if label == "delayed_acceptance"
                else run["facts"][f"{environment}_deployment"]["deployed_at"]
            )
        except (ValueError, KeyError):
            valid_time = False
        if not valid_time or not self._matches_deployment(smoke, deployed):
            if self._expired(run, run["phase"]):
                self._transition(run, "BLOCKED", "Acceptance evidence is missing, stale or bound to another version.")
            return False
        if smoke.get("status") == "FAILED":
            self._evidence(run, label, smoke)
            self._transition(run, "FAILED", "The deployed version did not pass the health check.")
            return False
        if smoke.get("status") == "SUCCEEDED":
            self._evidence(run, label, smoke)
            return True
        if self._expired(run, run["phase"]):
            self._transition(run, "BLOCKED", "Health check did not return a conclusive result.")
        return False

    @staticmethod
    def _matches_deployment(result: Mapping[str, Any], deployed: Mapping[str, Any]) -> bool:
        keys = {"uid", "image", "generation", "action_id"}
        return all(result.get(key) == deployed[key] for key in keys if key in deployed)

    def _repair_evidence(self, revision: str, diff: str, diagnosis: Mapping[str, Any],
                         failed_tests: list[dict[str, str]]) -> dict[str, Any]:
        sources: dict[str, str] = {}
        for case in failed_tests:
            suite = _PYTHON_TEST_SUITE.fullmatch(case["suite"])
            if suite:
                sources[suite.group("module").replace(".", "/") + ".py"] = ""
            if len(sources) == 2:
                break
        context: dict[str, Any] = {
            "status": "FAILED", "reproducible": True, "sha": revision, "failed_tests": failed_tests,
            "diagnosis": {
                "category": diagnosis["category"], "confidence": diagnosis["confidence"],
                "summary": _patch_text(str(diagnosis.get("summary") or ""), 750), "paths": diagnosis["paths"],
            },
            "frozen_diff": _patch_text(diff, 3000), "test_sources": sources,
        }
        remaining = 9000 - len(json.dumps(context, ensure_ascii=False))
        limit = min(4000, max(0, remaining) // max(1, len(sources)))
        for path in tuple(sources):
            try:
                source = self.github.file_at(revision, path) if limit else ""
            except (OSError, RuntimeError, ValueError):
                source = ""
            if source:
                sources[path] = _patch_text(source, limit)
            else:
                del sources[path]
        return context

    def _fix_plan(self, run: dict) -> None:
        failure = run["facts"]["merged_test"]
        revision = run["merge_sha"]
        failed_tests = _verified_failed_tests(failure, revision)
        if not failed_tests:
            self._transition(run, "FAILED", "Repair requires a named test failure bound to the merged revision.")
            return
        diff = self.artifacts.read_bytes(run["review_diff_ref"]).decode("utf-8")
        diagnosis = self.model.diagnose(title=run["title"], diff=diff, failure=failure)
        self._evidence(run, "diagnosis", diagnosis)
        paths = diagnosis.get("paths") or []
        if (diagnosis.get("category") != "application_regression" or diagnosis.get("confidence", 0) < 0.9
                or not 1 <= len(paths) <= 3 or any(not is_repair_path(p, self.policy["repair_paths"]) for p in paths)):
            self._transition(run, "FAILED", "Failure requires human diagnosis.")
            return
        files = {path: self.github.file_at(revision, path) for path in paths}
        context = self._repair_evidence(revision, diff, diagnosis, failed_tests)
        replacements = self.model.patch(failure=context, files=files)
        if not replacements or any(row["path"] not in files for row in replacements):
            self._transition(run, "FAILED", "No bounded application patch is available.")
            return
        ref = self.artifacts.put_json(replacements, logical_name="repair-candidate.json")
        run["patch_ref"] = ref["uri"]
        self._transition(run, "FIX_REVISION", "Prepared a bounded repair for isolated validation.")

    def _fix_revision(self, run: dict) -> None:
        patch = self.artifacts.read_json(run["patch_ref"])
        aid = self._action_key(run, "fix_revision")
        status, result = self._action(
            run, "fix_revision", {"revision": run["merge_sha"], "patch_ref": run["patch_ref"]},
            lambda key: self.github.prepare_fix_revision(run["merge_sha"], patch, key),
            self.github.inspect_fix_revision, key=aid,
        )
        if status == "SUCCEEDED" and SHA.fullmatch(str(result.get("head_sha") or "")):
            run["fix_sha"] = result["head_sha"]
            self._evidence(run, "fix_revision", result)
            self._transition(run, "FIX_TEST", "Repair branch frozen. Waiting for the same trusted CI tests.")
        elif status == "FAILED" or self._expired(run, run["phase"]):
            self._transition(run, "FAILED", "Repair branch could not be verified.")

    def _fix_pr(self, run: dict) -> None:
        patch = self.artifacts.read_json(run["patch_ref"])
        aid = self._action_key(run, "fix_revision")
        status, result = self._action(
            run, "fix_pr", {"tested_revision": run["fix_sha"], "revision": run["merge_sha"], "patch_ref": run["patch_ref"]},
            lambda _: self.github.draft_fix(run["number"], run["merge_sha"], patch, aid,
                                            expected_head=run["fix_sha"]),
            lambda _: self.github.inspect_fix(aid, expected_head=run["fix_sha"]),
        )
        if status == "SUCCEEDED" and result.get("head_sha") == run["fix_sha"]:
            self._evidence(run, "fix_pr", result)
            self._transition(run, "FIX_DISPATCHED", "Verified repair opened as a draft PR.")
        elif status == "FAILED" or self._expired(run, run["phase"]):
            self._transition(run, "FAILED", "Repair PR could not be verified.")

    def connect_status(self) -> dict:
        repo, envs, model = (self.config[key] for key in ("repository", "environments", "model"))
        return {
            "repository": {"configured": bool(repo), "name": repo.get("repository", "")},
            "environments": {"configured": "staging" in envs and "production" in envs,
                             "staging": envs.get("staging", {}).get("deployment", ""),
                             "production": envs.get("production", {}).get("deployment", "")},
            "model": {"configured": bool(model), "name": model.get("name", "")},
            "worker": self._last_worker,
        }

    def preflight(self) -> dict:
        status = self.connect_status()
        for name, test in (("repository", self.github.discover),
                           ("environments", self.kube.preflight), ("model", self.model.preflight)):
            if not status[name]["configured"]:
                status[name].update(ok=False, detail="Configure this connection to continue.")
                continue
            try:
                result = test()
                ready = result.get("ok", result.get("status", "SUCCEEDED") == "SUCCEEDED")
                status[name].update(ok=bool(ready), detail="Provider checked.")
                if name == "repository":
                    status[name]["default_branch"] = result.get("default_branch")
                    workflow_ready = result.get("managed_workflow_ready", True)
                    dockerfile_ready = result.get("dockerfile_ready", True)
                    detail = "Managed workflow and Docker test target are ready."
                    if not dockerfile_ready:
                        detail = "The default branch needs a root Dockerfile with a test stage."
                    elif not workflow_ready:
                        detail = "Merge the exact managed workflow setup PR."
                    status[name].update(ok=bool(workflow_ready and dockerfile_ready), detail=detail)
                elif name == "environments":
                    details = []
                    for environment in ("staging", "production"):
                        target = result.get(environment) or {}
                        if target.get("status") == "SUCCEEDED":
                            if target.get("http_status") is not None:
                                details.append(f"{environment.title()} health HTTP {target['http_status']}.")
                            else:
                                details.append(f"{environment.title()} checked.")
                        elif target.get("reason"):
                            details.append(f"{environment.title()} — {filtered(str(target['reason']), 150)}.")
                    if details:
                        status[name]["detail"] = " ".join(details)
            except (RuntimeError, ValueError, OSError) as exc:
                status[name].update(ok=False, detail=filtered(str(exc), 300))
        status["ok"] = all(status[key]["ok"] for key in ("repository", "environments", "model"))
        return status

    def _authorized(self, actor: str):
        if str(actor) not in self.config["operator_ids"]:
            raise PermissionError("GitHub account has no approval permission")

    def setup(self, actor: str) -> dict:
        self._authorized(actor)
        return self.github.setup_pull()

    def ingest(self, data: Mapping[str, Any], repo_id: str, default_branch: str = "") -> dict | None:
        head, base = str(data.get("head_sha") or ""), str(data.get("base_sha") or "")
        number = data.get("number")
        if not SHA.fullmatch(head) or not SHA.fullmatch(base) or type(number) is not int or number <= 0:
            raise ValueError("PR is missing validated GitHub identity")
        if (data.get("merged") or data.get("closed") or data.get("draft")
                or (default_branch and data.get("base_ref") and data["base_ref"] != default_branch)):
            return None
        source = binding({"repo": repo_id, "number": number, "head": head, "base": base, "policy": self.policy_digest})
        existing = self.index.find_source(source)
        if existing and self.runtime.snapshot(existing["thread_id"]).get("values"):
            return None
        now = self.now()
        run = {
            "kind": "release", "source_key": source, "number": number,
            "title": filtered(str(data.get("title") or f"PR #{number}"), 200),
            "head_sha": head, "base_sha": base, "base_ref": data.get("base_ref", default_branch),
            "policy_digest": self.policy_digest,
            "created_at": now, "phase": "REVIEW", "stage_started": now,
            "timeline": [], "targets": {}, "receipts": {}, "fix_round": 0,
        }
        for entry in self.runtime.list_threads(limit=500):
            parent = (entry.get("values") or {}).get("release") or {}
            if ((parent.get("facts") or {}).get("fix_pr") or {}).get("number") == number:
                run["fix_round"] = parent["fix_round"] + 1
                run["parent"] = entry["thread_id"]
                break
        # If the draft PR was merged externally before the parent receipt reached the
        # checkpoint, keep it out of the normal queue until the original action is known.
        if str(data.get("head_ref") or "").startswith("spp/fix-") and "parent" not in run:
            return None
        self._entry(run, "REVIEW", now, "Frozen GitHub pull request admitted.")
        state: State = {**new_workflow_state(GRAPH, f"pr-{number}-{source[:20]}", source), "release": run}
        return self.runtime.start(GRAPH, state)

    def _resumption(self, snapshot: Mapping[str, Any], **extra) -> dict:
        runtime = snapshot["values"]["runtime"]
        wait = runtime["wait_spec"]
        checkpoint = snapshot["checkpoint"]["configurable"]["checkpoint_id"]
        return self.runtime.resume(snapshot["thread_id"], {
            "wait_id": wait["wait_id"], "expected_checkpoint_id": checkpoint,
            "event_type": wait["expected_event"], "occurred_at": self.now(), **extra,
        })

    def _pr_notice(self, run: Mapping[str, Any], run_id: str) -> tuple[str, str] | None:
        head = run.get("head_sha")
        if run.get("kind") != "release" or not isinstance(head, str) or not SHA.fullmatch(head):
            return None
        phase = run["phase"]
        revision = f"PR head `{head}`"
        if phase == "PR_TEST":
            name, message = "admitted", (
                f"**Software Production Pipeline admitted this PR** at {revision}. "
                "Wait for the **Ready to merge** comment, then follow the repository’s merge rules. "
                "A PR merged before the controller admits it will be skipped."
            )
        elif phase == "AWAIT_MERGE":
            name, message = "ready_to_merge", (
                f"**Ready to merge** · Managed tests passed for {revision}. "
                "Merge through GitHub when the repository’s required checks and reviews are satisfied."
            )
        elif phase == "APPROVAL" and IMAGE.fullmatch(str(run.get("image") or "")):
            name, message = "production_approval", (
                f"**Production approval required** · Staging verified `{run['image']}`. "
                "An authorized operator can approve or cancel this production release in the console."
            )
        elif phase == "SUCCEEDED" and IMAGE.fullmatch(str(run.get("image") or "")):
            name, message = "production_verified", (
                f"**Production verified** · `{run['image']}` passed the delayed acceptance check."
            )
        elif phase == "FIX_DISPATCHED":
            repair = (run.get("facts", {}).get("fix_pr") or {}).get("number")
            if type(repair) is not int or repair < 1:
                return None
            name, message = "tested_repair", (
                f"**Tested repair draft** · Managed tests passed for the fix in #{repair}. "
                "Review the draft and mark it ready to start its own release run."
            )
        elif phase in {"FAILED", "BLOCKED"}:
            name, message = "stopped", (
                f"**Software Production Pipeline {phase.lower()}** for {revision}. "
                "See the run timeline for the failed check and latest deployment state."
            )
        elif phase == "CANCELLED" and (run.get("facts", {}).get("approval") or {}).get("decision") == "CANCEL":
            name, message = "cancelled", (
                f"**Production release cancelled** for {revision} by an authorized operator."
            )
        else:
            return None
        console = self.config["public_url"]
        if console.startswith("https://"):
            url = quote(f"{console}/runs/{run_id}", safe=":/[]")
            message += f"\n\n[Open run details]({url})"
        else:
            message += f"\n\nConsole run ID: `{run_id}`"
        return name, message

    def _publish_pr_notices(self) -> None:
        find = getattr(self.github, "find_pr_notice", None)
        create = getattr(self.github, "create_pr_notice", None)
        if not callable(find) or not callable(create):
            return
        attempts = 0
        for snapshot in self.runtime.list_threads(limit=100):
            run = (snapshot.get("values") or {}).get("release") or {}
            if run.get("policy_digest") != self.policy_digest:
                continue
            notice = self._pr_notice(run, snapshot["thread_id"])
            if notice is None:
                continue
            name, body = notice
            action = f"pr_notice_{name}"
            action_id = self._action_key(run, action)
            number = run["number"]
            receipt = self.ledger.get(action_id)
            if receipt and receipt["status"] in {"SUCCEEDED", "FAILED"}:
                continue
            attempts += 1
            try:
                if receipt and receipt["status"] != "PREPARED":
                    self.actions.reconcile(
                        action_id, lambda: find(number, action_id) or {"status": "UNKNOWN"}
                    )
                else:
                    # Retry lookup failures before claiming the only allowed POST.
                    existing = find(number, action_id)
                    self.actions.perform(
                        workflow_task_id=run["source_key"], action_name=action, idempotency_key=action_id,
                        request={"number": number, "milestone": name},
                        invoke=lambda: existing or create(number, action_id, body),
                        reconcile=lambda: find(number, action_id) or {"status": "UNKNOWN"},
                    )
            except (ValueError, RuntimeError, OSError) as exc:
                LOG.warning("PR notification could not be confirmed (%s)", type(exc).__name__)
            if attempts >= 5:
                return

    def tick(self, *, notify: bool = True) -> dict:
        if not self._tick_lock.acquire(blocking=False):
            return {"ok": True, "detail": "worker already processing"}
        count = 0
        errors = []
        try:
            for row in self.index.iter_wait_candidates():
                try:
                    self.runtime.recover(row["thread_id"])
                except (ValueError, RuntimeError, OSError) as exc:
                    errors.append(filtered(str(exc), 150))
            for snapshot in self.runtime.due_waits(now_iso=self.now())[:25]:
                try:
                    self._resumption(snapshot)
                    count += 1
                except InvalidResumeEventError:
                    continue
                except (ValueError, RuntimeError, OSError) as exc:
                    errors.append(filtered(str(exc), 150))
            configured = self.connect_status()
            if all(configured[key]["configured"] for key in ("repository", "environments", "model")):
                try:
                    repo = self.github.discover()
                    ready = repo.get("managed_workflow_ready", True) and repo.get("dockerfile_ready", True)
                    pulls = self.github.pulls() if ready else []
                    admitted = 0
                    for pull in pulls:
                        try:
                            if self.ingest(pull, str(repo["repo_id"]), str(repo.get("default_branch", ""))):
                                count += 1
                                admitted += 1
                                if admitted == 5:
                                    break
                        except (ValueError, RuntimeError, OSError) as exc:
                            errors.append(filtered(str(exc), 150))
                except (ValueError, RuntimeError, OSError) as exc:
                    errors.append(filtered(str(exc), 150))
            self._last_worker = {"ok": not errors, "at": self.now(), "processed": count, "errors": errors[:5]}
            if notify:
                self._notification_tick()
            return self._last_worker
        finally:
            self._tick_lock.release()

    def _notification_tick(self) -> None:
        try:
            self._publish_pr_notices()
        except Exception as exc:
            LOG.warning("PR notification scan failed (%s)", type(exc).__name__)

    def _notification_worker(self, stop: threading.Event) -> None:
        while not stop.is_set():
            self._notification_tick()
            stop.wait(min(10, self.policy["poll_seconds"]))

    def worker(self, stop: threading.Event) -> None:
        notifications = threading.Thread(target=self._notification_worker, args=(stop,), daemon=True)
        notifications.start()
        try:
            while not stop.is_set():
                try:
                    self.tick(notify=False)
                except Exception as exc:
                    # Adapters are independently bounded; preserve existing waits on a tick failure.
                    LOG.error("worker tick failed (%s)", type(exc).__name__)
                    self._last_worker = {"ok": False, "at": self.now(), "detail": "worker tick failed"}
                stop.wait(self.policy["poll_seconds"])
        finally:
            stop.set()
            notifications.join()

    def _view(self, snapshot: Mapping[str, Any]) -> dict:
        values = snapshot.get("values") or {}
        run = deepcopy(values.get("release") or {})
        run.update(id=snapshot["thread_id"], status=snapshot["status"])
        run.pop("patch_ref", None)
        run.pop("review_diff_ref", None)
        run.pop("source_key", None)
        spec = (values.get("runtime") or {}).get("wait_spec") or {}
        if spec.get("kind") == "HUMAN":
            run["wait"] = {
                "binding": spec["binding"]["digest"], "message": "Approve the verified staging image for production.",
                "actions": ["APPROVE", "CANCEL"],
            }
        if self._rollback_available(run):
            run["rollback"] = {
                "binding": self._rollback_binding(run), "message": f"Restore {run['previous_stable']['image']}.",
                "actions": ["ROLLBACK"],
            }
        return run

    def list_runs(self) -> list[dict]:
        return [self._view(item) for item in self.runtime.list_threads(limit=100)
                if (item.get("values") or {}).get("release")]

    def get_run(self, run_id: str) -> dict:
        snapshot = self.runtime.snapshot(run_id)
        release = (snapshot.get("values") or {}).get("release")
        if not release:
            raise KeyError(run_id)
        run = self._view(snapshot)
        notices = []
        for receipt in self.ledger.list_for_task(release["source_key"]):
            action = receipt["action_name"]
            if not action.startswith("pr_notice_"):
                continue
            notice = {"milestone": action.removeprefix("pr_notice_"), "status": receipt["status"]}
            comment_id = receipt.get("external_id")
            if receipt["status"] == "SUCCEEDED" and comment_id and comment_id.isascii() and comment_id.isdigit():
                notice["github_comment_id"] = comment_id
                repository = self.config["repository"].get("repository")
                if repository and run["policy_digest"] == self.policy_digest:
                    notice["url"] = f"https://github.com/{repository}/pull/{run['number']}#issuecomment-{comment_id}"
            notices.append(notice)
        if notices:
            run["pr_notifications"] = notices
        return run

    def _previous_stable(self, target: dict) -> dict | None:
        if not IMAGE.fullmatch(str(target.get("image") or "")):
            return None
        for snapshot in self.runtime.list_threads(limit=100):
            run = (snapshot.get("values") or {}).get("release") or {}
            deployed = (run.get("targets") or {}).get("production") or {}
            if (run.get("phase") == "SUCCEEDED" and run.get("image") == target["image"]
                    and deployed.get("uid") == target["uid"]):
                return {"image": target["image"], "run_id": snapshot["thread_id"]}
        return None

    @staticmethod
    def _rollback_available(run: Mapping[str, Any]) -> bool:
        return (
            run.get("kind") == "release" and run.get("phase") in {"SUCCEEDED", "FAILED", "BLOCKED"}
            and bool(run.get("previous_stable"))
            and bool((run.get("facts") or {}).get("production_deployment")
                     or (run.get("facts") or {}).get("production_applied"))
        )

    @staticmethod
    def _rollback_binding(run: Mapping[str, Any]) -> str:
        return binding({"run": run["id"], "image": run["image"], "stable": run["previous_stable"],
                        "target": run["targets"]["production"], "policy": run["policy_digest"]})

    def decide(self, run_id: str, actor: str, action: str, binding: str) -> dict:
        self._authorized(actor)
        if action == "ROLLBACK":
            return self._rollback(run_id, actor, binding)
        if action not in {"APPROVE", "CANCEL"}:
            raise ValueError("unsupported decision")
        snapshot = self.runtime.snapshot(run_id)
        run = self._view(snapshot)
        if run.get("policy_digest") != self.policy_digest:
            raise InvalidResumeEventError("connection or policy changed")
        if run.get("wait", {}).get("binding") != binding:
            raise InvalidResumeEventError("this decision is stale")
        return self._view(self._resumption(snapshot, actor=str(actor), decision=action, binding=binding))

    def _rollback(self, run_id: str, actor: str, supplied: str) -> dict:
        parent = self.get_run(run_id)
        if (not self._rollback_available(parent) or parent["policy_digest"] != self.policy_digest
                or supplied != self._rollback_binding(parent)):
            raise InvalidResumeEventError("this rollback decision is stale or unavailable")
        source = binding({"rollback": run_id, "binding": supplied})
        existing = self.index.find_source(source)
        if existing and self.runtime.snapshot(existing["thread_id"]).get("values"):
            return self.get_run(existing["thread_id"])
        target = self._target("production")
        applied = parent["facts"].get("production_deployment") or parent["facts"]["production_applied"]
        if (target["uid"] != parent["targets"]["production"]["uid"] or target["image"] != parent["image"]
                or ("generation" in applied and target.get("generation") != applied["generation"])
                or ("action_id" in applied and target.get("action_id") != applied["action_id"])):
            raise InvalidResumeEventError("production no longer matches this release")
        now = self.now()
        run = {
            "kind": "rollback", "source_key": source, "number": parent["number"],
            "title": f"Rollback PR #{parent['number']}", "head_sha": parent["head_sha"],
            "policy_digest": self.policy_digest, "created_at": now, "phase": "ROLLBACK_DEPLOY",
            "stage_started": now, "image": parent["previous_stable"]["image"],
            "targets": {"production": target}, "parent": run_id, "receipts": {}, "fix_round": 0,
        }
        self._evidence(run, "rollback_approval", {"actor": str(actor), "binding": supplied, "image": run["image"]})
        self._entry(run, "ROLLBACK_DEPLOY", now, "Authorized rollback to the previous verified image.")
        return self._view(self.runtime.start(GRAPH, {
            **new_workflow_state(GRAPH, f"rollback-{run_id}", source), "release": run,
        }))

    def report(self, run_id: str, format: str) -> str:
        run = self.get_run(run_id)
        if format == "json":
            return json.dumps(run, indent=2, ensure_ascii=False) + "\n"
        if format == "md":
            lines = [f"# Release report for PR #{run['number']}", "", f"- Status `{run['phase']}`"]
            for key in ("head_sha", "merge_sha", "image", "policy_digest"):
                if run.get(key):
                    lines.append(f"- {key.replace('_', ' ').capitalize()} `{run[key]}`")
            lines += ["", "## Timeline", ""]
            lines += [f"- {event['at']} **{event['stage']}** {event['message']}"
                      for event in run.get("timeline", [])]
            lines += ["", "## Evidence", ""]
            lines += [f"- {evidence['kind']} `{evidence['uri']}`" for evidence in run.get("evidence", [])]
            if run.get("pr_notifications"):
                lines += ["", "## GitHub PR notifications", ""]
                for notice in run["pr_notifications"]:
                    label = notice["milestone"].replace("_", " ")
                    if notice.get("url"):
                        label = f"[{label}]({notice['url']})"
                    lines.append(f"- {label} · `{notice['status']}`")
            return "\n".join(lines) + "\n"
        raise ValueError("report format must be json or md")


def build_service(config: Mapping[str, Any], data_dir: str | Path) -> Pipeline:
    from .github import GitHub
    from .kubernetes import Kubernetes
    from .model import Model

    config = normalize(config)
    return Pipeline(config, data_dir, github=GitHub(config["repository"], os.environ),
                    kube=Kubernetes(config["environments"], os.environ), model=Model(config["model"], os.environ))

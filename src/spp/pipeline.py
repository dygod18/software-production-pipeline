"""The public release graph and its durable control surface."""

from __future__ import annotations

import inspect
import json
import logging
import os
import re
import threading
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Mapping
from urllib.parse import quote

from langgraph.graph import END, START, StateGraph
from langgraph.types import interrupt

from spp._core.runtime.action_coordinator import ActionCoordinator
from spp._core.runtime.action_ledger import SQLiteActionLedger
from spp._core.runtime.artifact_store import LocalArtifactStore
from spp._core.runtime.engine import InvalidResumeEventError, LangGraphRuntime
from spp._core.runtime.thread_index import SQLiteThreadIndex
from spp._core.state import WorkflowState, new_workflow_state, patch_runtime

from .config import binding, contract_policy_digest, normalize
from .contracts import GRAPH, SHA, TERMINAL, instant, is_allowed_image, is_repair_path
from .model import filtered
from .notifications import Notifier, parse_pr_command

LOG = logging.getLogger("spp")
_JUNIT_NAME = re.compile(r"[\x20-\x7E]{1,180}\Z")
_PYTHON_TEST_SUITE = re.compile(
    r"(?P<module>tests?(?:\.[A-Za-z][A-Za-z0-9_]*)*\.test_[A-Za-z0-9_]+)(?:\.[A-Z][A-Za-z0-9_]*)?\Z"
)
_STAGING_LOCK_PHASES = frozenset({"DEPLOY_STAGING", "STAGING_CHECK"})
_PRODUCTION_LOCK_PHASES = frozenset({"DEPLOY_PRODUCTION", "PRODUCTION_CHECK", "ROLLBACK_DEPLOY", "ROLLBACK_CHECK"})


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
        entry: dict[str, str] = {"name": name, "suite": suite, "sha": revision}
        if isinstance(case.get("message"), str) and case["message"].strip():
            entry["message"] = filtered(case["message"].strip(), 400)
        result.append(entry)
        if len(result) >= 6:
            break
    return result


class State(WorkflowState, total=False):
    release: dict[str, Any]


class Pipeline:
    def __init__(
        self, config: Mapping[str, Any], data_dir: str | Path, *,
        github: Any, kube: Any, model: Any = None, notifier: Any = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self.config = normalize(config)
        self.policy = self.config["policy"]
        self.policy_digest = contract_policy_digest(self.config)
        self.data_dir = Path(data_dir)
        self.github, self.kube, self.model = github, kube, model
        self.notifier = notifier if notifier is not None else Notifier(self.config.get("notifications"), os.environ)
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

    def _model_enabled(self) -> bool:
        cfg = self.config.get("model") or {}
        return bool(cfg) and cfg.get("enabled", True) is not False and self.model is not None

    def _staging_enabled(self) -> bool:
        return "staging" in (self.config.get("environments") or {})

    def _valid_image(self, image: object) -> bool:
        registries = (self.config.get("repository") or {}).get("allowed_registries")
        return is_allowed_image(image, registries)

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
            self._transition(run, "BLOCKED", "Release contract changed since this run was frozen.")
        if phase not in TERMINAL and run["phase"] not in TERMINAL:
            try:
                self._step(run)
                if not run.get("_queued"):
                    run.pop("problem", None)
                run.pop("_queued", None)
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
            staging_fact = (run.get("facts") or {}).get("staging_acceptance") or {"skipped": True}
            spec["binding"] = {"digest": binding({
                "wait": wait_id, "image": run["image"], "commit": run["merge_sha"],
                "target": run["targets"]["production"], "staging": staging_fact,
                "policy": run["policy_digest"],
            })}
        elif phase == "OBSERVATION":
            accept_after = instant(str(run["accept_after"]))
            interval = timedelta(seconds=self.policy["observation_check_seconds"])
            candidate = min(accept_after, self.clock() + interval)
            if candidate <= self.clock():
                candidate = self.clock() + timedelta(seconds=self.policy["poll_seconds"])
            spec["next_check_at"] = candidate.isoformat()
        else:
            spec["next_check_at"] = (self.clock() + timedelta(seconds=self.policy["poll_seconds"])).isoformat()
        return {"release": run, **patch_runtime(
            state, phase=phase, status="WAITING_HUMAN" if approval else "WAITING_EXTERNAL", wait_spec=spec
        )}

    def _expired(self, run: Mapping[str, Any], phase: str) -> bool:
        start = run.get("accept_after") if phase == "OBSERVATION" else run["stage_started"]
        return self.clock() >= instant(start) + timedelta(seconds=self.policy["action_timeout_seconds"])

    def _action(self, run: dict, name: str, request: dict, invoke, inspect_fn, *, key: str | None = None):
        action_id = key or self._action_key(run, name)
        previous = self.ledger.get(action_id)
        if previous and previous["status"] == "RUNNING":
            outcome = self.actions.poll(action_id, lambda: inspect_fn(action_id))
        elif previous and previous["status"] in {"UNKNOWN", "SUBMITTING"}:
            outcome = self.actions.reconcile(action_id, lambda: inspect_fn(action_id))
        else:
            outcome = self.actions.perform(
                workflow_task_id=run["source_key"], action_name=name, idempotency_key=action_id,
                request=request, invoke=lambda: invoke(action_id), reconcile=lambda: inspect_fn(action_id),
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

    def _active_env_owner(self, environment: str, *, exclude_source: str) -> str | None:
        lock_phases = _STAGING_LOCK_PHASES if environment == "staging" else _PRODUCTION_LOCK_PHASES
        for snapshot in self.runtime.list_threads(limit=100):
            other = (snapshot.get("values") or {}).get("release") or {}
            if other.get("source_key") == exclude_source:
                continue
            if other.get("phase") in lock_phases and other.get("policy_digest") == self.policy_digest:
                return str(snapshot.get("thread_id") or "")
        return None

    def _newer_production_release(self, run: Mapping[str, Any], current_image: str) -> str | None:
        """Check whether a newer managed run already rolled out `current_image` to production."""
        deployed = (run.get("facts") or {}).get("production_deployment") or {}
        target_uid = deployed.get("uid")
        run_deployed_at = deployed.get("deployed_at") or run.get("created_at") or ""
        for snapshot in self.runtime.list_threads(limit=100):
            other = (snapshot.get("values") or {}).get("release") or {}
            if other.get("source_key") == run.get("source_key"):
                continue
            if other.get("phase") not in {"PRODUCTION_CHECK", "OBSERVATION", "SUCCEEDED", "ROLLED_BACK"}:
                continue
            other_dep = (other.get("facts") or {}).get("production_deployment") or {}
            if (other_dep.get("uid") == target_uid and other_dep.get("image") == current_image
                    and str(other_dep.get("deployed_at") or "") >= str(run_deployed_at)):
                return str(snapshot.get("thread_id") or "")
        return None

    def _call_smoke(self, environment: str, image: str, *, baseline_restarts: int | None = None, check_kind: str = "smoke") -> dict:
        fn = self.kube.smoke
        try:
            sig = inspect.signature(fn)
            if "baseline_restarts" in sig.parameters or any(
                p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
            ):
                return fn(environment, image, baseline_restarts=baseline_restarts, check_kind=check_kind)
        except (TypeError, ValueError):
            pass
        return fn(environment, image)

    def _enter_approval(self, run: dict, message: str) -> None:
        run["targets"]["production"] = self._target("production")
        run["previous_stable"] = self._previous_stable(run["targets"]["production"])
        self._transition(run, "APPROVAL", message)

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
            if (pull and not pull.get("merged") and pull.get("base_sha") != run["base_sha"]
                    and (phase == "REVIEW" or self.policy.get("invalidate_on_base_change", False))):
                self._transition(run, "SUPERSEDED", "This PR has a newer base revision.")
                return
            if pull and pull.get("closed") and not pull.get("merged"):
                self._transition(run, "CANCELLED", "PR closed without a merge.")
                return
        if phase == "REVIEW":
            if not self._model_enabled():
                self._evidence(run, "review", {"verdict": "SKIPPED", "summary": "AI review disabled (no model configured)."})
                self._transition(run, "PR_TEST", "AI review skipped (no model configured).")
                return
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
            next_phase = "PREPARE_STAGING" if self._staging_enabled() else "PREPARE_PRODUCTION"
            self._build(run, "build", run["merge_sha"], True, next_phase)
        elif phase == "PREPARE_STAGING":
            owner = self._active_env_owner("staging", exclude_source=run["source_key"])
            if owner:
                run["problem"] = f"Queued behind active staging deployment ({owner})."
                run["_queued"] = True
                return
            run["targets"]["staging"] = self._target("staging")
            self._transition(run, "DEPLOY_STAGING", "Captured staging workload before deployment.")
        elif phase == "PREPARE_PRODUCTION":
            self._enter_approval(run, "Build verified (staging skipped). Production approval is required.")
        elif phase == "DEPLOY_STAGING":
            self._deploy(run, "staging", run["image"], "STAGING_CHECK")
        elif phase == "STAGING_CHECK":
            if self._verify(run, "staging", "staging_acceptance"):
                self._enter_approval(run, "Staging verified. Production approval is required.")
        elif phase == "DEPLOY_PRODUCTION":
            if "production_deployment" not in (run.get("receipts") or {}):
                owner = self._active_env_owner("production", exclude_source=run["source_key"])
                if owner:
                    run["problem"] = f"Queued behind active production deployment ({owner})."
                    run["_queued"] = True
                    return
            self._deploy(run, "production", run["image"], "PRODUCTION_CHECK")
        elif phase == "PRODUCTION_CHECK":
            if self._verify(run, "production", "immediate_acceptance", check_kind="immediate"):
                immediate = run["facts"]["immediate_acceptance"]
                run["baseline_restarts"] = int(immediate.get("restart_count") or 0)
                started = instant(run["facts"]["production_deployment"]["deployed_at"])
                run["accept_after"] = (started + timedelta(seconds=self.policy["observation_seconds"])).isoformat()
                self._transition(run, "OBSERVATION", "Production smoke passed. Monitoring during observation window.")
        elif phase == "OBSERVATION":
            self._observe_production(run)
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
            if self._verify(run, "production", "rollback_acceptance", check_kind="rollback"):
                self._transition(run, "ROLLED_BACK", "Previous verified image is running and healthy.")

    def _observe_production(self, run: dict) -> None:
        """Continuously monitor production during OBSERVATION and gracefully supersede on newer releases."""
        deployed = run["facts"]["production_deployment"]
        try:
            live = self.kube.current("production")
        except (OSError, RuntimeError, ValueError):
            live = None
        if (live and live.get("uid") == deployed.get("uid")
                and live.get("image") and live.get("image") != run["image"]):
            newer = self._newer_production_release(run, str(live["image"]))
            if newer:
                self._evidence(run, "superseded_by", {"run_id": newer, "image": live["image"]})
                self._transition(run, "SUPERSEDED", f"Superseded by newer production release {live['image']} ({newer}).")
                return

        if self.clock() >= instant(run["accept_after"]):
            if self._verify(
                run, "production", "delayed_acceptance",
                baseline_restarts=run.get("baseline_restarts"), check_kind="delayed_acceptance",
            ):
                self._transition(run, "SUCCEEDED", "Production image passed delayed acceptance.")
            return

        # Periodic heartbeat check during the observation window
        observe = self.kube.observe("production", run["image"])
        if observe.get("status") != "SUCCEEDED" or not self._matches_deployment(observe, deployed):
            if observe.get("reason"):
                run["problem"] = filtered(str(observe["reason"]), 300)
            return
        smoke = self._call_smoke(
            "production", run["image"],
            baseline_restarts=run.get("baseline_restarts"), check_kind="observation",
        )
        if not self._matches_deployment(smoke, deployed):
            return
        if smoke.get("status") == "FAILED":
            self._evidence(run, "observation_failure", smoke)
            reason = str(smoke.get("reason") or "Production health degraded during observation window.")
            self._transition(run, "FAILED", filtered(reason, 300))
            return
        if smoke.get("status") == "SUCCEEDED":
            run["observation_checks"] = int(run.get("observation_checks") or 0) + 1
            run["last_observation_at"] = self.now()
            run.setdefault("facts", {})["last_observation"] = {
                "checked_at": run["last_observation_at"],
                "checks": run["observation_checks"],
                "http_status": smoke.get("http_status"),
                "restart_count": smoke.get("restart_count", 0),
            }

    def _build(self, run: dict, name: str, sha: str, publish: bool, next_phase: str, *, repairable=False) -> None:
        status, result = self._action(
            run, name, {"revision": sha, "publish": publish},
            lambda aid: self.github.dispatch(sha, aid, publish=publish),
            lambda aid: self.github.inspect_build(aid, sha, publish=publish),
        )
        if status == "SUCCEEDED":
            image = result.get("image") or result.get("image_digest_ref")
            if publish and not self._valid_image(image):
                self._transition(run, "BLOCKED", "Build did not identify a pinned allowlisted OCI image.")
                return
            if publish:
                run["image"] = image
            self._evidence(run, name, result)
            self._transition(run, next_phase, f"{name.replace('_', ' ').capitalize()} verified.")
        elif status == "FAILED":
            self._evidence(run, name, result)
            can_fix = (
                repairable and self._model_enabled()
                and result.get("reproducible") is True
                and run["fix_round"] < self.policy["fix_rounds"]
                and bool(self.policy["repair_paths"])
            )
            detail = str(result.get("error") or "CI returned a verified failure.")
            self._transition(run, "FIX_PLAN" if can_fix else "FAILED", filtered(detail, 300))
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
            reason = str(result.get("reason") or f"{environment.capitalize()} rollout failed or could not be proven.")
            self._transition(run, "BLOCKED", filtered(reason, 300))
        elif result.get("reason"):
            run["problem"] = filtered(str(result["reason"]), 300)

    def _record_applied_production(self, run: dict, result: dict) -> None:
        target = run["targets"]["production"]
        action_id = run["receipts"]["production_deployment"]["action_id"]
        if (result.get("uid") == target["uid"] and result.get("image") == run["image"]
                and result.get("action_id") == action_id and result.get("generation") is not None):
            self._evidence(run, "production_applied", result)

    def _verify(
        self, run: dict, environment: str, label: str, *,
        baseline_restarts: int | None = None, check_kind: str = "smoke",
    ) -> bool:
        observe = self.kube.observe(environment, run["image"])
        deployed = run["facts"][f"{environment}_deployment"]
        if observe.get("status") != "SUCCEEDED" or not self._matches_deployment(observe, deployed):
            if observe.get("reason"):
                run["problem"] = filtered(str(observe["reason"]), 300)
            if self._expired(run, run["phase"]):
                self._transition(run, "BLOCKED", "The expected version could not be proven at validation time.")
            return False
        smoke = self._call_smoke(environment, run["image"], baseline_restarts=baseline_restarts, check_kind=check_kind)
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
            reason = str(smoke.get("reason") or "The deployed version did not pass the health check.")
            self._transition(run, "FAILED", filtered(reason, 300))
            return False
        if smoke.get("status") == "SUCCEEDED":
            self._evidence(run, label, smoke)
            return True
        if smoke.get("reason"):
            run["problem"] = filtered(str(smoke["reason"]), 300)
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
        diff = self.artifacts.read_bytes(run["review_diff_ref"]).decode("utf-8") if run.get("review_diff_ref") else ""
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
        channels = self.notifier.configured_channels() if hasattr(self.notifier, "configured_channels") else []
        return {
            "repository": {
                "configured": bool(repo), "name": repo.get("repository", ""),
                "ci_mode": repo.get("ci_mode", "managed"),
            },
            "environments": {
                "configured": "production" in envs,
                "staging": envs.get("staging", {}).get("deployment", ""),
                "production": envs.get("production", {}).get("deployment", ""),
            },
            "model": {
                "configured": self._model_enabled(),
                "optional": True,
                "name": model.get("name", ""),
            },
            "notifications": {
                "configured": bool(channels),
                "channels": channels,
                "pr_commands": bool(self.config.get("notifications", {}).get("pr_commands")),
            },
            "worker": self._last_worker,
        }

    def preflight(self) -> dict:
        status = self.connect_status()
        for name, test in (("repository", self.github.discover),
                           ("environments", self.kube.preflight),
                           ("model", self.model.preflight if self.model else None)):
            if name == "model" and not self._model_enabled():
                status[name].update(ok=True, detail="Optional AI review/repair disabled.")
                continue
            if not status[name]["configured"] or test is None:
                status[name].update(ok=False, detail="Configure this connection to continue.")
                continue
            try:
                result = test()
                ready = result.get("ok", result.get("status", "SUCCEEDED") == "SUCCEEDED")
                status[name].update(ok=bool(ready), detail="Provider checked.")
                if name == "repository":
                    status[name]["default_branch"] = result.get("default_branch")
                    ci_mode = result.get("ci_mode", self.config["repository"].get("ci_mode", "managed"))
                    workflow_ready = result.get("managed_workflow_ready", True)
                    dockerfile_ready = result.get("dockerfile_ready", True)
                    if ci_mode == "external":
                        detail = "External CI mode enabled; consuming repository GitHub checks."
                    else:
                        detail = "Managed workflow and Docker test target are ready."
                        if not dockerfile_ready:
                            detail = "The default branch needs a root Dockerfile with a test stage."
                        elif not workflow_ready:
                            detail = "Merge the exact managed workflow setup PR."
                    status[name].update(ok=bool(workflow_ready and dockerfile_ready), detail=detail)
                elif name == "environments":
                    details = []
                    for environment in ("staging", "production"):
                        if environment not in self.config["environments"]:
                            continue
                        target = result.get(environment) or {}
                        if target.get("status") == "SUCCEEDED":
                            if target.get("http_status") is not None:
                                details.append(f"{environment.title()} health HTTP {target['http_status']}.")
                            elif target.get("verifier_configured"):
                                details.append(f"{environment.title()} external verifier configured.")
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
        initial_phase = "REVIEW" if self._model_enabled() else "PR_TEST"
        run = {
            "kind": "release", "source_key": source, "number": number,
            "title": filtered(str(data.get("title") or f"PR #{number}"), 200),
            "head_sha": head, "base_sha": base, "base_ref": data.get("base_ref", default_branch),
            "policy_digest": self.policy_digest,
            "created_at": now, "phase": initial_phase, "stage_started": now,
            "timeline": [], "targets": {}, "receipts": {}, "fix_round": 0,
        }
        for entry in self.runtime.list_threads(limit=500):
            parent = (entry.get("values") or {}).get("release") or {}
            if ((parent.get("facts") or {}).get("fix_pr") or {}).get("number") == number:
                run["fix_round"] = parent["fix_round"] + 1
                run["parent"] = entry["thread_id"]
                break
        if str(data.get("head_ref") or "").startswith("spp/fix-") and "parent" not in run:
            return None
        self._entry(run, initial_phase, now, "Frozen GitHub pull request admitted.")
        state: State = {**new_workflow_state(GRAPH, f"pr-{number}-{source[:20]}", source), "release": run}
        return self.runtime.start(GRAPH, state)

    def ingest_merged(self, data: Mapping[str, Any], repo_id: str, default_branch: str = "") -> dict | None:
        """Admit a PR that merged before the controller saw it open (e.g., via webhook or fast merge)."""
        head = str(data.get("head_sha") or "")
        base = str(data.get("base_sha") or "")
        merge_sha = str(data.get("merge_sha") or "")
        number = data.get("number")
        if (not data.get("merged") or not SHA.fullmatch(head) or not SHA.fullmatch(base)
                or not SHA.fullmatch(merge_sha) or type(number) is not int or number <= 0):
            return None
        if default_branch and data.get("base_ref") and data["base_ref"] != default_branch:
            return None
        # Skip if any run already tracks this PR + merge_sha or PR + head_sha
        for entry in self.runtime.list_threads(limit=200):
            rel = (entry.get("values") or {}).get("release") or {}
            if rel.get("number") == number and (rel.get("merge_sha") == merge_sha or rel.get("head_sha") == head):
                return None
        source = binding({"repo": repo_id, "number": number, "merge": merge_sha, "policy": self.policy_digest})
        existing = self.index.find_source(source)
        if existing and self.runtime.snapshot(existing["thread_id"]).get("values"):
            return None
        now = self.now()
        run = {
            "kind": "release", "source_key": source, "number": number,
            "title": filtered(str(data.get("title") or f"PR #{number}"), 200),
            "head_sha": head, "base_sha": base, "merge_sha": merge_sha,
            "base_ref": data.get("base_ref", default_branch),
            "policy_digest": self.policy_digest,
            "created_at": now, "phase": "MERGED_TEST", "stage_started": now,
            "timeline": [], "targets": {}, "receipts": {}, "fix_round": 0,
        }
        self._entry(run, "MERGED_TEST", now, "Admitted already-merged pull request directly to post-merge verification.")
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

    @staticmethod
    def _failure_summary(run: Mapping[str, Any]) -> str:
        facts = run.get("facts") or {}
        if run.get("problem"):
            return str(run["problem"])
        review = facts.get("review") or {}
        if review.get("verdict") in {"CHANGES_REQUESTED", "INCONCLUSIVE"} and review.get("summary"):
            return f"AI Review ({review['verdict']}): {review['summary']}"
        for key in ("observation_failure", "delayed_acceptance", "immediate_acceptance", "staging_acceptance"):
            fact = facts.get(key) or {}
            if fact.get("status") == "FAILED":
                reason = fact.get("reason") or (
                    f"HTTP {fact['http_status']}" if fact.get("http_status") is not None else "Health check failed"
                )
                return f"{key.replace('_', ' ').title()}: {reason}"
        for key in ("merged_test", "pr_test", "fix_test"):
            fact = facts.get(key) or {}
            if fact.get("status") == "FAILED":
                ev = fact.get("evidence") or {}
                failed_tests = ev.get("failed_tests") or []
                if failed_tests:
                    names = ", ".join(t.get("name", "") for t in failed_tests[:3])
                    first_msg = failed_tests[0].get("message")
                    extra = f" — {first_msg}" if first_msg else ""
                    return f"Failed tests: {names}{extra}"
                failed_checks = ev.get("failed_checks") or []
                if failed_checks:
                    names = ", ".join(c.get("name", "") for c in failed_checks[:3])
                    return f"Failed CI checks: {names}"
                if fact.get("error"):
                    return str(fact["error"])
        timeline = run.get("timeline") or []
        return str(timeline[-1].get("message") or "") if timeline else ""

    def _console_link(self, run_id: str) -> str:
        console = self.config["public_url"]
        if console.startswith("https://"):
            return quote(f"{console}/runs/{run_id}", safe=":/[]")
        return ""

    def _pr_notice(self, run: Mapping[str, Any], run_id: str) -> tuple[str, str] | None:
        head = run.get("head_sha")
        if run.get("kind") != "release" or not isinstance(head, str) or not SHA.fullmatch(head):
            return None
        phase = run["phase"]
        revision = f"PR head `{head}`"
        facts = run.get("facts") or {}
        pr_commands = bool(self.config.get("notifications", {}).get("pr_commands"))
        if phase == "PR_TEST":
            review = facts.get("review") or {}
            review_note = f"\n\nAI Review: {review['summary']}" if review.get("summary") else ""
            name, message = "admitted", (
                f"**Software Production Pipeline admitted this PR** at {revision}. "
                "Wait for the **Ready to merge** comment, then follow the repository’s merge rules. "
                "A PR merged before the controller admits it will be skipped." + review_note
            )
        elif phase == "AWAIT_MERGE":
            name, message = "ready_to_merge", (
                f"**Ready to merge** · Managed tests passed for {revision}. "
                "Merge through GitHub when the repository’s required checks and reviews are satisfied."
            )
        elif phase == "APPROVAL" and self._valid_image(run.get("image")):
            short_digest = str(run["image"]).split("sha256:")[-1][:12]
            cmd_hint = (
                f"\n\nAuthorized operators can approve in the console or reply `/spp approve {short_digest}`."
                if pr_commands else
                " An authorized operator can approve or cancel this production release in the console."
            )
            staging_status = facts.get("staging_acceptance") or {}
            staging_note = (
                f"Staging verified `{run['image']}`"
                + (f" (HTTP {staging_status['http_status']})" if staging_status.get("http_status") else "")
                if self._staging_enabled() else f"Build verified `{run['image']}` (staging skipped)"
            )
            name, message = "production_approval", f"**Production approval required** · {staging_note}.{cmd_hint}"
        elif phase == "SUCCEEDED" and self._valid_image(run.get("image")):
            name, message = "production_verified", (
                f"**Production verified** · `{run['image']}` passed the delayed acceptance check."
            )
        elif phase == "FIX_DISPATCHED":
            repair = (facts.get("fix_pr") or {}).get("number")
            if type(repair) is not int or repair < 1:
                return None
            name, message = "tested_repair", (
                f"**Tested repair draft** · Managed tests passed for the fix in #{repair}. "
                "Review the draft and mark it ready to start its own release run."
            )
        elif phase in {"FAILED", "BLOCKED"}:
            reason = self._failure_summary(run)
            reason_line = f"\n\n**Reason:** {filtered(reason, 600)}" if reason else ""
            prev = (run.get("previous_stable") or {}).get("image")
            rollback_line = f"\n**Previous stable image:** `{prev}`" if prev and self._rollback_available(run) else ""
            name, message = "stopped", (
                f"**Software Production Pipeline {phase.lower()}** for {revision}. "
                "See the run timeline for the failed check and latest deployment state."
                + reason_line + rollback_line
            )
        elif phase == "CANCELLED" and (facts.get("approval") or {}).get("decision") == "CANCEL":
            name, message = "cancelled", (
                f"**Production release cancelled** for {revision} by an authorized operator."
            )
        else:
            return None
        url = self._console_link(run_id)
        if url:
            message += f"\n\n[Open run details]({url})"
        else:
            message += f"\n\nConsole run ID: `{run_id}`"
        return name, message

    def _webhook_event(self, run: Mapping[str, Any], run_id: str) -> dict[str, Any] | None:
        phase = run.get("phase")
        repo = (self.config.get("repository") or {}).get("repository", "")
        base = {
            "repository": repo,
            "pr_number": run.get("number"),
            "pr_title": run.get("title"),
            "run_id": run_id,
            "phase": phase,
            "image": run.get("image"),
            "console_url": self._console_link(run_id),
        }
        if phase == "AWAIT_MERGE":
            return {**base, "milestone": "ready_to_merge", "severity": "action_required",
                    "title": f"PR #{run['number']} Ready to Merge",
                    "summary": "Pre-merge review and tests passed. Ready to merge on GitHub."}
        if phase == "APPROVAL":
            return {**base, "milestone": "production_approval", "severity": "action_required",
                    "title": f"PR #{run['number']} Awaiting Production Approval",
                    "summary": "Release image is verified and waiting for operator approval."}
        if phase == "SUCCEEDED":
            return {**base, "milestone": "production_verified", "severity": "info",
                    "title": f"PR #{run['number']} Production Verified",
                    "summary": "Production rollout passed immediate and delayed acceptance checks."}
        if phase == "ROLLED_BACK":
            return {**base, "milestone": "rolled_back", "severity": "info",
                    "title": f"PR #{run['number']} Rolled Back",
                    "summary": f"Production restored to verified image `{run.get('image')}`."}
        if phase == "FIX_DISPATCHED":
            repair = (run.get("facts", {}).get("fix_pr") or {}).get("number")
            return {**base, "milestone": "tested_repair", "severity": "action_required",
                    "title": f"PR #{run['number']} Tested Repair Ready (#{repair})",
                    "summary": f"Automated repair draft PR #{repair} passed managed tests."}
        if phase in {"FAILED", "BLOCKED"}:
            prev = (run.get("previous_stable") or {}).get("image")
            return {**base, "milestone": "stopped", "severity": "critical",
                    "title": f"[ALERT] PR #{run['number']} Release {phase}",
                    "summary": "Release stopped and requires operator attention.",
                    "detail": filtered(self._failure_summary(run), 500),
                    "rollback_image": prev if self._rollback_available(run) else None}
        return None

    def _publish_pr_notices(self) -> None:
        pr_comments_enabled = bool(self.config.get("notifications", {}).get("pr_comments", True))
        find = getattr(self.github, "find_pr_notice", None) if pr_comments_enabled else None
        create = getattr(self.github, "create_pr_notice", None) if pr_comments_enabled else None
        has_webhooks = bool(self.notifier and getattr(self.notifier, "webhooks", None))
        if not (callable(find) and callable(create)) and not has_webhooks:
            return
        attempts = 0
        for snapshot in self.runtime.list_threads(limit=100):
            run = (snapshot.get("values") or {}).get("release") or {}
            if run.get("policy_digest") != self.policy_digest:
                continue
            run_id = snapshot["thread_id"]
            if callable(find) and callable(create):
                notice = self._pr_notice(run, run_id)
                if notice is not None:
                    name, body = notice
                    action = f"pr_notice_{name}"
                    action_id = self._action_key(run, action)
                    number = run["number"]
                    receipt = self.ledger.get(action_id)
                    if not (receipt and receipt["status"] in {"SUCCEEDED", "FAILED"}):
                        attempts += 1
                        try:
                            if receipt and receipt["status"] != "PREPARED":
                                self.actions.reconcile(
                                    action_id, lambda: find(number, action_id) or {"status": "UNKNOWN"}
                                )
                            else:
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
            if has_webhooks:
                event = self._webhook_event(run, run_id)
                if event is not None:
                    action = f"webhook_notice_{event['milestone']}"
                    action_id = self._action_key(run, action)
                    receipt = self.ledger.get(action_id)
                    if not (receipt and receipt["status"] in {"SUCCEEDED", "FAILED"}):
                        try:
                            self.actions.perform(
                                workflow_task_id=run["source_key"], action_name=action, idempotency_key=action_id,
                                request={"milestone": event["milestone"], "run_id": run_id},
                                invoke=lambda ev=event: self.notifier.send(ev),
                                reconcile=lambda: {"status": "FAILED"},
                            )
                        except (ValueError, RuntimeError, OSError) as exc:
                            LOG.warning("Webhook notification failed (%s)", type(exc).__name__)

    def _maybe_auto_rollback(self) -> None:
        """Automatically trigger rollback when production health fails and auto_rollback_on_failure is enabled."""
        if not self.policy.get("auto_rollback_on_failure"):
            return
        for snapshot in self.runtime.list_threads(limit=50):
            run = (snapshot.get("values") or {}).get("release") or {}
            if run.get("phase") != "FAILED" or run.get("policy_digest") != self.policy_digest:
                continue
            view = self._view(snapshot)
            if not view.get("rollback"):
                continue
            action_id = self._action_key(run, "auto_rollback")
            if self.ledger.get(action_id):
                continue
            try:
                self._rollback(view["id"], "auto-rollback", view["rollback"]["binding"])
                self.actions.perform(
                    workflow_task_id=run["source_key"], action_name="auto_rollback", idempotency_key=action_id,
                    request={"run_id": view["id"]},
                    invoke=lambda: {"status": "SUCCEEDED"},
                    reconcile=lambda: {"status": "SUCCEEDED"},
                )
            except (InvalidResumeEventError, ValueError, RuntimeError, OSError) as exc:
                LOG.warning("Auto-rollback skipped (%s)", type(exc).__name__)

    def _apply_pr_command(self, run_view: Mapping[str, Any], comment: Mapping[str, Any]) -> bool:
        """Validate and execute an authorized `/spp <cmd>` comment once via the action ledger."""
        actor = str(comment.get("actor") or "")
        if actor not in self.config["operator_ids"]:
            return False
        parsed = parse_pr_command(str(comment.get("body") or ""))
        if not parsed:
            return False
        cmd, arg = parsed
        comment_id = str(comment.get("id") or "")
        if not comment_id:
            return False
        key = binding({"pr_cmd": comment_id, "run": run_view["id"]})[:32]
        if self.ledger.get(key):
            return False

        executed = False
        try:
            if cmd == "approve" and run_view.get("wait"):
                image_digest = str(run_view.get("image") or "").split("sha256:")[-1]
                wait_binding = run_view["wait"]["binding"]
                # Require matching digest or binding prefix when an argument is supplied (or require arg >= 8 chars for safety)
                if not arg or (not image_digest.startswith(arg.lower()) and not wait_binding.startswith(arg.lower())):
                    return False
                self.decide(run_view["id"], actor, "APPROVE", wait_binding)
                executed = True
            elif cmd == "cancel" and run_view.get("wait"):
                self.decide(run_view["id"], actor, "CANCEL", run_view["wait"]["binding"])
                executed = True
            elif cmd == "rollback" and run_view.get("rollback"):
                self.decide(run_view["id"], actor, "ROLLBACK", run_view["rollback"]["binding"])
                executed = True
            elif cmd == "retry" and run_view.get("recovery") and "RETRY" in run_view["recovery"]["actions"]:
                self.decide(run_view["id"], actor, "RETRY", run_view["recovery"]["binding"])
                executed = True
            elif cmd == "override-review" and run_view.get("recovery") and "OVERRIDE_REVIEW" in run_view["recovery"]["actions"]:
                self.decide(run_view["id"], actor, "OVERRIDE_REVIEW", run_view["recovery"]["binding"])
                executed = True
        except (InvalidResumeEventError, PermissionError, ValueError, RuntimeError):
            return False
        if executed:
            self.actions.perform(
                workflow_task_id=run_view["id"], action_name=f"pr_cmd_{cmd}", idempotency_key=key,
                request={"comment_id": comment_id, "actor": actor, "cmd": cmd},
                invoke=lambda: {"status": "SUCCEEDED", "external_id": comment_id},
                reconcile=lambda: {"status": "SUCCEEDED", "external_id": comment_id},
            )
        return executed

    def _process_pr_commands(self) -> None:
        if not self.config.get("notifications", {}).get("pr_commands"):
            return
        list_comments = getattr(self.github, "list_pr_comments", None)
        if not callable(list_comments):
            return
        for snapshot in self.runtime.list_threads(limit=50):
            run = (snapshot.get("values") or {}).get("release") or {}
            if run.get("policy_digest") != self.policy_digest:
                continue
            view = self._view(snapshot)
            if not (view.get("wait") or view.get("rollback") or view.get("recovery")):
                continue
            try:
                comments = list_comments(run["number"])
            except (OSError, RuntimeError, ValueError):
                continue
            for comment in comments:
                if self._apply_pr_command(view, comment):
                    break

    def handle_webhook(self, event_name: str, payload: Mapping[str, Any]) -> dict[str, Any]:
        """Process a verified GitHub webhook event immediately without waiting for poll interval."""
        repo_name = (self.config.get("repository") or {}).get("repository", "").lower()
        payload_repo = str(((payload.get("repository") or {}).get("full_name") or "")).lower()
        if repo_name and payload_repo and payload_repo != repo_name:
            return {"ok": True, "ignored": "repository mismatch"}
        if event_name == "pull_request":
            pr = payload.get("pull_request") or {}
            head = pr.get("head") or {}
            base = pr.get("base") or {}
            head_repo = str((head.get("repo") or {}).get("full_name") or "").lower()
            base_repo = str((base.get("repo") or {}).get("full_name") or "").lower()
            if repo_name and (head_repo != repo_name or base_repo != repo_name):
                return {"ok": True, "ignored": "cross-repository PR"}
            repo_id = str((payload.get("repository") or {}).get("id") or "0")
            default_branch = str((payload.get("repository") or {}).get("default_branch") or "")
            merged = bool(pr.get("merged"))
            record = {
                "number": pr.get("number"),
                "head_sha": head.get("sha"),
                "base_sha": base.get("sha"),
                "merge_sha": pr.get("merge_commit_sha") if merged else None,
                "merged": merged,
                "closed": pr.get("state") == "closed",
                "draft": bool(pr.get("draft")),
                "head_ref": str(head.get("ref") or ""),
                "base_ref": str(base.get("ref") or ""),
                "title": str(pr.get("title") or ""),
            }
            if merged and record["merge_sha"]:
                # Try advancing existing run first; if none existed (fast merge), admit directly to MERGED_TEST
                self.ingest_merged(record, repo_id, default_branch)
            elif not merged and not record["closed"] and not record["draft"]:
                self.ingest(record, repo_id, default_branch)
            self._advance_pr_runs(int(record["number"]))
            return {"ok": True, "event": event_name, "pr": record["number"]}
        if event_name == "issue_comment" and payload.get("action") == "created":
            issue = payload.get("issue") or {}
            if not issue.get("pull_request") or not self.config.get("notifications", {}).get("pr_commands"):
                return {"ok": True, "ignored": "not an enabled PR command"}
            number = issue.get("number")
            comment = payload.get("comment") or {}
            user = comment.get("user") or {}
            if user.get("type") == "Bot":
                return {"ok": True, "ignored": "bot comment"}
            parsed_comment = {
                "id": str(comment.get("id") or ""),
                "actor": str(user.get("id") or ""),
                "login": str(user.get("login") or ""),
                "body": str(comment.get("body") or ""),
            }
            acted = False
            for snapshot in self.runtime.list_threads(limit=100):
                run = (snapshot.get("values") or {}).get("release") or {}
                if run.get("number") == number and run.get("policy_digest") == self.policy_digest:
                    if self._apply_pr_command(self._view(snapshot), parsed_comment):
                        acted = True
                        break
            return {"ok": True, "event": event_name, "acted": acted}
        if event_name in {"workflow_run", "check_run"} and payload.get("action") == "completed":
            return self.tick(notify=True)
        return {"ok": True, "ignored": event_name}

    def _advance_pr_runs(self, number: int) -> None:
        if not self._tick_lock.acquire(blocking=False):
            return
        try:
            for snapshot in self.runtime.list_threads(limit=100):
                run = (snapshot.get("values") or {}).get("release") or {}
                wait = ((snapshot.get("values") or {}).get("runtime") or {}).get("wait_spec") or {}
                if run.get("number") == number and wait.get("kind") == "TIMER":
                    try:
                        self._resumption(snapshot)
                    except (InvalidResumeEventError, ValueError, RuntimeError, OSError):
                        continue
            self._notification_tick()
        finally:
            self._tick_lock.release()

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
            if configured["repository"]["configured"] and configured["environments"]["configured"]:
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
                            elif self.policy.get("admit_recent_merges") and pull.get("merged"):
                                if self.ingest_merged(pull, str(repo["repo_id"]), str(repo.get("default_branch", ""))):
                                    count += 1
                                    admitted += 1
                                    if admitted == 5:
                                        break
                        except (ValueError, RuntimeError, OSError) as exc:
                            errors.append(filtered(str(exc), 150))
                except (ValueError, RuntimeError, OSError) as exc:
                    errors.append(filtered(str(exc), 150))
            self._maybe_auto_rollback()
            self._process_pr_commands()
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
                    LOG.error("worker tick failed (%s)", type(exc).__name__)
                    self._last_worker = {"ok": False, "at": self.now(), "detail": "worker tick failed"}
                stop.wait(self.policy["poll_seconds"])
        finally:
            stop.set()
            notifications.join()

    @staticmethod
    def _recovery_available(run: Mapping[str, Any]) -> list[str]:
        if run.get("kind") != "release" or run.get("phase") not in {"BLOCKED", "FAILED"}:
            return []
        actions = []
        facts = run.get("facts") or {}
        review = facts.get("review") or {}
        if (run.get("phase") == "BLOCKED" and review.get("verdict") in {"CHANGES_REQUESTED", "INCONCLUSIVE"}
                and "pr_test" not in facts and not run.get("merge_sha")):
            actions.append("OVERRIDE_REVIEW")
        actions.append("RETRY")
        return actions

    @staticmethod
    def _recovery_binding(run: Mapping[str, Any]) -> str:
        return binding({
            "recovery": run["id"], "phase": run["phase"],
            "head": run.get("head_sha"), "merge": run.get("merge_sha"),
            "policy": run["policy_digest"],
        })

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
        recovery_actions = self._recovery_available(run)
        if recovery_actions and run.get("policy_digest") == self.policy_digest:
            run["recovery"] = {
                "binding": self._recovery_binding(run),
                "message": "Retry from the failed stage or override a blocked AI review.",
                "actions": recovery_actions,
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

    def read_evidence(self, run_id: str, index: int) -> dict[str, Any]:
        """Safely read an attached JSON evidence artifact for display in the operator console."""
        run = self.get_run(run_id)
        items = run.get("evidence") or []
        if index < 0 or index >= len(items):
            raise KeyError(f"evidence {index}")
        entry = items[index]
        uri = str(entry.get("uri") or "")
        try:
            content = self.artifacts.read_json(uri)
        except Exception:
            content = {"uri": uri, "note": "Artifact content is not available locally."}
        return {"kind": entry.get("kind"), "at": entry.get("at"), "uri": uri, "content": content}

    def _previous_stable(self, target: dict) -> dict | None:
        if not self._valid_image(target.get("image")):
            return None
        for snapshot in self.runtime.list_threads(limit=100):
            run = (snapshot.get("values") or {}).get("release") or {}
            deployed = (run.get("facts") or {}).get("production_deployment") or {}
            if (run.get("kind") == "release" and run.get("phase") == "SUCCEEDED"
                    and run.get("image") == target["image"]
                    and deployed.get("uid") == target["uid"]):
                return {"image": target["image"], "run_id": snapshot["thread_id"]}
        if self.policy.get("allow_pre_existing_rollback", True):
            return {"image": target["image"], "source": "pre_existing_baseline"}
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

    def decide(self, run_id: str, actor: str, action: str, supplied_binding: str) -> dict:
        self._authorized(actor)
        if action == "ROLLBACK":
            return self._rollback(run_id, actor, supplied_binding)
        if action in {"RETRY", "OVERRIDE_REVIEW"}:
            return self._recover_run(run_id, actor, action, supplied_binding)
        if action not in {"APPROVE", "CANCEL"}:
            raise ValueError("unsupported decision")
        snapshot = self.runtime.snapshot(run_id)
        run = self._view(snapshot)
        if run.get("policy_digest") != self.policy_digest:
            raise InvalidResumeEventError("connection or policy changed")
        if run.get("wait", {}).get("binding") != supplied_binding:
            raise InvalidResumeEventError("this decision is stale")
        return self._view(self._resumption(snapshot, actor=str(actor), decision=action, binding=supplied_binding))

    def _recover_run(self, run_id: str, actor: str, action: str, supplied: str) -> dict:
        """Start an audited recovery run for a BLOCKED or FAILED release."""
        parent = self.get_run(run_id)
        recovery = parent.get("recovery") or {}
        if (parent["policy_digest"] != self.policy_digest
                or supplied != recovery.get("binding")
                or action not in (recovery.get("actions") or ())):
            raise InvalidResumeEventError("this recovery action is stale or unavailable")
        now = self.now()
        attempt = int(parent.get("retry_attempt") or 0) + 1
        source = binding({"recovery": run_id, "action": action, "attempt": attempt, "binding": supplied})
        existing = self.index.find_source(source)
        if existing and self.runtime.snapshot(existing["thread_id"]).get("values"):
            return self.get_run(existing["thread_id"])

        facts = parent.get("facts") or {}
        if action == "OVERRIDE_REVIEW":
            start_phase = "PR_TEST"
            note = f"Authorized operator {actor} overrode AI review and resumed at PR tests."
        elif parent.get("image") and self._valid_image(parent.get("image")):
            start_phase = "PREPARE_STAGING" if self._staging_enabled() else "PREPARE_PRODUCTION"
            note = f"Authorized operator {actor} retried deployment using verified image {parent['image']}."
        elif parent.get("merge_sha"):
            start_phase = "BUILD" if "merged_test" in facts and facts["merged_test"].get("status") == "SUCCEEDED" else "MERGED_TEST"
            note = f"Authorized operator {actor} retried post-merge stage {start_phase}."
        else:
            start_phase = "PR_TEST" if "review" in facts and (facts["review"].get("verdict") in {"PASS", "SKIPPED"}) else (
                "REVIEW" if self._model_enabled() else "PR_TEST"
            )
            note = f"Authorized operator {actor} retried pre-merge stage {start_phase}."

        run: dict[str, Any] = {
            "kind": "release", "source_key": source, "number": parent["number"],
            "title": parent["title"], "head_sha": parent["head_sha"],
            "base_sha": parent.get("base_sha", ""), "base_ref": parent.get("base_ref", ""),
            "policy_digest": self.policy_digest, "created_at": now,
            "phase": start_phase, "stage_started": now,
            "timeline": [], "targets": {}, "receipts": {},
            "fix_round": int(parent.get("fix_round") or 0),
            "retry_attempt": attempt, "parent": run_id,
        }
        if parent.get("merge_sha"):
            run["merge_sha"] = parent["merge_sha"]
        if parent.get("image") and start_phase in {"PREPARE_STAGING", "PREPARE_PRODUCTION"}:
            run["image"] = parent["image"]
        self._evidence(run, "recovery_decision", {
            "actor": str(actor), "action": action, "parent_run_id": run_id, "binding": supplied,
        })
        self._entry(run, start_phase, now, note)
        return self._view(self.runtime.start(GRAPH, {
            **new_workflow_state(GRAPH, f"retry-{parent['number']}-{source[:16]}", source), "release": run,
        }))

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
        self._entry(run, "ROLLBACK_DEPLOY", now, f"Authorized rollback ({actor}) to the previous verified image.")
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
    model_cfg = config.get("model") or {}
    model = Model(model_cfg, os.environ) if (model_cfg and model_cfg.get("enabled", True) is not False) else None
    return Pipeline(
        config, data_dir,
        github=GitHub(config["repository"], os.environ),
        kube=Kubernetes(config["environments"], os.environ),
        model=model,
        notifier=Notifier(config.get("notifications"), os.environ),
    )

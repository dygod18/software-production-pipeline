"""Resume-safe wait primitives for human, timer, and external events."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Mapping
from copy import deepcopy
from typing import Any

from spp._core.state import (
    ResumeEvent,
    WaitKind,
    WaitSpec,
    WorkflowStatus,
    patch_runtime,
    to_json_safe,
)

from .validators import validate_resume_event, validate_wait_spec


InterruptFunction = Callable[[dict[str, Any]], Any]


def make_wait_spec(
    state: Mapping[str, Any],
    *,
    kind: WaitKind | str,
    reason: str,
    expected_event: str | None = None,
    next_check_at: str | None = None,
    deadline_at: str | None = None,
    payload: Mapping[str, Any] | None = None,
    wait_id: str | None = None,
) -> WaitSpec:
    """Create a deterministic wait identity from frozen workflow data."""

    identity = state.get("identity") or {}
    runtime = state.get("runtime") or {}
    normalized_kind = WaitKind(getattr(kind, "value", kind))
    normalized_payload = to_json_safe(
        deepcopy(dict(payload or {})), path="wait payload"
    )
    material = {
        "source_key": identity.get("source_key"),
        "phase": runtime.get("phase"),
        "kind": normalized_kind.value,
        "reason": reason,
        "expected_event": expected_event,
        "next_check_at": next_check_at,
        "deadline_at": deadline_at,
        "payload": normalized_payload,
    }
    generated = hashlib.sha256(
        json.dumps(material, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()[:24]
    spec: WaitSpec = {
        "wait_id": wait_id or f"wait-{generated}",
        "kind": normalized_kind.value,
        "reason": reason,
    }
    if expected_event:
        spec["expected_event"] = expected_event
    if next_check_at:
        spec["next_check_at"] = next_check_at
    if deadline_at:
        spec["deadline_at"] = deadline_at
    if normalized_payload:
        spec["payload"] = normalized_payload
    return validate_wait_spec(spec)


def prepare_wait(
    state: Mapping[str, Any], *, wait_spec: Mapping[str, Any]
) -> dict[str, Any]:
    """Persist wait metadata in a node before entering ``await_resume``."""

    wait = validate_wait_spec(wait_spec)
    status = (
        WorkflowStatus.WAITING_HUMAN
        if wait["kind"] == WaitKind.HUMAN
        else WorkflowStatus.WAITING_EXTERNAL
    )
    update = patch_runtime(
        state,
        status=status,
        wait_spec=wait,
        deadline_at=wait.get("deadline_at"),
        last_error=None,
    )
    return update


def _interrupt(payload: dict[str, Any]) -> Any:
    try:
        from langgraph.types import interrupt
    except ImportError as exc:  # pragma: no cover - exercised in deployed runtime
        raise RuntimeError(
            "LangGraph is required to execute await_resume; install project dependencies"
        ) from exc
    return interrupt(payload)


def await_resume(
    state: Mapping[str, Any],
    *,
    interrupt_fn: InterruptFunction | None = None,
) -> dict[str, Any]:
    """Interrupt immediately, validate the resume envelope, then clear the wait.

    Keep this node free of side effects: LangGraph restarts the whole node when an
    interrupt is resumed.
    """

    runtime = state.get("runtime") or {}
    raw_wait = runtime.get("wait_spec")
    if not isinstance(raw_wait, Mapping):
        raise ValueError("await_resume requires runtime.wait_spec")
    wait = validate_wait_spec(raw_wait)
    identity = state.get("identity") or {}
    interrupt_payload = {
        "type": "workflow_wait",
        "workflow_type": identity.get("workflow_type"),
        "business_task_id": identity.get("business_task_id"),
        "wait": deepcopy(wait),
    }
    raw_event = (interrupt_fn or _interrupt)(interrupt_payload)
    if not isinstance(raw_event, Mapping):
        raise ValueError("resume input must be an event object")
    event: ResumeEvent = validate_resume_event(wait, raw_event)
    update = patch_runtime(
        state,
        status=WorkflowStatus.RUNNING,
        wait_spec=None,
        deadline_at=None,
        last_error=None,
    )
    update["resume_event"] = event
    return update

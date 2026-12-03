"""JSON-friendly state contracts shared by all Pi Agent graphs."""

from __future__ import annotations

from collections.abc import Mapping
from copy import deepcopy
from datetime import datetime, timezone
from enum import StrEnum
from typing import Annotated, Any, NotRequired, Required, TypedDict

from .reducers import (
    append_unique_records,
    merge_action_receipts,
    merge_immutable_map,
    merge_latest_map,
)
from .json_safe import to_json_safe


class WorkflowStatus(StrEnum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    WAITING_EXTERNAL = "WAITING_EXTERNAL"
    WAITING_HUMAN = "WAITING_HUMAN"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    BLOCKED = "BLOCKED"
    CANCELLED = "CANCELLED"


class WaitKind(StrEnum):
    TIMER = "TIMER"
    EXTERNAL_EVENT = "EXTERNAL_EVENT"
    HUMAN = "HUMAN"


class Verdict(StrEnum):
    PASS = "PASS"
    FAIL = "FAIL"
    PENDING = "PENDING"
    INCONCLUSIVE = "INCONCLUSIVE"


class ActionStatus(StrEnum):
    PREPARED = "PREPARED"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    UNKNOWN = "UNKNOWN"


class WorkflowIdentity(TypedDict):
    workflow_type: str
    business_task_id: str
    source_key: str
    graph_schema_version: int
    created_at: str


class TaskSpecBinding(TypedDict):
    """Exact approved design contract used to create this workflow thread."""

    task_spec_id: str
    task_spec_version: int
    task_spec_sha256: str
    task_spec_path: str
    status: str


class TriggerContext(TypedDict, total=False):
    event_id: Required[str]
    event_type: Required[str]
    occurred_at: Required[str]
    payload_ref: str


class WaitSpec(TypedDict, total=False):
    wait_id: Required[str]
    kind: Required[WaitKind]
    reason: Required[str]
    expected_event: str
    next_check_at: str
    deadline_at: str
    payload: dict[str, Any]


class ResumeEvent(TypedDict, total=False):
    wait_id: Required[str]
    event_type: Required[str]
    occurred_at: Required[str]
    event_id: str
    actor: str
    payload: dict[str, Any]


class RuntimeState(TypedDict, total=False):
    phase: Required[str]
    status: Required[WorkflowStatus]
    attempts_by_node: Required[dict[str, int]]
    retry_budget: Required[int]
    deadline_at: str
    wait_spec: WaitSpec | None
    last_error: str | dict[str, Any] | None


class ArtifactRef(TypedDict, total=False):
    uri: Required[str]
    sha256: Required[str]
    size_bytes: Required[int]
    media_type: Required[str]
    created_at: Required[str]
    logical_name: str


class EvidenceRef(TypedDict, total=False):
    evidence_id: Required[str]
    kind: Required[str]
    artifact: Required[ArtifactRef]
    captured_at: Required[str]
    summary: str
    producer: str
    correlation: dict[str, str]


class DecisionRecord(TypedDict, total=False):
    decision_id: Required[str]
    decision_type: Required[str]
    outcome: Required[str]
    decided_at: Required[str]
    producer: Required[str]
    evidence_ids: list[str]
    rationale: str
    policy_hash: str


class ActionIntent(TypedDict, total=False):
    idempotency_key: Required[str]
    workflow_task_id: Required[str]
    action_name: Required[str]
    request_hash: Required[str]
    created_at: Required[str]
    request_ref: str
    resource_key: str


class ActionReceiptRef(TypedDict, total=False):
    idempotency_key: Required[str]
    action_name: Required[str]
    request_hash: Required[str]
    status: Required[ActionStatus]
    updated_at: Required[str]
    external_id: str
    response_ref: str
    error: str


class WorkflowResult(TypedDict, total=False):
    status: Required[WorkflowStatus]
    completed_at: Required[str]
    verdict: Verdict
    summary: str
    artifact_refs: list[str]
    unresolved: list[str]


class WorkflowState(TypedDict, total=False):
    identity: Required[WorkflowIdentity]
    task_spec: TaskSpecBinding
    runtime: Required[RuntimeState]
    trigger: TriggerContext
    frozen_context: dict[str, Any]
    evidence_refs: Annotated[list[EvidenceRef], append_unique_records]
    artifact_refs: Annotated[dict[str, ArtifactRef], merge_immutable_map]
    decisions: Annotated[list[DecisionRecord], append_unique_records]
    action_receipts: Annotated[
        dict[str, ActionReceiptRef], merge_action_receipts
    ]
    agent_results: Annotated[dict[str, dict[str, Any]], merge_latest_map]
    pending_action: ActionIntent | None
    resume_event: ResumeEvent | None
    result: WorkflowResult | None


_RUNTIME_FIELDS = {
    "phase",
    "status",
    "attempts_by_node",
    "retry_budget",
    "deadline_at",
    "wait_spec",
    "last_error",
}


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def new_workflow_state(
    workflow_type: str,
    business_task_id: str,
    source_key: str,
    *,
    graph_schema_version: int = 1,
    retry_budget: int = 3,
    frozen_context: Mapping[str, Any] | None = None,
    trigger: TriggerContext | None = None,
) -> WorkflowState:
    """Create a complete, JSON-serializable initial graph state."""

    if not workflow_type.strip():
        raise ValueError("workflow_type is required")
    if not business_task_id.strip():
        raise ValueError("business_task_id is required")
    if not source_key.strip():
        raise ValueError("source_key is required")
    if graph_schema_version < 1:
        raise ValueError("graph_schema_version must be positive")
    if retry_budget < 0:
        raise ValueError("retry_budget cannot be negative")

    state: WorkflowState = {
        "identity": {
            "workflow_type": workflow_type,
            "business_task_id": business_task_id,
            "source_key": source_key,
            "graph_schema_version": graph_schema_version,
            "created_at": utc_now_iso(),
        },
        "runtime": {
            "phase": "created",
            "status": WorkflowStatus.PENDING.value,
            "attempts_by_node": {},
            "retry_budget": retry_budget,
            "wait_spec": None,
            "last_error": None,
        },
        "frozen_context": to_json_safe(
            deepcopy(dict(frozen_context or {})), path="state.frozen_context"
        ),
        "evidence_refs": [],
        "artifact_refs": {},
        "decisions": [],
        "action_receipts": {},
        "agent_results": {},
        "pending_action": None,
        "resume_event": None,
        "result": None,
    }
    if trigger is not None:
        state["trigger"] = to_json_safe(
            deepcopy(trigger), path="state.trigger"
        )
    return state


def patch_runtime(
    state: Mapping[str, Any],
    **changes: Any,
) -> dict[str, RuntimeState]:
    """Return a LangGraph update containing a copied, patched runtime object."""

    unknown = set(changes).difference(_RUNTIME_FIELDS)
    if unknown:
        raise ValueError(f"unknown runtime fields: {', '.join(sorted(unknown))}")
    runtime = deepcopy(dict(state.get("runtime") or {}))
    runtime.update(deepcopy(changes))
    runtime = to_json_safe(runtime, path="state.runtime")
    return {"runtime": RuntimeState(**runtime)}

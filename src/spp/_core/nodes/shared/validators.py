"""Deterministic contract validators for graph boundaries."""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from datetime import datetime
from enum import Enum
from typing import Any, TypeVar

from spp._core.state import (
    ActionIntent,
    ActionReceiptRef,
    ActionStatus,
    ArtifactRef,
    ResumeEvent,
    Verdict,
    WaitKind,
    WaitSpec,
    WorkflowState,
    WorkflowStatus,
    to_json_safe,
)


_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_ARTIFACT_URI = re.compile(r"^artifact://sha256/([0-9a-f]{64})$")
_SENSITIVE_FIELDS = {
    "access_key",
    "access_key_id",
    "access_key_secret",
    "api_key",
    "authorization",
    "cookie",
    "credential",
    "password",
    "private_key",
    "secret",
    "security_token",
    "session_token",
    "token",
}
_SENSITIVE_COMPACT_FIELDS = {name.replace("_", "") for name in _SENSITIVE_FIELDS}
E = TypeVar("E", bound=Enum)


class ContractValidationError(ValueError):
    """A state, artifact, action, or resume payload violated its contract."""


def require_fields(
    value: Mapping[str, Any], fields: Iterable[str], *, context: str
) -> None:
    missing = [field for field in fields if value.get(field) in (None, "")]
    if missing:
        raise ContractValidationError(
            f"{context} is missing required fields: {', '.join(missing)}"
        )


def validate_sha256(value: Any, *, field: str = "sha256") -> str:
    text = str(value or "")
    if not _SHA256.fullmatch(text):
        raise ContractValidationError(f"{field} must be lowercase sha256")
    return text


def validate_artifact_uri(value: Any, *, field: str = "artifact URI") -> str:
    """Validate an opaque content-addressed reference, never a path or URL."""

    text = str(value or "")
    if not _ARTIFACT_URI.fullmatch(text):
        raise ContractValidationError(
            f"{field} must use artifact://sha256/<lowercase-sha256>"
        )
    return text


def validate_iso_timestamp(value: Any, *, field: str) -> str:
    text = str(value or "")
    if not text:
        raise ContractValidationError(f"{field} is required")
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ContractValidationError(f"{field} must be an ISO-8601 timestamp") from exc
    if parsed.tzinfo is None:
        raise ContractValidationError(f"{field} must include a timezone")
    return text


def _coerce_enum(value: Any, enum_type: type[E], *, field: str) -> E:
    try:
        return enum_type(getattr(value, "value", value))
    except (TypeError, ValueError) as exc:
        choices = ", ".join(item.value for item in enum_type)
        raise ContractValidationError(f"{field} must be one of: {choices}") from exc


def validate_verdict(
    value: Any,
    *,
    allowed: Iterable[Verdict] | None = None,
) -> Verdict:
    verdict = _coerce_enum(value, Verdict, field="verdict")
    if allowed is not None and verdict not in set(allowed):
        raise ContractValidationError(f"verdict {verdict.value} is not allowed here")
    return verdict


def validate_artifact_ref(reference: Mapping[str, Any]) -> ArtifactRef:
    require_fields(
        reference,
        ("uri", "sha256", "size_bytes", "media_type", "created_at"),
        context="artifact reference",
    )
    digest = validate_sha256(reference["sha256"])
    uri = validate_artifact_uri(reference["uri"])
    if uri != f"artifact://sha256/{digest}":
        raise ContractValidationError("artifact URI must match sha256")
    size = reference["size_bytes"]
    if not isinstance(size, int) or isinstance(size, bool) or size < 0:
        raise ContractValidationError("artifact size_bytes must be a non-negative integer")
    validate_iso_timestamp(reference["created_at"], field="artifact created_at")
    assert_no_secret_fields(reference, path="artifact reference")
    return ArtifactRef(**to_json_safe(dict(reference), path="artifact reference"))


def validate_action_intent(intent: Mapping[str, Any]) -> ActionIntent:
    require_fields(
        intent,
        (
            "idempotency_key",
            "workflow_task_id",
            "action_name",
            "request_hash",
            "created_at",
        ),
        context="action intent",
    )
    validate_sha256(intent["request_hash"], field="action request_hash")
    validate_iso_timestamp(intent["created_at"], field="action created_at")
    if intent.get("request_ref"):
        validate_artifact_uri(intent["request_ref"], field="action request_ref")
    return ActionIntent(**to_json_safe(dict(intent), path="action intent"))


def validate_action_receipt(
    intent: Mapping[str, Any], receipt: Mapping[str, Any]
) -> ActionReceiptRef:
    validated_intent = validate_action_intent(intent)
    result = validate_action_receipt_ref(receipt)
    for field in ("idempotency_key", "action_name", "request_hash"):
        if result[field] != validated_intent[field]:
            raise ContractValidationError(f"action receipt changed {field}")
    return result


def validate_action_receipt_ref(
    receipt: Mapping[str, Any],
) -> ActionReceiptRef:
    """Validate a receipt when its full intent is not present in graph state."""

    require_fields(
        receipt,
        ("idempotency_key", "action_name", "request_hash", "status", "updated_at"),
        context="action receipt",
    )
    validate_sha256(receipt["request_hash"], field="action receipt request_hash")
    status = _coerce_enum(receipt["status"], ActionStatus, field="action status")
    validate_iso_timestamp(receipt["updated_at"], field="action updated_at")
    if receipt.get("response_ref"):
        validate_artifact_uri(receipt["response_ref"], field="action response_ref")
    assert_no_secret_fields(receipt, path="action receipt")
    result = ActionReceiptRef(**to_json_safe(dict(receipt), path="action receipt"))
    result["status"] = status.value
    return result


def validate_wait_spec(wait_spec: Mapping[str, Any]) -> WaitSpec:
    require_fields(wait_spec, ("wait_id", "kind", "reason"), context="wait spec")
    kind = _coerce_enum(wait_spec["kind"], WaitKind, field="wait kind")
    if not str(wait_spec.get("expected_event") or "").strip():
        raise ContractValidationError("wait spec expected_event is required")
    if kind is WaitKind.TIMER and not wait_spec.get("next_check_at"):
        raise ContractValidationError("timer wait requires next_check_at")
    for field in ("next_check_at", "deadline_at"):
        if wait_spec.get(field):
            validate_iso_timestamp(wait_spec[field], field=f"wait {field}")
    assert_no_secret_fields(wait_spec, path="wait spec")
    result = WaitSpec(**to_json_safe(dict(wait_spec), path="wait spec"))
    result["kind"] = kind.value
    return result


def validate_resume_event(
    wait_spec: Mapping[str, Any], event: Mapping[str, Any]
) -> ResumeEvent:
    wait = validate_wait_spec(wait_spec)
    require_fields(
        event,
        ("wait_id", "event_type", "occurred_at"),
        context="resume event",
    )
    if event["wait_id"] != wait["wait_id"]:
        raise ContractValidationError("resume event wait_id does not match active wait")
    expected = wait.get("expected_event")
    if expected and event["event_type"] != expected:
        raise ContractValidationError(
            f"resume event type {event['event_type']!r} does not match {expected!r}"
        )
    validate_iso_timestamp(event["occurred_at"], field="resume occurred_at")
    assert_no_secret_fields(event, path="resume event")
    return ResumeEvent(**to_json_safe(dict(event), path="resume event"))


def assert_no_secret_fields(value: Any, *, path: str = "state") -> None:
    """Reject common credential fields before values enter a checkpoint."""

    if isinstance(value, Mapping):
        for raw_key, child in value.items():
            key = str(raw_key)
            # Normalize camelCase as well as punctuation-separated field names;
            # otherwise ``apiKey`` and ``accessKeySecret`` bypass the durable
            # state boundary while their snake_case equivalents are rejected.
            lowered = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", key).lower()
            lowered = re.sub(r"[^a-z0-9]+", "_", lowered).strip("_")
            compacted = lowered.replace("_", "")
            if (
                lowered in _SENSITIVE_FIELDS
                or any(lowered.endswith(f"_{name}") for name in _SENSITIVE_FIELDS)
                or compacted in _SENSITIVE_COMPACT_FIELDS
                or any(
                    compacted.endswith(name) for name in _SENSITIVE_COMPACT_FIELDS
                )
            ):
                raise ContractValidationError(f"secret field is forbidden at {path}.{key}")
            assert_no_secret_fields(child, path=f"{path}.{key}")
    elif isinstance(value, list | tuple):
        for index, child in enumerate(value):
            assert_no_secret_fields(child, path=f"{path}[{index}]")


def validate_workflow_state(state: Mapping[str, Any]) -> WorkflowState:
    require_fields(state, ("identity", "runtime"), context="workflow state")
    identity = state["identity"]
    runtime = state["runtime"]
    if not isinstance(identity, Mapping) or not isinstance(runtime, Mapping):
        raise ContractValidationError("identity and runtime must be objects")
    require_fields(
        identity,
        (
            "workflow_type",
            "business_task_id",
            "source_key",
            "graph_schema_version",
            "created_at",
        ),
        context="workflow identity",
    )
    version = identity["graph_schema_version"]
    if not isinstance(version, int) or isinstance(version, bool) or version < 1:
        raise ContractValidationError("graph_schema_version must be positive")
    validate_iso_timestamp(identity["created_at"], field="workflow created_at")
    task_spec = state.get("task_spec")
    if task_spec is not None:
        if not isinstance(task_spec, Mapping):
            raise ContractValidationError("task_spec must be an object")
        require_fields(
            task_spec,
            (
                "task_spec_id",
                "task_spec_version",
                "task_spec_sha256",
                "task_spec_path",
                "status",
            ),
            context="TaskSpec binding",
        )
        if task_spec.get("task_spec_id") != identity.get("workflow_type"):
            raise ContractValidationError(
                "TaskSpec id must equal workflow identity type"
            )
        spec_version = task_spec.get("task_spec_version")
        if (
            not isinstance(spec_version, int)
            or isinstance(spec_version, bool)
            or spec_version < 1
        ):
            raise ContractValidationError("TaskSpec version must be positive")
        validate_sha256(
            task_spec.get("task_spec_sha256"), field="task_spec_sha256"
        )
        if task_spec.get("status") != "approved":
            raise ContractValidationError("TaskSpec binding must be approved")
    require_fields(
        runtime,
        ("phase", "status", "attempts_by_node", "retry_budget"),
        context="workflow runtime",
    )
    _coerce_enum(runtime["status"], WorkflowStatus, field="workflow status")
    if not isinstance(runtime["attempts_by_node"], Mapping):
        raise ContractValidationError("attempts_by_node must be an object")
    retry_budget = runtime["retry_budget"]
    if not isinstance(retry_budget, int) or isinstance(retry_budget, bool) or retry_budget < 0:
        raise ContractValidationError("retry_budget must be a non-negative integer")
    if runtime.get("wait_spec") is not None:
        validate_wait_spec(runtime["wait_spec"])
    artifact_refs = state.get("artifact_refs") or {}
    if not isinstance(artifact_refs, Mapping):
        raise ContractValidationError("artifact_refs must be an object")
    for reference in artifact_refs.values():
        if not isinstance(reference, Mapping):
            raise ContractValidationError("artifact_refs values must be objects")
        validate_artifact_ref(reference)
    pending_action = state.get("pending_action")
    if pending_action is not None:
        if not isinstance(pending_action, Mapping):
            raise ContractValidationError("pending_action must be an object")
        validate_action_intent(pending_action)
    action_receipts = state.get("action_receipts") or {}
    if not isinstance(action_receipts, Mapping):
        raise ContractValidationError("action_receipts must be an object")
    for key, receipt in action_receipts.items():
        if not isinstance(receipt, Mapping):
            raise ContractValidationError("action_receipts values must be objects")
        validated_receipt = validate_action_receipt_ref(receipt)
        if key != validated_receipt["idempotency_key"]:
            raise ContractValidationError(
                "action receipt key must equal its idempotency_key"
            )
    result = state.get("result")
    if isinstance(result, Mapping):
        result_artifacts = result.get("artifact_refs") or []
        if not isinstance(result_artifacts, list):
            raise ContractValidationError("result artifact_refs must be a list")
        for reference in result_artifacts:
            validate_artifact_uri(reference, field="result artifact reference")
    assert_no_secret_fields(state)
    return WorkflowState(**to_json_safe(dict(state), path="state"))

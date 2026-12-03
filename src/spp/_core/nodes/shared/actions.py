"""Pure action preparation and routing primitives."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from copy import deepcopy
from datetime import date, datetime
from enum import Enum
from typing import Any

from spp._core.state import (
    ActionIntent,
    ActionReceiptRef,
    ActionStatus,
    ArtifactRef,
    utc_now_iso,
)

from .validators import (
    assert_no_secret_fields,
    validate_action_intent,
    validate_action_receipt,
)


def _json_default(value: Any) -> Any:
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, datetime | date):
        return value.isoformat()
    raise TypeError(f"action request is not JSON serializable: {type(value).__name__}")


def canonical_request_hash(request: Any) -> str:
    encoded = json.dumps(
        request,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=_json_default,
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def prepare_action(
    state: Mapping[str, Any],
    *,
    action_name: str,
    idempotency_key: str,
    request: Any,
    request_ref: ArtifactRef | str | None = None,
    resource_key: str | None = None,
    created_at: str | None = None,
) -> dict[str, Any]:
    """Create an intent and PREPARED receipt without retaining request payload.

    The complete safe request may be persisted separately and supplied through
    ``request_ref``.  Credential values must remain outside both locations.
    """

    if not action_name.strip():
        raise ValueError("action_name is required")
    if not idempotency_key.strip():
        raise ValueError("idempotency_key is required")
    if len(idempotency_key) > 512:
        raise ValueError("idempotency_key is too long")
    identity = state.get("identity") or {}
    task_id = str(identity.get("business_task_id") or "")
    if not task_id:
        raise ValueError("state.identity.business_task_id is required")
    assert_no_secret_fields(request, path="action request")

    request_uri: str | None
    if isinstance(request_ref, Mapping):
        request_uri = str(request_ref.get("uri") or "")
    else:
        request_uri = request_ref
    timestamp = created_at or utc_now_iso()
    intent: ActionIntent = {
        "idempotency_key": idempotency_key,
        "workflow_task_id": task_id,
        "action_name": action_name,
        "request_hash": canonical_request_hash(request),
        "created_at": timestamp,
    }
    if request_uri:
        intent["request_ref"] = request_uri
    if resource_key:
        intent["resource_key"] = resource_key
    validated = validate_action_intent(intent)
    receipt: ActionReceiptRef = {
        "idempotency_key": idempotency_key,
        "action_name": action_name,
        "request_hash": validated["request_hash"],
        "status": ActionStatus.PREPARED.value,
        "updated_at": timestamp,
    }
    return {
        "pending_action": deepcopy(validated),
        "action_receipts": {idempotency_key: receipt},
    }


def action_route(receipt: Mapping[str, Any]) -> str:
    """Map a receipt to a closed routing enum for conditional edges."""

    try:
        status = ActionStatus(getattr(receipt.get("status"), "value", receipt.get("status")))
    except (TypeError, ValueError) as exc:
        raise ValueError("action receipt has an invalid status") from exc
    return {
        ActionStatus.PREPARED: "execute",
        ActionStatus.RUNNING: "reconcile",
        ActionStatus.UNKNOWN: "reconcile",
        ActionStatus.SUCCEEDED: "reuse",
        ActionStatus.FAILED: "failed",
    }[status]


def receipt_update(
    intent: Mapping[str, Any],
    *,
    status: ActionStatus,
    updated_at: str | None = None,
    external_id: str | None = None,
    response_ref: str | None = None,
    error: str | None = None,
) -> dict[str, dict[str, ActionReceiptRef]]:
    receipt: ActionReceiptRef = {
        "idempotency_key": str(intent.get("idempotency_key") or ""),
        "action_name": str(intent.get("action_name") or ""),
        "request_hash": str(intent.get("request_hash") or ""),
        "status": status.value,
        "updated_at": updated_at or utc_now_iso(),
    }
    if external_id:
        receipt["external_id"] = external_id
    if response_ref:
        receipt["response_ref"] = response_ref
    if error:
        receipt["error"] = error
    validated = validate_action_receipt(intent, receipt)
    return {"action_receipts": {validated["idempotency_key"]: validated}}

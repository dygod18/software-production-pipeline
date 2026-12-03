"""Bounded, redacted summaries for node execution observability."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import asdict, is_dataclass
from datetime import date, datetime
from enum import Enum
from typing import Any

from spp._core.pi_usage import merge_pi_usage


MAX_DEPTH = 3
MAX_MAPPING_ITEMS = 16
MAX_SEQUENCE_SAMPLE = 3
MAX_STRING_LENGTH = 320

SECRET_KEYS = {
    "access_key",
    "access_key_id",
    "access_key_secret",
    "access_token",
    "api_key",
    "auth_token",
    "authorization",
    "authorization_header",
    "client_secret",
    "cookie",
    "credentials",
    "password",
    "private_key",
    "refresh_token",
    "secret",
    "secret_key",
    "security_token",
    "session_cookie",
    "session_token",
    "token",
}

SYSTEM_CHANNELS = {
    "identity",
    "task_spec",
    "trigger",
    "frozen_context",
    "runtime",
    "evidence_refs",
    "artifact_refs",
    "decisions",
    "action_receipts",
    "agent_results",
    "pending_action",
    "resume_event",
    "result",
    "trace",
}

ASSIGNMENT_SECRET = re.compile(
    r"(?i)\b(token|password|secret|api[_-]?key|authorization)\b\s*[:=]\s*\S+"
)


def _normalized_key(value: Any) -> str:
    return str(value).lower().replace("-", "_")


def _text(value: Any) -> str:
    text = ASSIGNMENT_SECRET.sub(r"\1=[REDACTED]", str(value))
    if len(text) > MAX_STRING_LENGTH:
        return text[:MAX_STRING_LENGTH] + "…[TRUNCATED]"
    return text


def compact_summary(value: Any, *, depth: int = 0, key: str | None = None) -> Any:
    """Return a small JSON-safe structural summary, never a raw payload dump."""

    if key and _normalized_key(key) in SECRET_KEYS:
        return "[REDACTED]"
    if value is None or isinstance(value, (bool, int, float)):
        return value
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Enum):
        return compact_summary(value.value, depth=depth + 1, key=key)
    if isinstance(value, str):
        return _text(value)
    if isinstance(value, bytes):
        return {"type": "bytes", "size_bytes": len(value)}
    if is_dataclass(value) and not isinstance(value, type):
        return compact_summary(asdict(value), depth=depth, key=key)
    if isinstance(value, Mapping):
        keys = [str(item) for item in value.keys()]
        if depth >= MAX_DEPTH:
            return {"type": "object", "field_count": len(keys), "fields": keys[:MAX_MAPPING_ITEMS]}
        result: dict[str, Any] = {}
        for index, (item_key, item_value) in enumerate(value.items()):
            if index >= MAX_MAPPING_ITEMS:
                result["__truncated_fields__"] = len(value) - MAX_MAPPING_ITEMS
                break
            text_key = str(item_key)
            result[text_key] = compact_summary(
                item_value, depth=depth + 1, key=text_key
            )
        return result
    if isinstance(value, Sequence):
        items = list(value)
        result: dict[str, Any] = {"item_count": len(items)}
        if items and depth < MAX_DEPTH:
            result["sample"] = [
                compact_summary(item, depth=depth + 1)
                for item in items[:MAX_SEQUENCE_SAMPLE]
            ]
        if len(items) > MAX_SEQUENCE_SAMPLE:
            result["sample_truncated"] = len(items) - MAX_SEQUENCE_SAMPLE
        return result
    model_dump = getattr(value, "model_dump", None)
    if callable(model_dump):
        return compact_summary(model_dump(mode="python"), depth=depth, key=key)
    return _text(value)


def summarize_node_input(value: Any) -> dict[str, Any]:
    state = dict(value) if isinstance(value, Mapping) else {}
    identity = state.get("identity") if isinstance(state.get("identity"), Mapping) else {}
    runtime = state.get("runtime") if isinstance(state.get("runtime"), Mapping) else {}
    context = state.get("frozen_context") if isinstance(state.get("frozen_context"), Mapping) else {}
    domain_channels = {
        str(key): compact_summary(item, key=str(key))
        for key, item in state.items()
        if key not in SYSTEM_CHANNELS and item not in (None, [], {}, "")
    }
    return {
        "workflow_type": identity.get("workflow_type"),
        "business_task_id": identity.get("business_task_id"),
        "runtime": compact_summary(
            {
                key: runtime.get(key)
                for key in ("phase", "status", "retry_budget", "deadline_at")
                if key in runtime
            }
        ),
        "context": compact_summary(context),
        "available_channels": sorted(domain_channels),
        "channel_values": compact_summary(domain_channels),
    }


def summarize_node_output(value: Any) -> dict[str, Any]:
    output = dict(value) if isinstance(value, Mapping) else {"value": value}
    summary = {
        "changed_channels": sorted(str(key) for key in output),
        "values": compact_summary(output),
    }
    pi_usage = _find_pi_usage(output)
    if pi_usage:
        # Keep usage at the top level: compact_summary intentionally limits
        # nesting depth, while this small aggregate must remain visible.
        summary["pi_usage"] = pi_usage
    return summary


def _find_pi_usage(value: Any, *, depth: int = 0) -> dict[str, int] | None:
    if depth > 8:
        return None
    found: list[Mapping[str, Any]] = []

    def visit(item: Any, level: int) -> None:
        if level > 8:
            return
        if isinstance(item, Mapping):
            direct = item.get("pi_usage")
            if isinstance(direct, Mapping):
                found.append(direct)
            for key, child in item.items():
                if key != "pi_usage":
                    visit(child, level + 1)
        elif isinstance(item, Sequence) and not isinstance(item, (str, bytes)):
            for child in item[:MAX_SEQUENCE_SAMPLE]:
                visit(child, level + 1)

    visit(value, depth)
    return merge_pi_usage(found)


def summarize_error(value: Any) -> str | None:
    if value in (None, ""):
        return None
    return _text(value)


def summarize_task_failure(value: Any) -> str | None:
    """Keep only a stable exception class for an unhandled task failure."""

    if value in (None, ""):
        return None
    match = re.search(r"\b([A-Za-z_][A-Za-z0-9_]*(?:Error|Exception))\b", str(value))
    return match.group(1) if match else "node execution failed"

"""Transient-failure classification for retry-capable graph nodes.

机器休眠、Wi-Fi 掉线、上游流式响应被掐断，在 Pi / 子进程报错里长得都一样：
``terminated``、``Connection error.``、``Request timed out.``。这类失败代表
"这一次没跑成"，不是"这条业务结论不成立"，因此必须先重跑再考虑阻断。
"""

from __future__ import annotations

from datetime import datetime, timedelta

from spp._core.state import utc_now_iso

TRANSIENT_ERROR_MARKERS = (
    # 本机休眠 / TCP 被中途掐断（undici 报 terminated）
    "terminated",
    "other side closed",
    "socket hang up",
    "stream ended",
    "ended without",
    "connection error",
    "connectionerror",
    "connection aborted",
    "connection reset",
    "connection refused",
    "fetch failed",
    # DNS / 网络不可达
    "nameresolutionerror",
    "failed to resolve",
    "getaddrinfo",
    "eai_again",
    "infra_unavailable",
    # 超时
    "request timed out",
    "command timed out",
    "timed out",
    "timeout",
    # 上游过载 / 限流 / 5xx
    "max retries exceeded",
    "overloaded",
    "rate limit",
    "too many requests",
    "serverbusy",
    "internalservererror",
    "service unavailable",
    "bad gateway",
    "gateway timeout",
)


def looks_transient(message: object) -> bool:
    """Return True when an error message matches a known transient pattern."""

    text = str(message or "").lower()
    return any(marker in text for marker in TRANSIENT_ERROR_MARKERS)


def iso_after(seconds: int, *, base: str | None = None) -> str:
    """Return an ISO-8601 UTC timestamp ``seconds`` after ``base`` (default now)."""

    moment = datetime.fromisoformat(str(base or utc_now_iso()).replace("Z", "+00:00"))
    return (moment + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")

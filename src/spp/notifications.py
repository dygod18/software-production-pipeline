"""Multi-channel release notifications (Slack, Feishu, DingTalk, WeCom, generic webhook) and PR commands."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import re
import time
from collections.abc import Mapping
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_COMMAND_RE = re.compile(
    r"^\s*/spp\s+(?P<cmd>approve|cancel|retry|rollback|override-review)"
    r"(?:\s+(?P<arg>[A-Za-z0-9._:@/-]{4,128}))?\s*$",
    re.IGNORECASE,
)


def parse_pr_command(body: str) -> tuple[str, str] | None:
    """Parse an explicit standalone `/spp <command> [arg]` line from a PR comment.

    Ignores fenced code blocks and quoted lines (`>`) to prevent accidental triggers.
    """
    if not isinstance(body, str) or not body.strip():
        return None
    in_fence = False
    for raw_line in body.splitlines():
        stripped = raw_line.strip()
        if stripped.startswith("```") or stripped.startswith("~~~"):
            in_fence = not in_fence
            continue
        if in_fence or stripped.startswith(">"):
            continue
        match = _COMMAND_RE.fullmatch(raw_line)
        if match:
            return match.group("cmd").lower(), (match.group("arg") or "").strip()
    return None


def _feishu_template(severity: str, milestone: str) -> str:
    if severity == "critical":
        return "red"
    if severity == "action_required":
        return "orange"
    if milestone in {"production_verified", "rolled_back"}:
        return "green"
    return "blue"


def format_payload(channel_type: str, event: Mapping[str, Any]) -> dict[str, Any]:
    """Build a channel-specific webhook payload from a normalized release event."""
    title = str(event.get("title") or "Release Pipeline Update")
    summary = str(event.get("summary") or "")
    milestone = str(event.get("milestone") or "update")
    severity = str(event.get("severity") or "info")
    url = str(event.get("console_url") or "")
    details: list[str] = []
    if event.get("repository"):
        details.append(f"**Repo:** `{event['repository']}`")
    if event.get("pr_number"):
        details.append(f"**PR:** #{event['pr_number']} {event.get('pr_title', '')}".strip())
    if event.get("phase"):
        details.append(f"**Stage:** `{event['phase']}`")
    if event.get("image"):
        details.append(f"**Image:** `{event['image']}`")
    if event.get("rollback_image"):
        details.append(f"**Rollback target:** `{event['rollback_image']}`")
    if event.get("detail"):
        details.append(f"**Detail:** {event['detail']}")
    body_md = "\n".join(filter(None, [summary, "", *details])).strip()

    if channel_type == "feishu":
        elements: list[dict[str, Any]] = [
            {"tag": "div", "text": {"tag": "lark_md", "content": body_md}},
        ]
        if url:
            elements.append({
                "tag": "action",
                "actions": [{
                    "tag": "button",
                    "text": {"tag": "plain_text", "content": "Open Console"},
                    "type": "primary" if severity != "critical" else "danger",
                    "url": url,
                }],
            })
        return {
            "msg_type": "interactive",
            "card": {
                "header": {
                    "title": {"tag": "plain_text", "content": title},
                    "template": _feishu_template(severity, milestone),
                },
                "elements": elements,
            },
        }

    if channel_type == "slack":
        blocks: list[dict[str, Any]] = [
            {"type": "header", "text": {"type": "plain_text", "text": title[:150]}},
            {"type": "section", "text": {"type": "mrkdwn", "text": body_md.replace("**", "*")[:2800]}},
        ]
        if url:
            blocks.append({
                "type": "actions",
                "elements": [{
                    "type": "button",
                    "text": {"type": "plain_text", "text": "Open Console"},
                    "url": url,
                }],
            })
        return {"text": f"{title}: {summary}", "blocks": blocks}

    if channel_type == "dingtalk":
        link_line = f"\n\n[Open Console]({url})" if url else ""
        return {
            "msgtype": "markdown",
            "markdown": {
                "title": title,
                "text": f"### {title}\n\n{body_md}{link_line}",
            },
        }

    if channel_type == "wecom":
        link_line = f"\n\n[Open Console]({url})" if url else ""
        return {
            "msgtype": "markdown",
            "markdown": {"content": f"### {title}\n{body_md}{link_line}"},
        }

    return {
        "schema_version": 1,
        "event": milestone,
        "severity": severity,
        "title": title,
        "summary": summary,
        "repository": event.get("repository"),
        "pr_number": event.get("pr_number"),
        "pr_title": event.get("pr_title"),
        "run_id": event.get("run_id"),
        "phase": event.get("phase"),
        "image": event.get("image"),
        "rollback_image": event.get("rollback_image"),
        "detail": event.get("detail"),
        "console_url": url or None,
    }


def _sign_dingtalk(url: str, secret: str) -> str:
    timestamp = str(int(time.time() * 1000))
    string_to_sign = f"{timestamp}\n{secret}".encode("utf-8")
    digest = hmac.new(secret.encode("utf-8"), string_to_sign, hashlib.sha256).digest()
    sign = base64.b64encode(digest).decode("utf-8")
    sep = "&" if "?" in url else "?"
    return f"{url}{sep}{urlencode({'timestamp': timestamp, 'sign': sign})}"


class Notifier:
    """Dispatch release notifications to configured webhook channels."""

    def __init__(self, settings: Mapping[str, Any] | None, env: Mapping[str, str] | None = None) -> None:
        self.settings = dict(settings or {})
        self.env = env if env is not None else os.environ
        self._opener = build_opener(_NoRedirect())

    @property
    def webhooks(self) -> list[dict[str, Any]]:
        raw = self.settings.get("webhooks")
        return list(raw) if isinstance(raw, list) else []

    def configured_channels(self) -> list[str]:
        return [str(hook.get("type") or "generic") for hook in self.webhooks]

    def _resolve_url(self, hook: Mapping[str, Any]) -> str:
        url = ""
        if hook.get("url_env"):
            url = str(self.env.get(str(hook["url_env"]), "") or "").strip()
        if not url and hook.get("url"):
            url = str(hook["url"]).strip()
        if not url:
            return ""
        parsed = urlsplit(url)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise ValueError("Invalid notification webhook URL")
        if hook.get("type") == "dingtalk" and hook.get("secret_env"):
            secret = str(self.env.get(str(hook["secret_env"]), "") or "").strip()
            if secret:
                url = _sign_dingtalk(url, secret)
        return url

    def send(self, event: Mapping[str, Any]) -> dict[str, Any]:
        """Deliver an event to all matching configured webhooks."""
        milestone = str(event.get("milestone") or "")
        delivered = 0
        errors: list[str] = []
        for idx, hook in enumerate(self.webhooks):
            allowed = hook.get("events")
            if allowed and milestone not in allowed:
                continue
            channel_type = str(hook.get("type") or "generic")
            try:
                url = self._resolve_url(hook)
                if not url:
                    continue
                payload = format_payload(channel_type, event)
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                headers = {"Content-Type": "application/json; charset=utf-8", "User-Agent": "software-production-pipeline"}
                if channel_type == "generic" and hook.get("secret_env"):
                    secret = str(self.env.get(str(hook["secret_env"]), "") or "")
                    if secret:
                        sig = hmac.new(secret.encode("utf-8"), body, hashlib.sha256).hexdigest()
                        headers["X-SPP-Signature-256"] = f"sha256={sig}"
                req = Request(url, data=body, headers=headers, method="POST")
                with self._opener.open(req, timeout=15) as resp:
                    if not 200 <= resp.status < 300:
                        errors.append(f"{channel_type}[{idx}]: HTTP {resp.status}")
                    else:
                        delivered += 1
            except HTTPError as exc:
                exc.close()
                errors.append(f"{channel_type}[{idx}]: HTTP {exc.code}")
            except (URLError, OSError, ValueError, TimeoutError) as exc:
                errors.append(f"{channel_type}[{idx}]: {type(exc).__name__}")
        if errors and delivered == 0:
            return {"status": "FAILED", "delivered": 0, "errors": errors}
        return {"status": "SUCCEEDED", "delivered": delivered, "errors": errors}

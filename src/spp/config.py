"""Load connection scopes without persisting secret values."""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path
from typing import Any, Mapping
from urllib.parse import urlsplit

REPO = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+\Z")
NAME = re.compile(r"[a-z0-9](?:[-a-z0-9.]*[a-z0-9])?\Z")
ENV_NAME = re.compile(r"[A-Z_][A-Z0-9_]*\Z")
REGISTRY_PREFIX = re.compile(r"(?:\*|[a-zA-Z0-9][a-zA-Z0-9._:/-]*)\Z")
WEBHOOK_TYPES = frozenset({"slack", "feishu", "dingtalk", "wecom", "generic"})
CI_MODES = frozenset({"managed", "external"})
VIEWER_PERMISSIONS = frozenset({"read", "triage", "write", "maintain", "admin"})


def binding(value: object) -> str:
    raw = json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(raw.encode()).hexdigest()


def contract_policy_digest(config: Mapping[str, Any]) -> str:
    """Hash only release-contract invariants so operational edits do not break active runs.

    Operational settings like operator_ids, viewer_ids, poll_seconds, observation intervals,
    public_url, and notification channels can change without invalidating in-flight releases.
    """
    repo = config.get("repository") or {}
    envs = config.get("environments") or {}
    policy = config.get("policy") or {}
    env_contract = {}
    for target in ("staging", "production"):
        if target in envs and isinstance(envs[target], Mapping):
            entry = envs[target]
            env_contract[target] = {
                "namespace": entry.get("namespace"),
                "deployment": entry.get("deployment"),
                "container": entry.get("container"),
                "health_url": entry.get("health_url"),
                "verify_webhook_url": entry.get("verify_webhook_url"),
            }
    return binding({
        "repository": {
            "repository": repo.get("repository"),
            "workflow": repo.get("workflow", "software-production.yml"),
            "platform": repo.get("platform", "linux/amd64"),
            "ci_mode": repo.get("ci_mode", "managed"),
            "allowed_registries": list(repo.get("allowed_registries") or ["ghcr.io/"]),
            "image_repository": repo.get("image_repository"),
        },
        "environments": env_contract,
        "policy": {
            "repair_paths": list(policy.get("repair_paths") or ["src/", "app/"]),
            "fix_rounds": policy.get("fix_rounds", 2),
        },
    })


def object_url(value: object, *, https_only: bool = False) -> bool:
    try:
        parsed = urlsplit(str(value))
        return bool(parsed.hostname and not parsed.username and not parsed.password and
                    not parsed.query and not parsed.fragment and
                    parsed.scheme in ({"https"} if https_only else {"https", "http"}))
    except ValueError:
        return False


def _validate_id_list(raw: object, field: str) -> list[str]:
    if not isinstance(raw, list) or any(
        not str(identity).isdigit() or int(identity) <= 0 for identity in raw
    ):
        raise ValueError(f"{field} must be a list of positive GitHub user IDs")
    return sorted({str(identity) for identity in raw})


def load(path: str | Path) -> dict[str, Any]:
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError("config must be an object")
    return normalize(raw)


def normalize(value: Mapping[str, Any]) -> dict[str, Any]:
    config = dict(value)
    for key in ("repository", "environments", "model", "policy", "notifications"):
        if key in config and config[key] is not None and not isinstance(config[key], dict):
            raise ValueError(f"{key} must be an object")
        config[key] = dict(config.get(key) or {})

    config["operator_ids"] = _validate_id_list(config.setdefault("operator_ids", []), "operator_ids")
    config["viewer_ids"] = _validate_id_list(config.setdefault("viewer_ids", []), "viewer_ids")
    allow_repo_viewers = config.setdefault("allow_repo_viewers", False)
    if not isinstance(allow_repo_viewers, bool):
        raise ValueError("allow_repo_viewers must be a boolean")

    public_url = config.setdefault("public_url", "http://127.0.0.1:8080").rstrip("/")
    parsed = urlsplit(public_url)
    if not object_url(public_url) or parsed.path or (
        parsed.scheme != "https" and parsed.hostname not in {"127.0.0.1", "localhost", "::1"}
    ):
        raise ValueError("public_url must be an HTTPS origin or loopback HTTP origin")
    config["public_url"] = public_url

    policy = config["policy"]
    for key, default, minimum, maximum in (
        ("poll_seconds", 30, 1, 3600),
        ("observation_seconds", 86400, 1, 604800),
        ("action_timeout_seconds", 3600, 20, 259200),
        ("fix_rounds", 2, 0, 2),
    ):
        number = policy.setdefault(key, default)
        if type(number) is not int or not minimum <= number <= maximum:
            raise ValueError(f"policy.{key} must be an integer between {minimum} and {maximum}")

    default_obs_check = min(300, policy["observation_seconds"])
    obs_check = policy.setdefault("observation_check_seconds", default_obs_check)
    if type(obs_check) is not int or not 1 <= obs_check <= 86400:
        raise ValueError("policy.observation_check_seconds must be an integer between 1 and 86400")

    for flag, default in (
        ("auto_rollback_on_failure", False),
        ("invalidate_on_base_change", False),
        ("allow_pre_existing_rollback", True),
        ("admit_recent_merges", False),
    ):
        val = policy.setdefault(flag, default)
        if not isinstance(val, bool):
            raise ValueError(f"policy.{flag} must be a boolean")

    paths = policy.setdefault("repair_paths", ["src/", "app/"])
    if not isinstance(paths, list) or any(
        not isinstance(path, str) or not path or path.startswith(("/", ".")) or ".." in path.split("/")
        for path in paths
    ):
        raise ValueError("policy.repair_paths must contain relative path prefixes")

    for section in ("repository", "environments", "model"):
        for name, val in config[section].items():
            if name.endswith("_env") and (not isinstance(val, str) or not ENV_NAME.fullmatch(val)):
                raise ValueError(f"{section}.{name} must name an environment variable")

    repo = config["repository"]
    if repo:
        if not REPO.fullmatch(str(repo.get("repository", ""))):
            raise ValueError("repository.repository must be owner/name")
        ci_mode = repo.setdefault("ci_mode", "managed")
        if ci_mode not in CI_MODES:
            raise ValueError("repository.ci_mode must be 'managed' or 'external'")
        allow_custom = repo.setdefault("allow_custom_workflow", False)
        if not isinstance(allow_custom, bool):
            raise ValueError("repository.allow_custom_workflow must be a boolean")
        registries = repo.setdefault("allowed_registries", ["ghcr.io/"])
        if not isinstance(registries, list) or not registries or any(
            not isinstance(item, str) or not REGISTRY_PREFIX.fullmatch(item) or ".." in item.split("/")
            for item in registries
        ):
            raise ValueError("repository.allowed_registries must be a non-empty list of registry prefixes or '*'")
        image_repo = repo.get("image_repository")
        if image_repo is not None:
            if not isinstance(image_repo, str) or not REGISTRY_PREFIX.fullmatch(image_repo) or ".." in image_repo.split("/"):
                raise ValueError("repository.image_repository must be a valid image repository prefix")
            prefix = image_repo.rstrip("/") + "/"
            if image_repo not in registries and prefix not in registries and "*" not in registries:
                # Allow exact image_repository prefix automatically
                repo["allowed_registries"] = [*registries, image_repo.rsplit("/", 1)[0] + "/" if "/" in image_repo else image_repo]
        viewer_perm = repo.setdefault("viewer_permission", "write")
        if viewer_perm not in VIEWER_PERMISSIONS:
            raise ValueError("repository.viewer_permission must be one of read, triage, write, maintain, admin")
        req_checks = repo.get("required_checks")
        if req_checks is not None and (
            not isinstance(req_checks, list) or any(not isinstance(item, str) or not item.strip() for item in req_checks)
        ):
            raise ValueError("repository.required_checks must be a list of non-empty check names")

    envs = config["environments"]
    for target in ("staging", "production"):
        if target not in envs:
            continue
        env = envs[target]
        if not isinstance(env, dict) or any(not NAME.fullmatch(str(env.get(k, "")))
                                            for k in ("namespace", "deployment", "container")):
            raise ValueError(f"{target} requires namespace, deployment and container names")
        has_health = bool(env.get("health_url"))
        has_verifier = bool(env.get("verify_webhook_url"))
        if not has_health and not has_verifier:
            raise ValueError(f"{target} requires a health_url or verify_webhook_url without embedded credentials")
        if has_health and not object_url(env.get("health_url")):
            raise ValueError(f"{target} requires a health_url without embedded credentials")
        if has_verifier and not object_url(env.get("verify_webhook_url")):
            raise ValueError(f"{target} requires a verify_webhook_url without embedded credentials")
        token_env = env.get("verify_webhook_token_env")
        if token_env is not None and (not isinstance(token_env, str) or not ENV_NAME.fullmatch(token_env)):
            raise ValueError(f"{target}.verify_webhook_token_env must name an environment variable")
        max_restarts = env.get("max_restart_delta")
        if max_restarts is not None and (type(max_restarts) is not int or max_restarts < 0 or max_restarts > 1000):
            raise ValueError(f"{target}.max_restart_delta must be an integer between 0 and 1000")

    stage = envs.get("staging")
    prod = envs.get("production")
    if stage and prod and (stage["namespace"], stage["deployment"]) == (prod["namespace"], prod["deployment"]):
        raise ValueError("staging and production must be distinct Deployments")

    model = config["model"]
    if model and model.get("enabled", True) is not False:
        if not object_url(model.get("base_url")):
            raise ValueError("model.base_url must be a URL without embedded credentials")

    notifications = config["notifications"]
    for flag, default in (("pr_comments", True), ("pr_commands", False)):
        val = notifications.setdefault(flag, default)
        if not isinstance(val, bool):
            raise ValueError(f"notifications.{flag} must be a boolean")
    webhooks = notifications.setdefault("webhooks", [])
    if not isinstance(webhooks, list):
        raise ValueError("notifications.webhooks must be a list")
    for idx, hook in enumerate(webhooks):
        if not isinstance(hook, dict):
            raise ValueError(f"notifications.webhooks[{idx}] must be an object")
        kind = hook.setdefault("type", "generic")
        if kind not in WEBHOOK_TYPES:
            raise ValueError(f"notifications.webhooks[{idx}].type must be one of {sorted(WEBHOOK_TYPES)}")
        url_env = hook.get("url_env")
        url = hook.get("url")
        if url_env is not None and (not isinstance(url_env, str) or not ENV_NAME.fullmatch(url_env)):
            raise ValueError(f"notifications.webhooks[{idx}].url_env must name an environment variable")
        if url is not None and not object_url(url):
            raise ValueError(f"notifications.webhooks[{idx}].url must be a valid HTTP(S) URL")
        if not url_env and not url:
            raise ValueError(f"notifications.webhooks[{idx}] requires url_env or url")
        events = hook.get("events")
        if events is not None and (
            not isinstance(events, list) or any(not isinstance(item, str) or not item for item in events)
        ):
            raise ValueError(f"notifications.webhooks[{idx}].events must be a list of event names")

    return config

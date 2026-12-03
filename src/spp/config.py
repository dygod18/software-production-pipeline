"""Load the three connection scopes without persisting their secret values."""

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


def binding(value: object) -> str:
    raw = json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(raw.encode()).hexdigest()


def object_url(value: object, *, https_only: bool = False) -> bool:
    try:
        parsed = urlsplit(str(value))
        return bool(parsed.hostname and not parsed.username and not parsed.password and
                    not parsed.query and not parsed.fragment and
                    parsed.scheme in ({"https"} if https_only else {"https", "http"}))
    except ValueError:
        return False


def load(path: str | Path) -> dict[str, Any]:
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError("config must be an object")
    return normalize(raw)


def normalize(value: Mapping[str, Any]) -> dict[str, Any]:
    config = dict(value)
    for key in ("repository", "environments", "model", "policy"):
        if key in config and not isinstance(config[key], dict):
            raise ValueError(f"{key} must be an object")
        config.setdefault(key, {})
    config.setdefault("operator_ids", [])
    if not isinstance(config["operator_ids"], list) or any(
        not str(identity).isdigit() or int(identity) <= 0 for identity in config["operator_ids"]
    ):
        raise ValueError("operator_ids must be a list of positive GitHub user IDs")
    config["operator_ids"] = sorted({str(identity) for identity in config["operator_ids"]})
    public_url = config.setdefault("public_url", "http://127.0.0.1:8080").rstrip("/")
    parsed = urlsplit(public_url)
    if not object_url(public_url) or parsed.path or (
        parsed.scheme != "https" and parsed.hostname not in {"127.0.0.1", "localhost", "::1"}
    ):
        raise ValueError("public_url must be an HTTPS origin or loopback HTTP origin")
    config["public_url"] = public_url
    for key, default, minimum, maximum in (
        ("poll_seconds", 30, 1, 3600),
        ("observation_seconds", 86400, 1, 604800),
        ("action_timeout_seconds", 3600, 20, 259200),
        ("fix_rounds", 2, 0, 2),
    ):
        number = config["policy"].setdefault(key, default)
        if type(number) is not int or not minimum <= number <= maximum:
            raise ValueError(f"policy.{key} must be an integer between {minimum} and {maximum}")
    paths = config["policy"].setdefault("repair_paths", ["src/", "app/"])
    if not isinstance(paths, list) or any(
        not isinstance(path, str) or not path or path.startswith(("/", ".")) or ".." in path.split("/")
        for path in paths
    ):
        raise ValueError("policy.repair_paths must contain relative path prefixes")
    for section in ("repository", "environments", "model"):
        for name, val in config[section].items():
            if name.endswith("_env") and (not isinstance(val, str) or not ENV_NAME.fullmatch(val)):
                raise ValueError(f"{section}.{name} must name an environment variable")
    if config["repository"] and not REPO.fullmatch(str(config["repository"].get("repository", ""))):
        raise ValueError("repository.repository must be owner/name")
    for target in ("staging", "production"):
        if target not in config["environments"]:
            continue
        env = config["environments"][target]
        if not isinstance(env, dict) or any(not NAME.fullmatch(str(env.get(k, "")))
                                          for k in ("namespace", "deployment", "container")):
            raise ValueError(f"{target} requires namespace, deployment and container names")
        if not object_url(env.get("health_url")):
            raise ValueError(f"{target} requires a health_url without embedded credentials")
    stage = config["environments"].get("staging")
    prod = config["environments"].get("production")
    if stage and prod and (stage["namespace"], stage["deployment"]) == (prod["namespace"], prod["deployment"]):
        raise ValueError("staging and production must be distinct Deployments")
    if config["model"] and not object_url(config["model"].get("base_url")):
        raise ValueError("model.base_url must be a URL without embedded credentials")
    return config

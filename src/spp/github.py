"""GitHub App adapter for managed workflows, BYO-CI checks, webhooks, and PR commands."""

from __future__ import annotations

import base64
import hashlib
import hmac
import io
import json
import re
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from collections.abc import Mapping
from datetime import datetime
from pathlib import Path
from typing import Any

from .contracts import is_allowed_image


_API = "https://api.github.com"
_WEB = "https://github.com"
_API_VERSION = "2026-03-10"
_SHA = re.compile(r"[0-9a-f]{40}")
_DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
_PLATFORMS = {"linux/amd64", "linux/arm64"}
_MAX_JSON = 2 * 1024 * 1024
_MAX_DIFF = 192 * 1024
_TEMPLATE = Path(__file__).with_name("templates") / "software-production.yml"
_PERM_ORDER = {"none": 0, "read": 1, "triage": 2, "write": 3, "maintain": 4, "admin": 5}
_PINNED_IN_TEXT = re.compile(r"([a-zA-Z0-9][a-zA-Z0-9._:/-]*@sha256:[0-9a-f]{64})")


class GitHubError(RuntimeError):
    def __init__(self, message: str, *, status: int | None = None):
        super().__init__(message)
        self.status = status


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def verify_webhook_signature(secret: str, payload: bytes, signature_header: str) -> bool:
    """Verify GitHub X-Hub-Signature-256 header using constant-time HMAC comparison."""
    if not secret or not signature_header or not signature_header.startswith("sha256="):
        return False
    expected = "sha256=" + hmac.new(secret.encode("utf-8"), payload, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, signature_header.strip())


def _json_bytes(value: Any) -> bytes:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=True).encode()


def _hash_token(value: str) -> str:
    if not value:
        raise GitHubError("An action ID is required")
    return hashlib.sha256(value.encode()).hexdigest()


def _sha(value: str) -> str:
    if not isinstance(value, str) or not _SHA.fullmatch(value):
        raise GitHubError("A full lowercase Git SHA is required")
    return value


def _quote(value: Any) -> str:
    return urllib.parse.quote(str(value), safe="")


def _run_title(action_id: str, sha: str, publish: bool) -> str:
    mode = "publish" if publish else "test"
    return f"spp-{mode}-{_hash_token(action_id)}-{_sha(sha)}"


def _check_path(path: str, *, writable: bool = True) -> Path:
    parts = path.split("/")
    allowed = re.fullmatch(r"[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*", path)
    if not allowed or len(path) > 240 or any(
        not p or p in {".", ".."} or p.startswith(".") for p in parts
    ):
        raise GitHubError("The repair contains an unsupported patch path")
    if writable and parts[0].lower() in {"dockerfile", "makefile", "compose.yml", "compose.yaml", "scripts", "build"}:
        raise GitHubError("The repair contains a protected patch path")
    if writable and any(p.lower() in {"package.json", "package-lock.json", "pyproject.toml", "requirements.txt",
                         "go.mod", "go.sum", "pom.xml",
                         "cargo.toml", "cargo.lock", "release-policy.yml", "release-policy.yaml"}
           for p in parts):
        raise GitHubError("The repair contains a protected patch path")
    return Path(*parts)


class GitHub:
    def __init__(self, settings: Mapping[str, Any], env: Mapping[str, str]):
        self.settings, self.env = settings, env
        self.repository = str(settings.get("repository") or "")
        if self.repository and not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", self.repository):
            raise GitHubError("GitHub repository must be owner/name")
        if any(part in {".", ".."} for part in self.repository.split("/")):
            raise GitHubError("GitHub repository must be owner/name")
        self.owner = self.repository.split("/")[0]
        self.prefix = f"/repos/{self.repository}"
        self.workflow = str(settings.get("workflow") or "software-production.yml")
        if not re.fullmatch(r"[A-Za-z0-9_-]+\.ya?ml", self.workflow):
            raise GitHubError("GitHub workflow must be a YAML filename")
        self.workflow_path = f".github/workflows/{self.workflow}"
        self.platform = str(settings.get("platform") or "linux/amd64")
        if self.platform not in _PLATFORMS:
            raise GitHubError("Platform must be linux/amd64 or linux/arm64")
        self.ci_mode = str(settings.get("ci_mode") or "managed")
        self.allow_custom_workflow = bool(settings.get("allow_custom_workflow", False))
        self.allowed_registries = list(settings.get("allowed_registries") or ["ghcr.io/"])
        self.image_repository = str(settings.get("image_repository") or "")
        self.required_checks = list(settings.get("required_checks") or [])
        self.viewer_permission = str(settings.get("viewer_permission") or "write")
        self._installation_cache: tuple[str, float] = ("", 0)
        self._notice_bot_login = ""
        self._opener = urllib.request.build_opener(_NoRedirect())

    @property
    def template(self) -> bytes:
        return _TEMPLATE.read_bytes()

    def webhook_secret(self) -> str:
        env_name = str(self.settings.get("webhook_secret_env") or "")
        return str(self.env.get(env_name, "") or "") if env_name else ""

    def _http(self, method: str, url: str, *, headers=None, payload=None, limit=_MAX_JSON):
        request = urllib.request.Request(url, data=payload, headers=headers or {}, method=method)
        try:
            with self._opener.open(request, timeout=30) as response:
                data = response.read(limit + 1)
                if len(data) > limit:
                    raise GitHubError("GitHub response exceeds its size limit")
                return response.status, response.headers, data
        except urllib.error.HTTPError as exc:
            code, headers = exc.code, exc.headers
            exc.close()
            if code in {301, 302, 307, 308}:
                return code, headers, b""
            raise GitHubError(f"GitHub returned HTTP {code}", status=code) from None
        except (OSError, TimeoutError):
            raise GitHubError("GitHub request outcome could not be confirmed") from None

    def _api_response(self, method: str, path: str, body=None, *, accept=None, token=None):
        if not path.startswith("/") or path.startswith("//"):
            raise GitHubError("Invalid GitHub API path")
        return self._http(
            method, _API + path,
            headers={
                "Authorization": f"Bearer {token or self._installation_token()}",
                "Accept": accept or "application/vnd.github+json",
                "Content-Type": "application/json",
                "User-Agent": "software-production-pipeline",
                "X-GitHub-Api-Version": _API_VERSION,
            },
            payload=_json_bytes(body) if body is not None else None,
            limit=_MAX_DIFF if accept == "application/vnd.github.diff" else _MAX_JSON,
        )

    def _api(self, method: str, path: str, body=None, *, accept=None):
        status, _, data = self._api_response(method, path, body, accept=accept)
        if status not in {200, 201, 202, 204}:
            raise GitHubError("Unexpected GitHub response", status=status)
        if accept == "application/vnd.github.diff":
            return data.decode("utf-8", errors="strict")
        return self._decode(data)

    @staticmethod
    def _decode(data: bytes):
        if not data:
            return {}
        try:
            return json.loads(data)
        except (ValueError, UnicodeError):
            raise GitHubError("GitHub returned an invalid JSON response") from None

    def _app_token(self, now: float) -> str:
        settings = self.settings
        app_id = str(settings.get("app_id") or "")
        key = self.env.get(str(settings.get("private_key_env") or ""), "")
        if not app_id.isdigit() or not key:
            raise GitHubError("GitHub App ID and private key are required")
        from cryptography.hazmat.primitives import hashes, serialization
        from cryptography.hazmat.primitives.asymmetric import padding, rsa

        def encode(value: bytes) -> bytes:
            return base64.urlsafe_b64encode(value).rstrip(b"=")

        claims = {"iat": int(now) - 60, "exp": int(now) + 540, "iss": app_id}
        unsigned = encode(_json_bytes({"alg": "RS256", "typ": "JWT"})) + b"." + encode(_json_bytes(claims))
        try:
            private_key = serialization.load_pem_private_key(key.replace("\\n", "\n").encode(), password=None)
            if not isinstance(private_key, rsa.RSAPrivateKey):
                raise ValueError
            jwt = unsigned + b"." + encode(private_key.sign(unsigned, padding.PKCS1v15(), hashes.SHA256()))
        except (TypeError, ValueError):
            raise GitHubError("GitHub App key must be an unencrypted RSA PEM") from None
        return jwt.decode("ascii")

    def _installation_token(self) -> str:
        token, expires = self._installation_cache
        now = time.time()
        if token and expires > now + 90:
            return token
        installation = str(self.settings.get("installation_id") or "")
        if not installation.isdigit():
            raise GitHubError("GitHub App installation ID is required")
        jwt = self._app_token(now)
        try:
            status, _, raw = self._api_response(
                "POST", f"/app/installations/{installation}/access_tokens",
                {"repositories": [self.repository.split("/")[1]]}, token=jwt,
            )
        except GitHubError as exc:
            if exc.status == 422:
                raise GitHubError(
                    "GitHub rejected the scoped token request (HTTP 422). "
                    "Check that the repository is selected in the GitHub App installation settings.",
                    status=422,
                ) from None
            raise
        grant = self._decode(raw)
        token = str(grant.get("token") or "")
        try:
            expires = datetime.fromisoformat(str(grant.get("expires_at")).replace("Z", "+00:00")).timestamp()
        except (ValueError, TypeError):
            raise GitHubError("Invalid GitHub installation token expiry") from None
        if status != 201 or not token or expires <= now:
            raise GitHubError("Could not obtain a scoped GitHub installation token")
        self._installation_cache = (token, expires)
        return token

    def authorization_url(self, redirect_uri: str, state: str) -> str:
        client_id = str(self.settings.get("client_id") or "")
        if not client_id or not state:
            raise GitHubError("GitHub OAuth client ID and state are required")
        return _WEB + "/login/oauth/authorize?" + urllib.parse.urlencode({
            "client_id": client_id, "redirect_uri": redirect_uri, "state": state,
        })

    def login(self, code: str, redirect_uri: str) -> dict[str, Any]:
        settings = self.settings
        client_id = str(settings.get("client_id") or "")
        secret = self.env.get(str(settings.get("client_secret_env") or ""), "")
        if not code or not client_id or not secret:
            raise GitHubError("GitHub OAuth client credentials and authorization code are required")
        status, _, data = self._http(
            "POST", _WEB + "/login/oauth/access_token",
            headers={"Accept": "application/json", "Content-Type": "application/x-www-form-urlencoded"},
            payload=urllib.parse.urlencode({
                "client_id": client_id, "client_secret": secret, "code": code, "redirect_uri": redirect_uri,
            }).encode(),
        )
        token = self._decode(data).get("access_token")
        if status != 200 or not token:
            raise GitHubError("GitHub sign-in could not be completed")
        status, _, user_data = self._api_response("GET", "/user", token=token)
        user = self._decode(user_data)
        identity, login = user.get("id"), user.get("login")
        if status != 200 or not isinstance(identity, int) or not isinstance(login, str) or not login:
            raise GitHubError("GitHub did not return an authenticated user")
        permission = self._api("GET", f"{self.prefix}/collaborators/{_quote(login)}/permission")
        perm_name = str(permission.get("permission") or "none").lower()
        required = _PERM_ORDER.get(self.viewer_permission, _PERM_ORDER["write"])
        if _PERM_ORDER.get(perm_name, 0) < required:
            raise GitHubError(f"GitHub repository {self.viewer_permission} permission is required", status=403)
        return {"id": identity, "login": login, "permission": perm_name}

    def _repository(self) -> dict[str, Any]:
        if not self.repository:
            raise GitHubError("Connect a GitHub repository first")
        repo = self._api("GET", self.prefix)
        if repo.get("archived") or repo.get("disabled"):
            raise GitHubError("GitHub repository does not accept releases")
        if str(repo.get("full_name") or "").lower() != self.repository.lower():
            raise GitHubError("GitHub returned a different repository")
        if not isinstance(repo.get("id"), int) or not repo.get("default_branch"):
            raise GitHubError("GitHub repository identity is incomplete")
        return repo

    def _contents(self, path: str, ref: str) -> dict[str, Any] | None:
        try:
            return self._api("GET", f"{self.prefix}/contents/{urllib.parse.quote(path, safe='/')}?ref={_quote(ref)}")
        except GitHubError as exc:
            if exc.status == 404:
                return None
            raise

    @staticmethod
    def _content_bytes(data: Mapping[str, Any] | None) -> bytes | None:
        if not data or data.get("type", "file") != "file" or data.get("encoding") != "base64":
            return None
        try:
            return base64.b64decode("".join(data["content"].split()), validate=True)
        except (KeyError, TypeError, ValueError, AttributeError):
            return None

    def _trusted_workflow(self, git_ref: str) -> bool:
        content = self._content_bytes(self._contents(self.workflow_path, git_ref))
        if content is None:
            return False
        if self.allow_custom_workflow:
            return len(content.strip()) > 0
        return content == self.template

    def _workflow(self) -> dict[str, Any]:
        workflow = self._api("GET", f"{self.prefix}/actions/workflows/{_quote(self.workflow)}")
        if workflow.get("path") != self.workflow_path or workflow.get("state") != "active":
            raise GitHubError("Managed workflow is not active at its configured path")
        return workflow

    def discover(self) -> dict[str, Any]:
        repo = self._repository()
        default_branch = str(repo["default_branch"])
        if self.ci_mode == "external":
            return {
                "ci_mode": "external",
                "dockerfile_ready": True,
                "managed_workflow_ready": True,
                "repo_id": repo["id"], "default_branch": default_branch, "repository": repo["full_name"],
                "workflow": self.workflow, "platform": self.platform, "private": bool(repo.get("private")),
            }
        dockerfile_ready = True
        if not self.allow_custom_workflow:
            dockerfile = self._content_bytes(self._contents("Dockerfile", default_branch))
            dockerfile_ready = bool(dockerfile and re.search(
                rb"^\s*FROM[ \t]+[^\r\n]+[ \t]+AS[ \t]+test[ \t]*$", dockerfile,
                flags=re.IGNORECASE | re.MULTILINE,
            ))
        return {
            "ci_mode": "managed",
            "dockerfile_ready": dockerfile_ready,
            "repo_id": repo["id"], "default_branch": default_branch, "repository": repo["full_name"],
            "managed_workflow_ready": self._trusted_workflow(default_branch), "workflow": self.workflow,
            "platform": self.platform, "private": bool(repo.get("private")),
        }

    def _same_repo(self, item: Mapping[str, Any]) -> bool:
        for name in ("head", "base"):
            found = str(((item.get(name) or {}).get("repo") or {}).get("full_name") or "")
            if found.lower() != self.repository.lower():
                return False
        return True

    def _pulls_raw(self, suffix: str) -> list[dict[str, Any]]:
        return self._api("GET", f"{self.prefix}/pulls?{suffix}")

    @staticmethod
    def _is_merged(pull: Mapping[str, Any]) -> bool:
        merged = pull.get("merged")
        return merged is True or (merged is None and bool(pull.get("merged_at")))

    @staticmethod
    def _pull_record(raw: Mapping[str, Any]) -> dict[str, Any]:
        merged = GitHub._is_merged(raw)
        head, base = raw["head"], raw["base"]
        return {
            "number": raw["number"], "head_sha": _sha(head["sha"]), "base_sha": _sha(base["sha"]),
            "merge_sha": _sha(raw["merge_commit_sha"]) if merged and raw.get("merge_commit_sha") else None,
            "merged": merged, "closed": raw.get("state") == "closed", "draft": bool(raw.get("draft")),
            "head_ref": str(head.get("ref") or ""), "base_ref": str(base.get("ref") or ""),
            "title": str(raw.get("title") or ""), "author": str((raw.get("user") or {}).get("login") or ""),
        }

    def pulls(self, *, max_pages: int = 1) -> list[dict[str, Any]]:
        pulls: list[dict[str, Any]] = []
        for page in range(1, max(1, min(max_pages, 5)) + 1):
            items = self._pulls_raw(f"state=all&sort=updated&direction=desc&per_page=100&page={page}")
            for pull in items:
                head_ref = str((pull.get("head") or {}).get("ref") or "")
                if not self._same_repo(pull) or head_ref.startswith("spp/setup-"):
                    continue
                if not self._is_merged(pull) and pull.get("state") != "open":
                    continue
                pulls.append(self._pull_record(pull))
            if len(items) < 100:
                break
        return pulls

    def list_pr_comments(self, number: int) -> list[dict[str, Any]]:
        """Return recent non-bot comments on a PR for operator command processing."""
        path = self._pr_notice_path(number)
        comments = self._api("GET", f"{path}?per_page=100&page=1")
        if not isinstance(comments, list):
            return []
        result = []
        for comment in comments:
            user = comment.get("user") or {}
            if user.get("type") == "Bot":
                continue
            cid = comment.get("id")
            uid = user.get("id")
            if type(cid) is int and type(uid) is int and isinstance(comment.get("body"), str):
                result.append({
                    "id": str(cid),
                    "actor": str(uid),
                    "login": str(user.get("login") or ""),
                    "body": comment["body"],
                    "created_at": str(comment.get("created_at") or ""),
                })
        return result

    def _pr_notice_bot(self) -> str:
        if not self._notice_bot_login:
            status, _, raw = self._api_response("GET", "/app", token=self._app_token(time.time()))
            app = self._decode(raw)
            slug = str(app.get("slug") or "")
            if (status != 200 or str(app.get("id")) != str(self.settings.get("app_id"))
                    or not re.fullmatch(r"[A-Za-z0-9-]{1,100}", slug)):
                raise GitHubError("GitHub App identity could not be verified for PR notifications")
            self._notice_bot_login = slug.lower() + "[bot]"
        return self._notice_bot_login

    def _pr_notice_path(self, number: int) -> str:
        if type(number) is not int or number < 1:
            raise GitHubError("A pull request number is required for a PR notification")
        return f"{self.prefix}/issues/{number}/comments"

    @staticmethod
    def _pr_notice_marker(action_id: str) -> str:
        return f"<!-- spp-pr-notice:{_hash_token(action_id)} -->"

    @staticmethod
    def _pr_notice_receipt(comment: Mapping[str, Any], marker: str, bot_login: str) -> dict | None:
        author = comment.get("user") or {}
        identifier = comment.get("id")
        body = comment.get("body")
        if (author.get("type") == "Bot" and str(author.get("login") or "").lower() == bot_login
                and type(identifier) is int and identifier > 0
                and isinstance(body, str) and body.rstrip().endswith(marker)):
            return {"status": "SUCCEEDED", "external_id": str(identifier)}
        return None

    def find_pr_notice(self, number: int, action_id: str) -> dict | None:
        """Return a receipt only for this App's matching comment."""
        path = self._pr_notice_path(number)
        bot = self._pr_notice_bot()
        marker = self._pr_notice_marker(action_id)
        for page in range(1, 6):
            comments = self._api("GET", f"{path}?per_page=100&page={page}")
            if not isinstance(comments, list):
                raise GitHubError("GitHub returned an invalid PR notification list")
            for comment in comments:
                receipt = self._pr_notice_receipt(comment, marker, bot)
                if receipt:
                    return receipt
            if len(comments) < 100:
                return None
        raise GitHubError("Could not confirm that the PR notification is absent")

    def create_pr_notice(self, number: int, action_id: str, body: str) -> dict:
        path = self._pr_notice_path(number)
        bot = self._pr_notice_bot()
        marker = self._pr_notice_marker(action_id)
        comment = self._api("POST", path, {"body": f"{body}\n\n{marker}"})
        return self._pr_notice_receipt(comment, marker, bot) or {"status": "UNKNOWN"}

    def pull(self, number: int) -> dict[str, Any]:
        raw = self._pull(number)
        record = self._pull_record(raw)
        if record["merged"] and record["merge_sha"] is None:
            record["merge_sha"] = self._graphql_merge_sha(raw, record)
        return record

    def _graphql_merge_sha(self, raw: Mapping[str, Any], record: Mapping[str, Any]) -> str:
        """Recover a missing REST SHA from GitHub's merged pull request object."""
        base_repository = raw["base"]["repo"]
        repository_id = base_repository.get("id")
        if type(repository_id) is not int or repository_id <= 0:
            repository_id = self._repository()["id"]
        if not record["closed"] or not record["base_ref"]:
            raise GitHubError("GitHub did not prove a closed merge identity")
        owner, name = self.repository.split("/")
        response = self._api("POST", "/graphql", {
            "query": """
                query MergedRevision($owner: String!, $name: String!, $number: Int!) {
                  repository(owner: $owner, name: $name) {
                    databaseId
                    nameWithOwner
                    pullRequest(number: $number) {
                      number
                      merged
                      headRefOid
                      baseRefName
                      mergeCommit { oid }
                    }
                  }
                }
            """,
            "variables": {"owner": owner, "name": name, "number": record["number"]},
        })
        if response.get("errors"):
            raise GitHubError("GitHub GraphQL could not resolve the merge identity")
        repository = (response.get("data") or {}).get("repository") or {}
        pull = repository.get("pullRequest") or {}
        if (
            repository.get("databaseId") != repository_id
            or str(repository.get("nameWithOwner") or "").lower() != self.repository.lower()
            or pull.get("number") != record["number"] or pull.get("merged") is not True
            or pull.get("headRefOid") != record["head_sha"] or pull.get("baseRefName") != record["base_ref"]
        ):
            raise GitHubError("GitHub GraphQL merge identity does not match the REST pull request")
        commit = (pull.get("mergeCommit") or {}).get("oid")
        if not isinstance(commit, str) or not _SHA.fullmatch(commit):
            raise GitHubError("GitHub GraphQL did not return an exact merge commit")
        return commit

    def file_at(self, sha: str, path: str) -> str:
        path = _check_path(path, writable=False).as_posix()
        value = self._content_bytes(self._contents(path, _sha(sha)))
        if value is None or len(value) > 96 * 1024:
            raise GitHubError("Unable to read a bounded source file at the frozen revision")
        try:
            return value.decode("utf-8")
        except UnicodeDecodeError:
            raise GitHubError("The source file is not UTF-8") from None

    def _pull(self, number: int) -> dict[str, Any]:
        if isinstance(number, bool) or not isinstance(number, int) or number < 1:
            raise GitHubError("A positive pull request number is required")
        pull = self._api("GET", f"{self.prefix}/pulls/{number}")
        if pull.get("number") != number:
            raise GitHubError("GitHub returned a different pull request number")
        if not self._same_repo(pull):
            raise GitHubError("Only same-repository pull requests are supported")
        return pull

    def diff(self, number: int, expected_head: str, *, expected_base: str | None = None) -> str:
        head = _sha(expected_head)
        before = self._pull(number)
        if before["head"]["sha"] != head:
            raise GitHubError("Pull request head changed before the diff was read")
        base = _sha(before["base"]["sha"])
        if expected_base is not None and base != _sha(expected_base):
            raise GitHubError("Pull request base changed before the diff was read")
        diff = self._api("GET", f"{self.prefix}/compare/{base}...{head}", accept="application/vnd.github.diff")
        current = self._pull(number)
        if current["head"]["sha"] != head or current["base"]["sha"] != base:
            raise GitHubError("Pull request head or base changed during the diff read")
        if len(diff.encode()) > _MAX_DIFF:
            raise GitHubError("Frozen diff exceeds its supported size")
        return diff

    def revision_context(self, sha: str) -> str:
        expected = _sha(sha)
        commit = self._api("GET", f"{self.prefix}/commits/{expected}")
        if commit.get("sha") != expected:
            raise GitHubError("GitHub returned an unexpected revision")
        files = [
            {"path": file.get("filename"), "patch": str(file.get("patch") or "")[:3000]}
            for file in (commit.get("files") or [])[:12]
        ]
        return json.dumps({"sha": expected, "files": files}, ensure_ascii=False)

    def _inspect_external_checks(self, sha: str, *, publish: bool) -> dict[str, Any]:
        """Inspect existing GitHub Check Runs on a commit for BYO-CI (`ci_mode='external'`)."""
        data = self._api("GET", f"{self.prefix}/commits/{_sha(sha)}/check-runs?per_page=100")
        runs = data.get("check_runs") or []
        if self.required_checks:
            allowed = set(self.required_checks)
            selected = [row for row in runs if row.get("name") in allowed]
            missing = sorted(allowed - {row.get("name") for row in selected})
            if missing:
                return {"status": "RUNNING", "evidence": {"sha": sha, "missing_checks": missing}}
        else:
            selected = runs
        if not selected:
            return {"status": "RUNNING", "evidence": {"sha": sha, "detail": "Waiting for CI check runs"}}
        pending = [row.get("name") for row in selected if row.get("status") != "completed"]
        if pending:
            return {"status": "RUNNING", "evidence": {"sha": sha, "pending_checks": pending}}
        failed = []
        discovered_image = ""
        for row in selected:
            conclusion = str(row.get("conclusion") or "")
            output = row.get("output") or {}
            text_blob = f"{output.get('title') or ''}\n{output.get('summary') or ''}\n{output.get('text') or ''}"
            if publish and not discovered_image:
                for match in _PINNED_IN_TEXT.finditer(text_blob):
                    candidate = match.group(1)
                    if self._image_allowed(candidate):
                        discovered_image = candidate
                        break
            if conclusion not in {"success", "neutral", "skipped"}:
                failed.append({
                    "name": str(row.get("name") or "check"),
                    "conclusion": conclusion,
                    "url": str(row.get("html_url") or ""),
                    "summary": str(output.get("summary") or output.get("title") or "")[:400],
                })
        evidence: dict[str, Any] = {
            "sha": sha,
            "ci_mode": "external",
            "checks": [{"name": row.get("name"), "conclusion": row.get("conclusion"), "url": row.get("html_url")} for row in selected[:20]],
        }
        if failed:
            evidence["failed_checks"] = failed
            return {
                "status": "FAILED",
                "reproducible": False,
                "error": f"External CI checks failed: {', '.join(item['name'] for item in failed[:5])}",
                "evidence": evidence,
            }
        if publish:
            if not discovered_image:
                return {
                    "status": "RUNNING",
                    "evidence": {**evidence, "detail": "Waiting for pinned image digest in CI check output"},
                }
            return {
                "status": "SUCCEEDED",
                "image": discovered_image,
                "image_digest_ref": discovered_image,
                "evidence": evidence,
            }
        return {"status": "SUCCEEDED", "evidence": evidence}

    def _image_allowed(self, image: str) -> bool:
        if self.image_repository:
            prefix = self.image_repository.lower() + "@"
            if not image.lower().startswith(prefix) or not _DIGEST.fullmatch(image[len(prefix):]):
                return False
            return True
        if self.allowed_registries == ["ghcr.io/"]:
            prefix = f"ghcr.io/{self.repository.lower()}@"
            return image.startswith(prefix) and bool(_DIGEST.fullmatch(image.removeprefix(prefix)))
        return is_allowed_image(image, self.allowed_registries)

    def dispatch(self, sha: str, action_id: str, *, publish: bool) -> dict[str, Any]:
        source = _sha(sha)
        if self.ci_mode == "external":
            return {"status": "RUNNING", "external_id": f"external:{'publish' if publish else 'test'}:{source[:12]}"}
        token = _hash_token(action_id)
        try:
            repo = self._repository()
            branch = repo["default_branch"]
            if not self._trusted_workflow(branch):
                return {"status": "FAILED", "error": "Merge the exact managed workflow setup PR before dispatch"}
            self._workflow()
            if publish:
                check = self._api("GET", f"{self.prefix}/compare/{source}...{_quote(branch)}")
                if check.get("status") not in {"ahead", "identical"}:
                    return {"status": "FAILED", "error": "Publish source is outside the trusted default branch"}
        except GitHubError as exc:
            return {"status": "FAILED", "error": str(exc)}
        try:
            result = self._api("POST", f"{self.prefix}/actions/workflows/{_quote(self.workflow)}/dispatches", {
                "ref": branch, "inputs": {
                    "source_sha": source, "operation": token,
                    "mode": "publish" if publish else "test", "platform": self.platform,
                },
            })
        except GitHubError as exc:
            status = "FAILED" if exc.status in {400, 401, 403, 404, 422} else "UNKNOWN"
            return {"status": status, "error": str(exc)}
        receipt: dict[str, Any] = {"status": "RUNNING"}
        if result.get("workflow_run_id"):
            receipt["external_id"] = str(result["workflow_run_id"])
        return receipt

    def _artifact(self, run_id: int, run_attempt: int) -> dict[str, Any]:
        path = f"{self.prefix}/actions/runs/{run_id}/artifacts?name=spp-receipt-{run_attempt}&per_page=100"
        page = self._api("GET", path)
        found = [row for row in page.get("artifacts") or []
                 if row.get("name") == f"spp-receipt-{run_attempt}" and not row.get("expired")]
        if len(found) != 1:
            raise GitHubError("Expected exactly one valid workflow receipt artifact")
        row = found[0]
        digest = str(row.get("digest") or "")
        if not _DIGEST.fullmatch(digest) or (row.get("workflow_run") or {}).get("id") != run_id:
            raise GitHubError("Workflow receipt artifact does not prove its origin")
        status, headers, archive = self._api_response("GET", f"{self.prefix}/actions/artifacts/{int(row['id'])}/zip")
        if status in {301, 302, 307, 308}:
            url = str(headers.get("Location") or "")
            parsed = urllib.parse.urlsplit(url)
            host = parsed.hostname or ""
            domains = (".blob.core.windows.net", ".actions.githubusercontent.com", ".githubusercontent.com")
            if parsed.scheme != "https" or not any(host.endswith(value) for value in domains):
                raise GitHubError("Unexpected GitHub artifact download location")
            status, _, archive = self._http("GET", url, limit=128 * 1024)
        if status != 200 or len(archive) > 128 * 1024 or "sha256:" + hashlib.sha256(archive).hexdigest() != digest:
            raise GitHubError("Workflow receipt archive did not pass digest verification")
        try:
            with zipfile.ZipFile(io.BytesIO(archive)) as zipped:
                files = zipped.infolist()
                if len(files) != 1 or files[0].filename != "receipt.json" or files[0].file_size > 32 * 1024:
                    raise GitHubError("Unexpected workflow receipt archive structure")
                return self._decode(zipped.read(files[0]))
        except (ValueError, OSError, zipfile.BadZipFile):
            raise GitHubError("Invalid workflow receipt archive") from None

    def inspect_build(self, action_id: str, sha: str, *, publish: bool) -> dict[str, Any]:
        if self.ci_mode == "external":
            try:
                return self._inspect_external_checks(sha, publish=publish)
            except GitHubError as exc:
                return {"status": "UNKNOWN", "error": str(exc)}
        title = _run_title(action_id, sha, publish)
        try:
            repo = self._repository()
            workflow = self._workflow()
            runs = []
            for page in range(1, 6):
                result = self._api("GET", f"{self.prefix}/actions/workflows/{_quote(self.workflow)}/runs"
                                   f"?event=workflow_dispatch&per_page=100&page={page}")
                rows = result.get("workflow_runs") or []
                runs.extend(run for run in rows if run.get("display_title") == title)
                if len(rows) < 100:
                    break
            if len(runs) != 1:
                return {"status": "UNKNOWN", "error": "Could not identify one matching workflow run"}
            run = runs[0]
            identifier = run.get("id")
            workflow_sha = _sha(run.get("head_sha"))
            if (
                not isinstance(identifier, int) or run.get("workflow_id") != workflow.get("id")
                or run.get("event") != "workflow_dispatch" or run.get("head_branch") != repo["default_branch"]
                or (run.get("repository") or {}).get("id") != repo["id"]
                or not self._trusted_workflow(workflow_sha)
            ):
                return {"status": "UNKNOWN", "error": "Workflow run provenance did not match the managed workflow"}
            result = {"external_id": str(identifier), "evidence": {
                "action_id": action_id, "run_url": run.get("html_url"),
                "sha": sha, "workflow_sha": workflow_sha, "run_attempt": run.get("run_attempt"),
            }}
            if run.get("status") != "completed":
                return {"status": "RUNNING", **result}
            completed_successfully = run.get("conclusion") == "success"
            try:
                data = self._artifact(identifier, int(run.get("run_attempt") or 0))
            except GitHubError:
                if completed_successfully:
                    raise
                return {"status": "FAILED", "reproducible": False,
                        "error": "Managed workflow failed without a validated test receipt", **result}
            expected = {
                "schema_version": 1, "action_id": _hash_token(action_id), "source_sha": sha,
                "mode": "publish" if publish else "test", "platform": self.platform,
                "repository": self.repository.lower(), "workflow_sha": workflow_sha,
                "run_id": identifier, "run_attempt": run.get("run_attempt"),
            }
            for key, value in expected.items():
                actual = data.get(key)
                if key == "repository":
                    actual = str(actual or "").lower()
                if actual != value:
                    return {"status": "UNKNOWN", "error": "Workflow receipt binding did not verify", **result}
            if not completed_successfully:
                evidence = result["evidence"]
                proof = []
                for test in data.get("failed_tests") or []:
                    if not isinstance(test, dict):
                        continue
                    name, suite = str(test.get("name") or ""), str(test.get("suite") or "")
                    if re.fullmatch(r"[\x20-\x7E]{1,180}", name) and re.fullmatch(r"[\x20-\x7E]{0,180}", suite):
                        item = {"name": name, "suite": suite, "sha": sha}
                        if isinstance(test.get("message"), str) and test["message"].strip():
                            item["message"] = test["message"].strip()[:500]
                        proof.append(item)
                    if len(proof) == 12:
                        break
                reproducible = not publish and data.get("test_result") == "test_failed" and bool(proof)
                evidence["test_result"], evidence["failed_tests"] = data.get("test_result"), proof
                return {"status": "FAILED", "reproducible": reproducible,
                        "error": "Managed workflow did not complete successfully", **result}
            if not publish:
                executed, failures = data.get("executed_tests"), data.get("failure_count")
                if (data.get("test_result") != "passed" or type(executed) is not int or executed < 1
                        or type(failures) is not int or failures != 0 or data.get("failed_tests") != []):
                    return {"status": "UNKNOWN", "error": "Workflow receipt did not prove passing JUnit tests", **result}
                result["evidence"].update(test_result="passed", executed_tests=executed)
            if publish:
                image = str(data.get("image") or "")
                if not self._image_allowed(image):
                    return {"status": "UNKNOWN", "error": "Invalid immutable workflow image", **result}
                result["image"] = result["image_digest_ref"] = image
                result["evidence"]["image_index"] = data.get("image_index")
            return {"status": "SUCCEEDED", **result}
        except GitHubError as exc:
            return {"status": "UNKNOWN", "error": str(exc)}

    def _ref(self, branch: str) -> str | None:
        encoded = urllib.parse.quote(branch, safe="/")
        try:
            ref = self._api("GET", f"{self.prefix}/git/ref/heads/{encoded}")
        except GitHubError as exc:
            if exc.status == 404:
                return None
            raise
        if ref.get("ref") != f"refs/heads/{branch}":
            raise GitHubError("GitHub returned an unexpected branch reference")
        return _sha((ref.get("object") or {}).get("sha"))

    def _make_ref(self, branch: str, head: str) -> str:
        try:
            ref = self._api("POST", f"{self.prefix}/git/refs", {
                "ref": f"refs/heads/{branch}", "sha": head,
            })
            if ref.get("ref") == f"refs/heads/{branch}" and (ref.get("object") or {}).get("sha") == head:
                return head
        except GitHubError as exc:
            if exc.status not in {None, 409, 422}:
                raise
        observed = self._ref(branch)
        if observed != head:
            raise GitHubError("Managed GitHub branch creation could not be confirmed")
        return observed

    def _branch_pull(self, branch: str, marker: str) -> dict[str, Any] | None:
        results = self._pulls_raw(f"state=all&head={_quote(self.owner + ':' + branch)}&per_page=100")
        matches = []
        for item in results:
            head = item.get("head") or {}
            repository = str((head.get("repo") or {}).get("full_name") or "")
            if repository.lower() == self.repository.lower() and head.get("ref") == branch:
                if marker in (item.get("body") or "").splitlines():
                    matches.append(item)
        if len(matches) > 1:
            raise GitHubError("GitHub returned multiple managed pull requests for one action")
        return matches[0] if matches else None

    @staticmethod
    def _pull_receipt(pull: Mapping[str, Any]) -> dict[str, Any]:
        return {
            "status": "SUCCEEDED", "external_id": str(pull["number"]), "number": pull["number"],
            "head_sha": _sha(pull["head"]["sha"]), "url": str(pull.get("html_url") or ""),
        }

    @staticmethod
    def _fix_branch(action_id: str) -> str:
        return f"spp/fix-{_hash_token(action_id)[:32]}"

    @staticmethod
    def _marker(action_id: str) -> str:
        return f"<!-- spp-action:{_hash_token(action_id)} -->"

    def setup_pull(self) -> dict[str, Any]:
        repo = self._repository()
        base = str(repo["default_branch"])
        current = self._contents(self.workflow_path, base)
        if self._content_bytes(current) == self.template:
            return {"status": "SUCCEEDED", "managed_workflow_ready": True}
        signature = hashlib.sha256(self.template).hexdigest()
        action = f"setup:{base}:{self.workflow}:{signature}"
        marker = self._marker(action)
        branch = f"spp/setup-{_hash_token(action)[:24]}"
        existing = self._branch_pull(branch, marker)
        if existing:
            return self._pull_receipt(existing)
        head = self._ref(branch)
        if head is None:
            head = self._ref(base)
            if not head:
                raise GitHubError("The repository default branch has no commit")
            self._make_ref(branch, head)
        branch_file = self._contents(self.workflow_path, branch)
        if self._content_bytes(branch_file) != self.template:
            payload: dict[str, Any] = {
                "message": "Install the managed software production workflow",
                "content": base64.b64encode(self.template).decode(), "branch": branch,
            }
            if branch_file:
                payload["sha"] = _sha(branch_file["sha"])
            self._api("PUT", f"{self.prefix}/contents/{self.workflow_path}", payload)
        pull = self._api("POST", f"{self.prefix}/pulls", {
            "title": "Install the managed software production workflow",
            "head": branch, "base": base,
            "body": "Installs the workflow used for release testing and immutable image publication.\n\n" + marker,
        })
        return self._pull_receipt(pull)

    @staticmethod
    def _replacements(patch: list[dict[str, Any]]) -> dict[str, tuple[str, str | None]]:
        if not isinstance(patch, list) or not 1 <= len(patch) <= 8:
            raise GitHubError("A repair must replace between one and eight existing files")
        result: dict[str, tuple[str, str | None]] = {}
        total = 0
        for item in patch:
            if not isinstance(item, Mapping) or set(item) - {"path", "content", "old_sha"}:
                raise GitHubError("Invalid repair replacement")
            raw_path, content = item.get("path"), item.get("content")
            if not isinstance(raw_path, str) or not isinstance(content, str) or "\0" in content:
                raise GitHubError("Invalid repair replacement text or path")
            path = _check_path(raw_path).as_posix()
            if path in result:
                raise GitHubError("Duplicate repair replacement path")
            old_sha = _sha(item["old_sha"]) if item.get("old_sha") is not None else None
            try:
                size = len(content.encode("utf-8"))
            except UnicodeEncodeError:
                raise GitHubError("Repair content must be UTF-8") from None
            total += size
            if size > 96 * 1024 or total > _MAX_DIFF:
                raise GitHubError("Repair replacement exceeds its size limit")
            result[path] = (content, old_sha)
        return result

    def inspect_fix_revision(self, action_id: str) -> dict[str, Any]:
        branch = self._fix_branch(action_id)
        try:
            head = self._ref(branch)
            if not head:
                return {"status": "UNKNOWN", "error": "The proposed fix branch is absent"}
            commit = self._api("GET", f"{self.prefix}/git/commits/{head}")
            lines = str(commit.get("message") or "").splitlines()
            if f"SPP-Action: {_hash_token(action_id)}" not in lines or commit.get("sha") != head:
                return {"status": "UNKNOWN", "error": "The fix branch is owned by another action"}
            patch = next((line.removeprefix("SPP-Patch: ") for line in lines if line.startswith("SPP-Patch: ")), "")
            parents = commit.get("parents") or []
            if not re.fullmatch(r"[a-f0-9]{64}", patch) or len(parents) != 1:
                return {"status": "UNKNOWN", "error": "The fix branch has an invalid provenance record"}
            return {"status": "SUCCEEDED", "branch": branch, "head_sha": head, "external_id": head,
                    "patch_digest": patch, "base_sha": _sha(parents[0].get("sha"))}
        except GitHubError as exc:
            return {"status": "UNKNOWN", "error": str(exc)}

    def prepare_fix_revision(self, base_sha: str, patch: list[dict[str, Any]], action_id: str) -> dict[str, Any]:
        base = _sha(base_sha)
        changes = self._replacements(patch)
        signature = hashlib.sha256(_json_bytes(dict(sorted(changes.items())))).hexdigest()
        branch = self._fix_branch(action_id)
        existing_head = self._ref(branch)
        if existing_head:
            recovered = self.inspect_fix_revision(action_id)
            if recovered.get("base_sha") == base and recovered.get("patch_digest") == signature:
                return recovered
            return {"status": "UNKNOWN", "error": "The existing fix branch differs from the submitted repair"}
        commit = self._api("GET", f"{self.prefix}/git/commits/{base}")
        if commit.get("sha") != base:
            raise GitHubError("GitHub returned a different patch base")
        tree_sha = _sha((commit.get("tree") or {}).get("sha"))
        tree = self._api("GET", f"{self.prefix}/git/trees/{tree_sha}?recursive=1")
        if tree.get("truncated"):
            raise GitHubError("The base tree is incomplete")
        files = {item["path"]: item for item in tree.get("tree") or [] if item.get("path") in changes}
        entries = []
        for path, (new_value, previous_blob) in sorted(changes.items()):
            item = files.get(path) or {}
            if item.get("type") != "blob" or item.get("mode") != "100644":
                raise GitHubError("Repair can only replace existing ordinary files")
            old = _sha(item.get("sha"))
            if previous_blob is not None and old != previous_blob:
                raise GitHubError("The repair does not match the expected base blob")
            encoded = new_value.encode()
            blob_sha = hashlib.sha1(f"blob {len(encoded)}\0".encode() + encoded, usedforsecurity=False).hexdigest()
            if old != blob_sha:
                entries.append({"path": path, "mode": "100644", "type": "blob", "content": new_value})
        if not entries:
            raise GitHubError("The repair does not change the frozen revision")
        new_tree = self._api("POST", f"{self.prefix}/git/trees", {
            "base_tree": tree_sha, "tree": entries,
        })
        new_commit = self._api("POST", f"{self.prefix}/git/commits", {
            "message": f"Propose verified software production repair\n\n"
                       f"SPP-Action: {_hash_token(action_id)}\nSPP-Patch: {signature}",
            "tree": _sha(new_tree.get("sha")), "parents": [base],
        })
        head = self._make_ref(branch, _sha(new_commit.get("sha")))
        return {"status": "SUCCEEDED", "branch": branch, "head_sha": head, "external_id": head,
                "patch_digest": signature, "base_sha": base}

    def draft_fix(self, parent_number: int, base_sha: str, patch: list[dict[str, Any]],
                  action_id: str, *, expected_head: str) -> dict[str, Any]:
        tested_head = _sha(expected_head)
        parent = self.pull(parent_number)
        github_base = parent["base_ref"]
        if parent["merged"] and parent["merge_sha"] != base_sha:
            raise GitHubError("Repair base does not match the parent merge commit")
        if not github_base:
            raise GitHubError("The parent pull request has no target branch")
        prepared = self.inspect_fix_revision(action_id)
        if prepared.get("status") != "SUCCEEDED":
            return prepared
        changes = self._replacements(patch)
        signature = hashlib.sha256(_json_bytes(dict(sorted(changes.items())))).hexdigest()
        if (prepared["head_sha"] != tested_head or prepared["base_sha"] != _sha(base_sha)
                or prepared["patch_digest"] != signature):
            return {"status": "UNKNOWN", "error": "The repair branch is no longer the tested revision"}
        branch, marker = prepared["branch"], self._marker(action_id)
        recovered = self._branch_pull(branch, marker)
        if recovered:
            if recovered["head"]["sha"] != prepared["head_sha"]:
                return {"status": "UNKNOWN", "error": "The existing repair PR head changed"}
            return self._pull_receipt(recovered)
        created = self._pull_receipt(self._api("POST", f"{self.prefix}/pulls", {
            "title": f"Propose repair for #{parent_number}", "head": branch, "base": github_base,
            "body": f"Repair proposal for #{parent_number}. Submit through the normal release decisions.\n\n"
                    f"{marker}\n<!-- spp-head:{tested_head} -->",
            "draft": True,
        }))
        if created["head_sha"] != tested_head:
            return {"status": "UNKNOWN", "error": "The repair PR response no longer matches the tested head"}
        return created

    def inspect_fix(self, action_id: str, *, expected_head: str | None = None) -> dict[str, Any]:
        try:
            found = self._branch_pull(self._fix_branch(action_id), self._marker(action_id))
            if found:
                receipt = self._pull_receipt(found)
                head = receipt["head_sha"]
                if expected_head is not None:
                    verified = head == _sha(expected_head)
                else:
                    verified = f"<!-- spp-head:{head} -->" in str(found.get("body") or "").splitlines()
                if verified:
                    return receipt
                return {"status": "UNKNOWN", "error": "The managed repair pull request changed after validation"}
            return {"status": "UNKNOWN", "error": "The managed repair pull request is not confirmed"}
        except GitHubError as exc:
            return {"status": "UNKNOWN", "error": str(exc)}

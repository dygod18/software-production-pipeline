"""Allowlisted Kubernetes deployments, kubeconfig support, and independently verified rollout receipts."""

from __future__ import annotations

import atexit
import base64
from collections.abc import Mapping
from datetime import datetime, timezone
from http.client import HTTPException
import json
import os
from pathlib import Path
import re
import ssl
import tempfile
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, HTTPSHandler, ProxyHandler, Request, build_opener


_ACTION = "spp.dev/action-id"
_SUBMITTED = "spp.dev/submitted-at"
_SERVICE_ACCOUNT = Path("/var/run/secrets/kubernetes.io/serviceaccount")
_NAME = re.compile(r"[a-z0-9](?:[a-z0-9.-]{0,251}[a-z0-9])?")
_ACTION_ID = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,159}")
_IMAGE = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9._:/-]*@(sha256:[a-f0-9]{64})")
_RUNTIME_DIGEST = re.compile(r"(?:^|://|@)(sha256:[a-f0-9]{64})$")
_RESPONSE_LIMIT = 10_000_000


class KubernetesError(RuntimeError):
    """A scoped Kubernetes request or workload observation cannot be trusted."""


class KubeAPIError(KubernetesError):
    def __init__(self, status: int | None):
        self.status = status
        super().__init__(
            f"Kubernetes API returned HTTP {status}" if status is not None else "Kubernetes API unavailable"
        )


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _timestamp(value: str) -> datetime | None:
    try:
        timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (AttributeError, ValueError):
        return None
    return timestamp if timestamp.tzinfo is not None else None


def _require_name(target: Mapping, key: str) -> str:
    value = target.get(key)
    if not isinstance(value, str) or not _NAME.fullmatch(value):
        raise KubernetesError(f"invalid Kubernetes target {key}")
    return value


def _digest(image: str) -> str:
    match = _IMAGE.fullmatch(image) if isinstance(image, str) else None
    if not match:
        raise KubernetesError("Kubernetes deployment requires a sha256-pinned image")
    return match.group(1)


def _validate_operation(action_id: str) -> None:
    if not isinstance(action_id, str) or not _ACTION_ID.fullmatch(action_id):
        raise KubernetesError("invalid Kubernetes action identifier")


def _escape_pointer(value: str) -> str:
    return value.replace("~", "~0").replace("/", "~1")


def _annotations(node: Mapping) -> Mapping:
    return node.get("metadata", {}).get("annotations") or {}


def _annotation_patch(path: str, node: Mapping, annotations: Mapping) -> list[dict]:
    if node.get("metadata") is None:
        return [{"op": "add", "path": path, "value": {"annotations": dict(annotations)}}]
    if node["metadata"].get("annotations") is None:
        return [{"op": "add", "path": path + "/annotations", "value": dict(annotations)}]
    return [
        {"op": "add", "path": path + "/annotations/" + _escape_pointer(key), "value": value}
        for key, value in annotations.items()
    ]


def _container(node: Mapping, name: str, component: str) -> tuple[int, Mapping]:
    for index, container in enumerate(node.get("spec", {}).get("containers", [])):
        if container.get("name") == name:
            return index, container
    raise KubernetesError(f"configured container not found in Kubernetes {component}")


def _owner(node: Mapping, kind: str) -> str | None:
    for entry in node.get("metadata", {}).get("ownerReferences", ()):
        if entry.get("kind") == kind and entry.get("controller") is True:
            return entry.get("uid")
    return None


def _condition(node: Mapping, condition: str, status: str) -> Mapping:
    return next((
        item for item in node.get("status", {}).get("conditions", ())
        if item.get("type") == condition and item.get("status") == status
    ), {})


def _selector(spec: Mapping) -> str:
    result = [f"{key}={value}" for key, value in spec.get("matchLabels", {}).items()]
    for expr in spec.get("matchExpressions", ()):
        key, operator = expr["key"], expr["operator"]
        values = ",".join(expr.get("values", ()))
        if operator in {"In", "NotIn"}:
            result.append(f"{key} {operator.lower()} ({values})")
        elif operator == "Exists":
            result.append(key)
        elif operator == "DoesNotExist":
            result.append(f"!{key}")
    return ",".join(result)


def _container_diagnostic(pod_name: str, runtime: Mapping) -> str:
    """Extract a concise human-readable diagnostic from a Pod containerStatus."""
    state = runtime.get("state") or {}
    last_state = runtime.get("lastState") or {}
    waiting = state.get("waiting") or {}
    terminated = state.get("terminated") or last_state.get("terminated") or {}
    parts = []
    if waiting.get("reason"):
        msg = str(waiting.get("message") or "").strip()[:120]
        parts.append(f"{waiting['reason']}" + (f" ({msg})" if msg else ""))
    if terminated.get("reason"):
        code = terminated.get("exitCode")
        parts.append(f"terminated={terminated['reason']}" + (f" exit={code}" if code is not None else ""))
    restarts = runtime.get("restartCount")
    if isinstance(restarts, int) and restarts > 0:
        parts.append(f"restarts={restarts}")
    if not parts:
        return f"Pod {pod_name} container is not ready"
    return f"Pod {pod_name}: " + "; ".join(parts)


def _load_kubeconfig_file(path: Path, context_name: str | None = None) -> dict:
    """Parse a kubeconfig YAML/JSON file into server, token, CA, and client cert settings."""
    raw = path.read_text(encoding="utf-8")
    try:
        import yaml
        doc = yaml.safe_load(raw)
    except ImportError:
        doc = json.loads(raw)
    if not isinstance(doc, Mapping):
        raise KubernetesError("kubeconfig must be a mapping")
    selected = context_name or doc.get("current-context")
    contexts = {entry.get("name"): entry.get("context") or {} for entry in doc.get("contexts") or [] if isinstance(entry, Mapping)}
    clusters = {entry.get("name"): entry.get("cluster") or {} for entry in doc.get("clusters") or [] if isinstance(entry, Mapping)}
    users = {entry.get("name"): entry.get("user") or {} for entry in doc.get("users") or [] if isinstance(entry, Mapping)}
    if not selected or selected not in contexts:
        raise KubernetesError("kubeconfig current-context is missing or not found")
    ctx = contexts[selected]
    cluster = clusters.get(ctx.get("cluster") or "") or {}
    user = users.get(ctx.get("user") or "") or {}
    server = str(cluster.get("server") or "").strip()
    if not server:
        raise KubernetesError("kubeconfig cluster server URL is missing")
    return {
        "server": server,
        "ca_file": cluster.get("certificate-authority"),
        "ca_data": cluster.get("certificate-authority-data"),
        "insecure": bool(cluster.get("insecure-skip-tls-verify")),
        "token": user.get("token") or "",
        "client_cert_file": user.get("client-certificate"),
        "client_cert_data": user.get("client-certificate-data"),
        "client_key_file": user.get("client-key"),
        "client_key_data": user.get("client-key-data"),
        "context": selected,
    }


class Kubernetes:
    """Patch only a configured Deployment container and only from an expected baseline."""

    def __init__(self, settings: Mapping, env: Mapping):
        self.settings = settings
        self.env = env
        self._kubeconfig_cache: dict | None = None
        self._temp_files: list[str] = []

    def _write_temp_pem(self, b64_data: str, suffix: str) -> str:
        raw = base64.b64decode(b64_data)
        fd, name = tempfile.mkstemp(prefix="spp-kube-", suffix=suffix)
        try:
            os.fchmod(fd, 0o600)
            os.write(fd, raw)
        finally:
            os.close(fd)
        self._temp_files.append(name)
        atexit.register(lambda p=name: Path(p).unlink(missing_ok=True))
        return name

    def _kubeconfig(self) -> dict | None:
        if self._kubeconfig_cache is not None:
            return self._kubeconfig_cache or None
        explicit_cfg = self.settings.get("kubeconfig") or self.env.get("SPP_KUBECONFIG") or self.env.get("KUBECONFIG")
        context = self.settings.get("kube_context") or self.env.get("SPP_KUBE_CONTEXT")
        if explicit_cfg:
            first_path = Path(str(explicit_cfg).split(os.pathsep)[0]).expanduser()
            if not first_path.is_file():
                raise KubernetesError(f"configured kubeconfig file not found: {first_path}")
            self._kubeconfig_cache = _load_kubeconfig_file(first_path, context)
            return self._kubeconfig_cache
        # Fallback to ~/.kube/config only when neither explicit API URL nor in-cluster service host is set
        if not self._explicit_origin() and not self.env.get("KUBERNETES_SERVICE_HOST"):
            default_cfg = Path.home() / ".kube" / "config"
            if default_cfg.is_file():
                self._kubeconfig_cache = _load_kubeconfig_file(default_cfg, context)
                return self._kubeconfig_cache
        self._kubeconfig_cache = {}
        return None

    def configured_environments(self) -> list[str]:
        envs = [env for env in ("staging", "production") if isinstance(self.settings.get(env), Mapping)]
        return envs or ["production"]

    def _target(self, environment: str) -> dict:
        if environment not in {"staging", "production"}:
            raise KubernetesError("unknown Kubernetes environment")
        target = self.settings.get(environment)
        if not isinstance(target, Mapping):
            raise KubernetesError(f"configure the {environment} Kubernetes target")
        names = {key: _require_name(target, key) for key in ("namespace", "deployment", "container")}
        url = target.get("health_url") or ""
        verify_url = target.get("verify_webhook_url") or ""
        if not isinstance(url, str) or not isinstance(verify_url, str):
            raise KubernetesError("invalid Kubernetes health or verifier URL")
        if not url and not verify_url:
            raise KubernetesError("configure a health_url or verify_webhook_url")
        for candidate in (url, verify_url):
            if not candidate:
                continue
            address = urlsplit(candidate)
            if (
                address.scheme not in {"http", "https"} or not address.hostname
                or address.username or address.password or address.fragment
            ):
                raise KubernetesError("configure an HTTP(S) health URL without embedded credentials")
        return {
            **names,
            "health_url": url,
            "verify_webhook_url": verify_url,
            "verify_webhook_token_env": target.get("verify_webhook_token_env"),
            "max_restart_delta": target.get("max_restart_delta", 0),
        }

    def _explicit_origin(self):
        return self.settings.get("api_url") or self.env.get("SPP_KUBE_API_URL")

    def _api_origin(self) -> str:
        explicit = self._explicit_origin()
        if not explicit:
            host = self.env.get("KUBERNETES_SERVICE_HOST")
            if host:
                port = self.env.get("KUBERNETES_SERVICE_PORT_HTTPS") or self.env.get("KUBERNETES_SERVICE_PORT") or "443"
                host = f"[{host}]" if ":" in host and not host.startswith("[") else host
                explicit = f"https://{host}:{port}"
            else:
                kcfg = self._kubeconfig()
                if kcfg:
                    explicit = kcfg["server"]
                else:
                    raise KubernetesError("configure an in-cluster identity, kubeconfig, or a Kubernetes API URL")
        if not isinstance(explicit, str):
            raise KubernetesError("invalid Kubernetes API URL")
        address = urlsplit(explicit)
        if (
            not address.hostname or address.username or address.password
            or address.path not in {"", "/"} or address.query or address.fragment
            or (address.scheme != "https" and not (
                address.scheme == "http" and address.hostname in {"localhost", "127.0.0.1", "::1"}
            ))
        ):
            raise KubernetesError("Kubernetes API must use HTTPS or a local HTTP proxy")
        return explicit.rstrip("/")

    def _token(self) -> str:
        token_env = self.settings.get("token_env", "SPP_KUBE_TOKEN")
        if not isinstance(token_env, str):
            raise KubernetesError("invalid Kubernetes token environment-variable name")
        explicit = self.env.get(token_env)
        if explicit:
            return explicit
        supplied = self.settings.get("token_file") or self.env.get("SPP_KUBE_TOKEN_FILE")
        token_file = Path(supplied) if supplied else _SERVICE_ACCOUNT / "token"
        if supplied or (not self._explicit_origin() and token_file.is_file()):
            try:
                return token_file.read_text().strip()
            except OSError as exc:
                raise KubernetesError("could not read Kubernetes service-account credential") from exc
        kcfg = self._kubeconfig()
        if kcfg and kcfg.get("token"):
            return str(kcfg["token"])
        return ""

    def _ssl_context(self, *, kubernetes: bool) -> ssl.SSLContext:
        cafile = None
        certfile = None
        keyfile = None
        if kubernetes:
            supplied = self.settings.get("ca_file") or self.env.get("SPP_KUBE_CA_FILE")
            default = _SERVICE_ACCOUNT / "ca.crt"
            cafile = supplied or (default if not self._explicit_origin() and default.is_file() else None)
            kcfg = self._kubeconfig()
            if not cafile and kcfg:
                if kcfg.get("ca_file"):
                    cafile = kcfg["ca_file"]
                elif kcfg.get("ca_data"):
                    if not kcfg.get("_ca_path"):
                        kcfg["_ca_path"] = self._write_temp_pem(kcfg["ca_data"], ".crt")
                    cafile = kcfg["_ca_path"]
            if kcfg:
                if kcfg.get("client_cert_file") and kcfg.get("client_key_file"):
                    certfile, keyfile = kcfg["client_cert_file"], kcfg["client_key_file"]
                elif kcfg.get("client_cert_data") and kcfg.get("client_key_data"):
                    if not kcfg.get("_cert_path"):
                        kcfg["_cert_path"] = self._write_temp_pem(kcfg["client_cert_data"], ".crt")
                        kcfg["_key_path"] = self._write_temp_pem(kcfg["client_key_data"], ".key")
                    certfile, keyfile = kcfg["_cert_path"], kcfg["_key_path"]
        context = ssl.create_default_context(cafile=cafile)
        if certfile and keyfile:
            context.load_cert_chain(certfile=certfile, keyfile=keyfile)
        return context

    def _open(self, request: Request, *, kubernetes: bool):
        timeout = self.settings.get("timeout_seconds", 10)
        if not isinstance(timeout, (int, float)) or not 0 < timeout <= 60:
            raise KubernetesError("Kubernetes timeout must be greater than zero and at most 60 seconds")
        try:
            context = self._ssl_context(kubernetes=kubernetes)
            opener = build_opener(ProxyHandler({}), HTTPSHandler(context=context), _NoRedirect())
            return opener.open(request, timeout=timeout)
        except (URLError, OSError, ValueError) as exc:
            if isinstance(exc, HTTPError):
                raise
            raise KubeAPIError(None) from exc

    def _request(self, method: str, path: str, *, body: list | None = None) -> dict:
        origin = self._api_origin()
        token = self._token()
        headers = {"Accept": "application/json"}
        if token:
            if not origin.startswith("https://"):
                raise KubernetesError("Kubernetes credentials require HTTPS")
            headers["Authorization"] = f"Bearer {token}"
        if body is not None:
            headers["Content-Type"] = "application/json-patch+json"
        req = Request(origin + path, json.dumps(body).encode() if body is not None else None, headers, method=method)
        try:
            with self._open(req, kubernetes=True) as response:
                raw = response.read(_RESPONSE_LIMIT + 1)
            if len(raw) > _RESPONSE_LIMIT:
                raise KubeAPIError(None)
            result = json.loads(raw)
        except HTTPError as exc:
            exc.close()
            raise KubeAPIError(exc.code) from exc
        except (OSError, ValueError, HTTPException) as exc:
            raise KubeAPIError(None) from exc
        if not isinstance(result, dict):
            raise KubeAPIError(None)
        return result

    def _health_status(self, url: str) -> int:
        try:
            with self._open(Request(url), kubernetes=False) as response:
                return response.status
        except HTTPError as exc:
            exc.close()
            return exc.code

    def _run_verifier(self, target: Mapping, payload: Mapping) -> dict:
        """Invoke an optional external acceptance verifier webhook (Prometheus/SLS/custom check)."""
        url = target["verify_webhook_url"]
        headers = {"Content-Type": "application/json", "Accept": "application/json", "User-Agent": "software-production-pipeline"}
        token_env = target.get("verify_webhook_token_env")
        if token_env:
            token = str(self.env.get(str(token_env), "") or "").strip()
            if token:
                headers["Authorization"] = f"Bearer {token}"
        req = Request(url, data=json.dumps(dict(payload), ensure_ascii=False).encode("utf-8"), headers=headers, method="POST")
        try:
            with self._open(req, kubernetes=False) as response:
                raw = response.read(256_001)
                if len(raw) > 256_000:
                    return {"status": "INCONCLUSIVE", "summary": "Verifier response exceeded size limit"}
                body = json.loads(raw) if raw else {}
        except HTTPError as exc:
            exc.close()
            if 400 <= exc.code < 500:
                return {"status": "INCONCLUSIVE", "summary": f"Verifier returned HTTP {exc.code}"}
            return {"status": "INCONCLUSIVE", "summary": f"Verifier unavailable (HTTP {exc.code})"}
        except (KubernetesError, HTTPException, ValueError, OSError):
            return {"status": "INCONCLUSIVE", "summary": "Verifier endpoint is unreachable or returned invalid JSON"}
        verdict = str(body.get("status") or "").upper()
        summary = str(body.get("summary") or body.get("reason") or "")[:500]
        if verdict in {"PASS", "PASSED", "SUCCEEDED", "OK"}:
            return {"status": "SUCCEEDED", "summary": summary or "External verifier passed"}
        if verdict in {"FAIL", "FAILED"}:
            return {"status": "FAILED", "summary": summary or "External verifier reported failure"}
        return {"status": "INCONCLUSIVE", "summary": summary or "External verifier returned inconclusive result"}

    @staticmethod
    def _deployment_path(target: Mapping) -> str:
        return f"/apis/apps/v1/namespaces/{target['namespace']}/deployments/{target['deployment']}"

    def _read(self, target: Mapping) -> dict:
        return self._request("GET", self._deployment_path(target))

    def _snapshot(self, target: Mapping, deployment: Mapping) -> dict:
        template = deployment.get("spec", {}).get("template", {})
        _, container = _container(template, target["container"], "Deployment")
        metadata = deployment.get("metadata") or {}
        snapshot = {
            "uid": metadata.get("uid"),
            "generation": metadata.get("generation"),
            "resource_version": metadata.get("resourceVersion"),
            "image": container.get("image"),
            "replicas": deployment["spec"].get("replicas", 1),
            "action_id": _annotations(deployment).get(_ACTION),
            "submitted_at": _annotations(deployment).get(_SUBMITTED),
        }
        if not all(snapshot[key] for key in ("uid", "generation", "resource_version", "image")):
            raise KubernetesError("Kubernetes Deployment response lacks a versioned identity")
        return snapshot

    def preflight(self) -> dict:
        targets = {}
        for environment in self.configured_environments():
            try:
                target = self._target(environment)
                deployment = self._read(target)
                snapshot = self._snapshot(target, deployment)
                self._rollout_resources(target, deployment)
                self._request(
                    "PATCH", self._deployment_path(target) + "?dryRun=All",
                    body=[{"op": "test", "path": "/metadata/uid", "value": snapshot["uid"]}],
                )
            except KubernetesError as exc:
                targets[environment] = {"status": "INCONCLUSIVE", "reason": str(exc)}
                continue
            if target["health_url"]:
                try:
                    http_status = self._health_status(target["health_url"])
                except (KubernetesError, HTTPException):
                    targets[environment] = {
                        "status": "INCONCLUSIVE", "reason": "Health endpoint is unreachable from the controller",
                    }
                    continue
                if 200 <= http_status < 300:
                    targets[environment] = {"status": "SUCCEEDED", **snapshot, "http_status": http_status}
                else:
                    targets[environment] = {
                        "status": "INCONCLUSIVE", "reason": f"Health endpoint returned HTTP {http_status}",
                    }
            else:
                targets[environment] = {"status": "SUCCEEDED", **snapshot, "verifier_configured": True}
        status = "SUCCEEDED" if targets and all(target["status"] == "SUCCEEDED" for target in targets.values()) else "INCONCLUSIVE"
        return {"status": status, **targets}

    def current(self, environment: str) -> dict:
        target = self._target(environment)
        return self._snapshot(target, self._read(target))

    def deploy(
        self, environment: str, image: str, action_id: str, *,
        expected_uid: str, expected_image: str, expected_generation: int | None = None,
    ) -> dict:
        _digest(image)
        _validate_operation(action_id)
        target = self._target(environment)
        try:
            deployment = self._read(target)
            snapshot = self._snapshot(target, deployment)
            if snapshot["uid"] != expected_uid:
                return self._result("UNKNOWN", snapshot, reason="Deployment identity changed")
            if snapshot["action_id"] == action_id:
                return self._inspect(target, deployment, image, action_id)
            if snapshot["image"] != expected_image or (
                expected_generation is not None and snapshot["generation"] != expected_generation
            ):
                return self._result("UNKNOWN", snapshot, reason="Deployment baseline changed")
            template = deployment["spec"]["template"]
            index, _ = _container(template, target["container"], "Deployment")
            prefix = f"/spec/template/spec/containers/{index}"
            annotation = {_ACTION: action_id, _SUBMITTED: _now()}
            patch = [
                {"op": "test", "path": "/metadata/uid", "value": expected_uid},
                {"op": "test", "path": "/metadata/resourceVersion", "value": snapshot["resource_version"]},
                {"op": "test", "path": f"{prefix}/name", "value": target["container"]},
                {"op": "test", "path": f"{prefix}/image", "value": expected_image},
                {"op": "replace", "path": f"{prefix}/image", "value": image},
                *_annotation_patch("/metadata", deployment, annotation),
                *_annotation_patch("/spec/template/metadata", template, annotation),
            ]
            updated = self._request("PATCH", self._deployment_path(target), body=patch)
            receipt = self._snapshot(target, updated)
            if receipt["uid"] != expected_uid or receipt["image"] != image or receipt["action_id"] != action_id:
                return self._result("UNKNOWN", receipt, reason="Kubernetes patch receipt did not match the action")
            return self._result("RUNNING", receipt)
        except KubernetesError as exc:
            return self._result("UNKNOWN", {"image": image, "action_id": action_id}, reason=str(exc))

    def inspect_deploy(self, environment: str, image: str, action_id: str) -> dict:
        _digest(image)
        _validate_operation(action_id)
        target = self._target(environment)
        try:
            return self._inspect(target, self._read(target), image, action_id)
        except KubernetesError as exc:
            return self._result("UNKNOWN", {"image": image, "action_id": action_id}, reason=str(exc))

    def _inspect(self, target: Mapping, deployment: Mapping, image: str, action_id: str) -> dict:
        snapshot = self._snapshot(target, deployment)
        template = deployment.get("spec", {}).get("template", {})
        if (
            snapshot["action_id"] != action_id or snapshot["image"] != image
            or _annotations(template).get(_ACTION) != action_id
        ):
            return self._result("UNKNOWN", snapshot, reason="Deployment lacks this operation's binding")
        return self._observe(target, deployment, image)

    def _rollout_resources(self, target: Mapping, deployment: Mapping) -> tuple[list, list]:
        namespace = target["namespace"]
        selector = _selector(deployment["spec"].get("selector", {}))
        query = "?" + urlencode({"labelSelector": selector}) if selector else ""
        sets = self._request("GET", f"/apis/apps/v1/namespaces/{namespace}/replicasets{query}")
        pods = self._request("GET", f"/api/v1/namespaces/{namespace}/pods{query}")
        if sets.get("metadata", {}).get("continue") or pods.get("metadata", {}).get("continue"):
            raise KubernetesError("Kubernetes rollout observation was incomplete")
        return sets.get("items", []), pods.get("items", [])

    @staticmethod
    def _identity(snapshot: Mapping) -> tuple:
        return tuple(snapshot.get(field) for field in ("uid", "generation", "image", "action_id"))

    @staticmethod
    def _result(status: str, snapshot: Mapping, **details) -> dict:
        result = {**snapshot, "status": status, "observed_at": _now(), **details}
        if status in {"RUNNING", "SUCCEEDED", "FAILED"} and snapshot.get("action_id"):
            result["external_id"] = snapshot["action_id"]
        return result

    def observe(self, environment: str, image: str) -> dict:
        _digest(image)
        target = self._target(environment)
        try:
            return self._observe(target, self._read(target), image)
        except KubernetesError as exc:
            return self._result("INCONCLUSIVE", {"image": image}, reason=str(exc))

    def _observe(self, target: Mapping, deployment: Mapping, image: str) -> dict:
        snapshot = self._snapshot(target, deployment)
        if snapshot["image"] != image:
            return self._result("INCONCLUSIVE", snapshot, reason="Deployment references a different image")
        status = deployment.get("status") or {}
        if status.get("observedGeneration") != snapshot["generation"]:
            return self._result("RUNNING", snapshot, reason="Deployment controller has not observed the generation")
        failed = (
            _condition(deployment, "Progressing", "False").get("reason") == "ProgressDeadlineExceeded"
            or bool(_condition(deployment, "ReplicaFailure", "True"))
        )
        if failed:
            cond = _condition(deployment, "Progressing", "False") or _condition(deployment, "ReplicaFailure", "True")
            msg = str(cond.get("message") or cond.get("reason") or "Kubernetes reported a rollout failure")
            return self._result("FAILED", snapshot, reason=msg[:300])
        desired = snapshot["replicas"]
        if not isinstance(desired, int) or desired < 1:
            return self._result("INCONCLUSIVE", snapshot, reason="Deployment has no configured replicas")

        replica_sets, pods = self._rollout_resources(target, deployment)
        owned_sets = {
            entry["metadata"]["uid"] for entry in replica_sets
            if _owner(entry, "Deployment") == snapshot["uid"] and entry.get("metadata", {}).get("uid")
        }
        active = [
            pod for pod in pods if _owner(pod, "ReplicaSet") in owned_sets
            and not pod.get("metadata", {}).get("deletionTimestamp")
        ]

        if any(status.get(field) != desired for field in ("replicas", "updatedReplicas", "readyReplicas", "availableReplicas")):
            diagnostics = []
            for pod in active:
                rt = next((
                    entry for entry in pod.get("status", {}).get("containerStatuses", ())
                    if entry.get("name") == target["container"]
                ), {})
                if rt and not rt.get("ready"):
                    diagnostics.append(_container_diagnostic(pod.get("metadata", {}).get("name", "pod"), rt))
            reason = "; ".join(diagnostics[:3]) if diagnostics else "Deployment has not reached the desired replica count"
            return self._result("RUNNING", snapshot, reason=reason[:300], pod_diagnostics=diagnostics[:5])

        if len(active) != desired:
            return self._result("RUNNING", snapshot, reason="Deployment-owned active Pods do not match the desired count")
        evidence = []
        total_restarts = 0
        expected_digest = _digest(image)
        for pod in active:
            _, container = _container(pod, target["container"], "Pod")
            is_current = (
                container.get("image") == image
                and _annotations(pod).get(_ACTION) == _annotations(deployment["spec"]["template"]).get(_ACTION)
            )
            ready = _condition(pod, "Ready", "True")
            runtime = next((
                entry for entry in pod.get("status", {}).get("containerStatuses", ())
                if entry.get("name") == target["container"]
            ), {})
            if not is_current or not ready:
                diag = _container_diagnostic(pod.get("metadata", {}).get("name", "pod"), runtime) if runtime else (
                    "A Deployment-owned Pod is not ready for this operation"
                )
                return self._result("RUNNING", snapshot, reason=diag[:300])
            if not runtime.get("ready"):
                diag = _container_diagnostic(pod.get("metadata", {}).get("name", "pod"), runtime)
                return self._result("RUNNING", snapshot, reason=diag[:300])
            runtime_digest = _RUNTIME_DIGEST.search(runtime.get("imageID") or "")
            if not runtime_digest or runtime_digest.group(1) != expected_digest:
                return self._result("INCONCLUSIVE", snapshot, reason="Could not prove the Pod runtime image digest")
            restarts = int(runtime.get("restartCount") or 0)
            total_restarts += restarts
            identity = pod.get("metadata", {})
            evidence.append({
                "name": identity.get("name"), "uid": identity.get("uid"),
                "digest": runtime_digest.group(1), "ready_at": ready.get("lastTransitionTime"),
                "restarts": restarts,
            })

        latest = self._snapshot(target, self._read(target))
        if self._identity(latest) != self._identity(snapshot):
            return self._result("INCONCLUSIVE", latest, reason="Deployment changed during verification")
        readiness_times = [_timestamp(entry["ready_at"]) for entry in evidence]
        submitted_time = _timestamp(snapshot["submitted_at"])
        if all(readiness_times):
            times = [stamp for stamp in readiness_times + [submitted_time] if stamp]
            deployed_at = max(times).isoformat()
        else:
            deployed_at = _now()
        return self._result(
            "SUCCEEDED", snapshot, pods=evidence, deployed_at=deployed_at, restart_count=total_restarts,
        )

    def smoke(
        self,
        environment: str,
        image: str,
        *,
        baseline_restarts: int | None = None,
        check_kind: str = "smoke",
    ) -> dict:
        rollout = self.observe(environment, image)
        if rollout["status"] != "SUCCEEDED":
            return {**rollout, "status": "FAILED" if rollout["status"] == "FAILED" else "INCONCLUSIVE"}
        target = self._target(environment)
        current_restarts = int(rollout.get("restart_count") or 0)
        if baseline_restarts is not None:
            delta = current_restarts - baseline_restarts
            max_delta = int(target.get("max_restart_delta") or 0)
            if delta > max_delta:
                return self._result(
                    "FAILED", rollout, restart_delta=delta,
                    reason=f"Pod restart count increased by {delta} (baseline {baseline_restarts} -> {current_restarts})",
                )

        http_status: int | None = None
        if target["health_url"]:
            try:
                http_status = self._health_status(target["health_url"])
                current = self._snapshot(target, self._read(target))
            except KubernetesError as exc:
                return self._result("INCONCLUSIVE", rollout, reason=str(exc))
            if self._identity(current) != self._identity(rollout):
                return self._result("INCONCLUSIVE", current, reason="Deployment changed during health verification")
            if not 200 <= http_status < 300:
                return self._result(
                    "FAILED", rollout, http_status=http_status,
                    reason=f"Health endpoint returned HTTP {http_status}",
                )

        verifier_result = None
        if target["verify_webhook_url"]:
            verifier_result = self._run_verifier(target, {
                "environment": environment,
                "namespace": target["namespace"],
                "deployment": target["deployment"],
                "container": target["container"],
                "image": image,
                "check_kind": check_kind,
                "http_status": http_status,
                "restart_count": current_restarts,
                "pods": rollout.get("pods") or [],
            })
            try:
                current = self._snapshot(target, self._read(target))
            except KubernetesError as exc:
                return self._result("INCONCLUSIVE", rollout, reason=str(exc))
            if self._identity(current) != self._identity(rollout):
                return self._result("INCONCLUSIVE", current, reason="Deployment changed during external verification")
            if verifier_result["status"] != "SUCCEEDED":
                return self._result(
                    verifier_result["status"], rollout,
                    **({"http_status": http_status} if http_status is not None else {}),
                    verifier=verifier_result,
                    reason=verifier_result.get("summary"),
                )

        extra: dict = {}
        if http_status is not None:
            extra["http_status"] = http_status
        if verifier_result is not None:
            extra["verifier"] = verifier_result
        return self._result("SUCCEEDED", rollout, **extra)

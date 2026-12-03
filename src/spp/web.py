"""Server-rendered operator console and GitHub sign-in."""

from __future__ import annotations

from dataclasses import dataclass
from html import escape
from http import HTTPStatus
from http.cookies import CookieError, SimpleCookie
import logging
from pathlib import Path
import re
import secrets
from socketserver import ThreadingMixIn
from threading import Lock
from time import monotonic
from urllib.parse import parse_qs, quote, urlsplit
from wsgiref.simple_server import WSGIRequestHandler, WSGIServer, make_server


LOGGER = logging.getLogger(__name__)
OAUTH_SECONDS = 600
SESSION_SECONDS = 8 * 60 * 60
STORE_LIMIT = 4096
MAX_FORM_BYTES = 8192
TOKEN = re.compile(r"[A-Za-z0-9_-]{43}")
RUN_ROUTE = re.compile(
    r"/runs/(?P<id>[A-Za-z0-9][A-Za-z0-9._-]{0,127})"
    r"(?P<suffix>/decision|/report\.json|/report\.md)?"
)
OPERATOR_ID = re.compile(r"[1-9][0-9]*")
STYLES = Path(__file__).with_name("static") / "app.css"
NAVIGATION = (
    ("Overview", "/"), ("Runs", "/runs"), ("Approvals", "/approvals"),
    ("Connections", "/connections"),
)
CONNECTION_SECTIONS = (
    ("repository", "GitHub repository", (("name", "Repository"),)),
    ("environments", "Staging and production", (("staging", "Staging"), ("production", "Production"))),
    ("model", "Model connection", (("name", "Model"),)),
)
ACTIONS = {
    "APPROVE": ("Approve production", "primary"),
    "CANCEL": ("Cancel release", "secondary"),
    "ROLLBACK": ("Request rollback", "danger"),
}
RELEASE_LABELS = {
    "PR_TEST": "PR tests",
    "WAITING_HUMAN": "Awaiting approval",
    "WAITING_EXTERNAL": "Waiting for provider",
    "FIX_DISPATCHED": "Repair PR opened",
    "FIX_PLAN": "Plan repair",
    "FIX_REVISION": "Prepare repair",
    "FIX_TEST": "Test repair",
    "FIX_PR": "Open repair PR",
}


class WebError(Exception):
    def __init__(self, status: HTTPStatus, detail: str, headers=()):
        super().__init__(detail)
        self.status = status
        self.detail = detail
        self.headers = headers


@dataclass(frozen=True)
class Session:
    actor: str
    login: str
    csrf: str


class ExpiringTokens:
    def __init__(self):
        self.tokens = {}
        self.lock = Lock()

    def issue(self, value, lifetime):
        with self.lock:
            now = monotonic()
            self.tokens = {
                token: entry for token, entry in self.tokens.items() if entry[0] > now
            }
            if len(self.tokens) >= STORE_LIMIT:
                del self.tokens[next(iter(self.tokens))]
            token = secrets.token_urlsafe(32)
            self.tokens[token] = (now + lifetime, value)
            return token

    def get(self, token, *, consume=False):
        if not TOKEN.fullmatch(token):
            return None
        with self.lock:
            entry = self.tokens.get(token)
            if entry is None:
                return None
            expiry, value = entry
            if expiry <= monotonic():
                del self.tokens[token]
                return None
            if consume:
                del self.tokens[token]
            return value


def _text(value):
    return escape("" if value is None else str(value))


def _label(value):
    raw = str(value or "Unknown")
    canonical = raw.upper().replace("-", "_").replace(" ", "_")
    return RELEASE_LABELS.get(canonical, raw.replace("_", " ").replace("-", " ").capitalize())


def _time(value):
    if not value:
        return '<span class="muted">—</span>'
    display = str(value).replace("T", " ")
    if display.endswith(("Z", "+00:00")):
        display = display.removesuffix("Z").removesuffix("+00:00") + " UTC"
    return f'<time datetime="{_text(value)}">{_text(display)}</time>'


def _status(value):
    status = str(value or "").upper().replace("-", "_").replace(" ", "_")
    if status in {"PASSED", "SUCCEEDED", "COMPLETE", "COMPLETED", "RELEASED", "DEPLOYED", "READY"}:
        tone = "good"
    elif status in {"FAILED", "ERROR", "BLOCKED", "REJECTED", "NOT_READY"}:
        tone = "bad"
    elif "APPROVAL" in status or status.startswith("WAITING") or status in {
        "PENDING", "IN_PROGRESS", "RUNNING", "NEEDS_SETUP",
    }:
        tone = "pending"
    else:
        tone = "neutral"
    return f'<span class="status {tone}"><span></span>{_text(_label(value))}</span>'


def _head(title, *, subtitle="", actions=""):
    description = f'<p class="subtitle">{_text(subtitle)}</p>' if subtitle else ""
    return f'<div class="page-heading"><div><h1>{_text(title)}</h1>{description}</div>{actions}</div>'


def _run_path(run):
    return "/runs/" + quote(str(run["id"]), safe="")


def _run_name(run):
    return run.get("title") or f'Run {run.get("id", "")}'


def _has_action(run, field, action):
    gate = run.get(field) or {}
    return bool(gate.get("binding") and action in (gate.get("actions") or ()))


def _check_origin(public_url):
    parts = urlsplit(public_url)
    if (parts.scheme not in {"http", "https"} or not parts.hostname or parts.username is not None
            or parts.path not in {"", "/"} or parts.query or parts.fragment):
        raise ValueError("public_url must be an HTTP or HTTPS origin")
    host = parts.hostname
    if ":" in host:
        host = f"[{host}]"
    port = parts.port
    if port is not None and port != {"http": 80, "https": 443}[parts.scheme]:
        host += f":{port}"
    return f"{parts.scheme}://{host}"


def _github_link(url):
    parts = urlsplit(str(url or ""))
    if (parts.scheme == "https" and parts.netloc == "github.com"
            and re.fullmatch(r"/[^/]+/[^/]+/pull/[1-9][0-9]*/?", parts.path)
            and not parts.query and not parts.fragment):
        return _text(url)
    return ""


def _form_token(session):
    return f'<input type="hidden" name="csrf" value="{_text(session.csrf)}">'


def _table(runs):
    if not runs:
        return '<p class="empty">There are no runs to show.</p>'
    rows = []
    for run in runs:
        label = f'PR #{_text(run["number"])}' if run.get("number") else _text(run.get("id"))
        rows.append(
            '<tr><td><a class="run-title" href="' + _text(_run_path(run)) + '">'
            + _text(_run_name(run)) + '</a><span class="run-number">' + label + '</span></td>'
            f'<td>{_status(run.get("status"))}</td><td>{_text(_label(run.get("phase")))}</td>'
            f'<td class="date">{_time(run.get("updated_at") or run.get("created_at"))}</td></tr>'
        )
    return (
        '<div class="table-scroll"><table><thead><tr><th scope="col">Run</th>'
        '<th scope="col">Status</th><th scope="col">Stage</th><th scope="col">Updated</th>'
        '</tr></thead><tbody>' + "".join(rows) + "</tbody></table></div>"
    )


def _overview(runs, connections):
    approvals = sum(_has_action(run, "wait", "APPROVE") for run in runs)
    ready = sum(bool(connections.get(key, {}).get("configured")) for key, _, _ in CONNECTION_SECTIONS)
    heading = _head("Overview", subtitle="Follow pull requests through staging and production.")
    metrics = (
        f'<a class="metric" href="/runs"><span>Total runs</span><strong>{len(runs)}</strong></a>'
        f'<a class="metric" href="/approvals"><span>Awaiting approval</span><strong>{approvals}</strong></a>'
        f'<a class="metric" href="/connections"><span>Connections configured</span>'
        f'<strong>{ready}<small> / {len(CONNECTION_SECTIONS)}</small></strong></a>'
    )
    return (
        heading + f'<div class="metrics">{metrics}</div>'
        '<section class="panel"><div class="panel-heading"><h2>Recent runs</h2>'
        '<a href="/runs">All runs <span aria-hidden="true">→</span></a></div>'
        + _table(runs[:8]) + "</section>"
    )


def _decision_block(session, run, field, title):
    gate = run.get(field) or {}
    if not gate.get("binding"):
        return ""
    choices = []
    allowed = {"ROLLBACK"} if field == "rollback" else {"APPROVE", "CANCEL"}
    for action in gate.get("actions") or ():
        if action not in allowed:
            continue
        label, tone = ACTIONS[action]
        choices.append(f'<button class="button {tone}" name="action" value="{action}">{label}</button>')
    if not choices:
        return ""
    message = f'<p>{_text(gate["message"])}</p>' if gate.get("message") else ""
    return (
        f'<section class="panel decision"><h2>{title}</h2>{message}'
        f'<form method="post" action="{_text(_run_path(run))}/decision">'
        f'{_form_token(session)}<input type="hidden" name="binding" value="{_text(gate["binding"])}">'
        '<div class="button-group">' + "".join(choices) + "</div></form></section>"
    )


def _run_detail(run, session):
    path = _text(_run_path(run))
    reports = (
        '<div class="button-group">'
        f'<a class="button secondary" href="{path}/report.md">Markdown report</a>'
        f'<a class="button secondary" href="{path}/report.json">JSON report</a></div>'
    )
    subtitle = f'Pull request #{run["number"]}' if run.get("number") else str(run["id"])
    identity_fields = (
        ("head_sha", "Pull request commit"),
        ("merge_sha", "Merge commit"),
        ("image", "Release image"),
    )
    identity = [
        f'<div><dt>Stage</dt><dd>{_text(_label(run.get("phase")))}</dd></div>',
        f'<div><dt>Status</dt><dd>{_status(run.get("status"))}</dd></div>',
    ]
    for key, label in identity_fields:
        if run.get(key):
            identity.append(f'<div><dt>{label}</dt><dd><code>{_text(run[key])}</code></dd></div>')
    if run.get("parent"):
        parent_path = _text(_run_path({"id": run["parent"]}))
        identity.append(f'<div><dt>Related run</dt><dd><a href="{parent_path}">Open parent run</a></dd></div>')
    problem = run.get("problem")
    notice = f'<div class="notice pending" role="status">{_text(problem)}</div>' if problem else ""
    timeline = "".join(
        f'<li><div class="timeline-title"><strong>{_text(_label(item.get("stage")))}</strong>'
        f'{_time(item.get("at"))}</div><p>{_text(item.get("message"))}</p></li>'
        for item in run.get("timeline") or ()
    )
    evidence = "".join(
        f'<li><div class="timeline-title"><strong>{_text(item.get("kind"))}</strong>'
        f'{_time(item.get("at"))}</div><code>{_text(item.get("uri"))}</code></li>'
        for item in run.get("evidence") or ()
    )
    timeline = '<ol class="timeline">' + timeline + "</ol>" if timeline else '<p class="empty">No activity yet.</p>'
    evidence = '<ul class="evidence">' + evidence + "</ul>" if evidence else '<p class="empty">No evidence attached.</p>'
    return (
        '<a class="back" href="/runs"><span aria-hidden="true">←</span> Runs</a>'
        + _head(_run_name(run), subtitle=subtitle, actions=reports)
        + notice
        + '<section class="panel"><div class="panel-heading"><h2>Run details</h2></div>'
        + '<dl class="facts">' + "".join(identity) + "</dl></section>"
        + _decision_block(session, run, "wait", "Release approval")
        + _decision_block(session, run, "rollback", "Rollback")
        + '<div class="activity-grid"><section class="panel"><div class="panel-heading"><h2>Timeline</h2></div>'
        + timeline + '</section><section class="panel"><div class="panel-heading"><h2>Evidence</h2></div>'
        + evidence + "</section></div>"
    )


def _connections(connections, session, *, result=None, setup=None):
    cards = []
    feedback = ""
    if result is not None:
        text = "All connection checks passed." if result.get("ok") else "Some connection checks need attention."
        tone = "good" if result.get("ok") else "pending"
        feedback = f'<div class="notice {tone}" role="status">{text}</div>'
    if setup is not None:
        package = setup.get("pull_request") or setup
        url = _github_link(package.get("html_url") or package.get("url"))
        number = package.get("number")
        output = "The managed workflow is already installed." if package.get("managed_workflow_ready") else (
            "Setup workflow request was processed."
        )
        if url:
            label = f'Open pull request #{_text(number)}' if number else "Open pull request"
            output = f'<a href="{url}" rel="noreferrer">{label}</a>'
        feedback += f'<div class="notice good" role="status">{output}</div>'
    for key, name, fields in CONNECTION_SECTIONS:
        configured = connections.get(key) or {}
        check = (result or {}).get(key)
        status = "Configured" if configured.get("configured") else "Needs setup"
        detail = ""
        if isinstance(check, dict):
            status = "Passed" if check.get("ok") else "Not ready"
            if check.get("detail"):
                detail = f'<p class="connection-detail">{_text(check["detail"])}</p>'
        facts = "".join(
            f'<div><dt>{label}</dt><dd>{_text(configured.get(field) or "Not set")}</dd></div>'
            for field, label in fields
        )
        cards.append(
            f'<section class="panel connection"><div class="connection-heading"><h2>{name}</h2>'
            f'{_status(status)}</div><dl>{facts}</dl>{detail}</section>'
        )
    return (
        _head(
            "Connections",
            subtitle="Configure these values on the server, then check access from the console.",
            actions='<form method="post" action="/connections/preflight">'
            f'{_form_token(session)}<button class="button primary">Run preflight</button></form>',
        )
        + feedback + '<div class="connection-grid">' + "".join(cards) + "</div>"
        + '<section class="panel decision"><h2>Repository workflow</h2>'
        '<p>Open a pull request to install the trusted workflow in the connected repository.</p>'
        f'<form method="post" action="/connections/setup">{_form_token(session)}'
        '<button class="button secondary">Open setup pull request</button></form></section>'
    )


class WebApp:
    def __init__(self, service):
        self.service = service
        self.origin = _check_origin(service.config.get("public_url") or "http://127.0.0.1:8080")
        self.secure = self.origin.startswith("https:")
        prefix = "__Host-" if self.secure else ""
        self.session_cookie = prefix + "spp_session"
        self.oauth_cookie = prefix + "spp_oauth"
        self.sessions = ExpiringTokens()
        self.oauth_states = ExpiringTokens()
        self.redirect_uri = self.origin + "/auth/github/callback"

    def _authorized(self, actor):
        ids = self.service.config.get("operator_ids", ())
        return (
            OPERATOR_ID.fullmatch(actor) is not None
            and isinstance(ids, (list, tuple)) and actor in {str(value) for value in ids}
        )

    def _cookie(self, name, value, max_age):
        cookie = SimpleCookie()
        cookie[name] = value
        cookie[name]["path"] = "/"
        cookie[name]["max-age"] = max_age
        cookie[name]["httponly"] = True
        cookie[name]["samesite"] = "Lax"
        if self.secure:
            cookie[name]["secure"] = True
        return "Set-Cookie", cookie[name].OutputString()

    @staticmethod
    def _read_cookies(environ):
        cookies = SimpleCookie()
        try:
            cookies.load(environ.get("HTTP_COOKIE", ""))
        except CookieError:
            return {}
        return {name: morsel.value for name, morsel in cookies.items()}

    @staticmethod
    def _response(status, body="", *, content_type="text/html; charset=utf-8", headers=()):
        content = body.encode("utf-8") if isinstance(body, str) else body
        defaults = [
            ("Content-Type", content_type),
            ("Content-Length", str(len(content))),
            ("Cache-Control", "no-store"),
            ("Content-Security-Policy", "default-src 'none'; style-src 'self'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'"),
            ("Referrer-Policy", "same-origin"),
            ("X-Content-Type-Options", "nosniff"),
        ]
        return status, defaults + list(headers), content

    def _redirect(self, url, *headers):
        return self._response(HTTPStatus.SEE_OTHER, headers=[("Location", url), *headers])

    @staticmethod
    def _render(title, body, *, session=None, selected=""):
        header = '<a class="brand" href="/"><span aria-hidden="true" class="brand-mark"></span>Software Production Pipeline</a>'
        if session:
            links = "".join(
                f'<a href="{path}"' + (' aria-current="page"' if selected == path else "") + f'>{label}</a>'
                for label, path in NAVIGATION
            )
            header += (
                f'<nav aria-label="Main navigation">{links}</nav><div class="account">'
                f'<span>{_text(session.login)}</span><form method="post" action="/auth/logout">'
                f'{_form_token(session)}<button class="logout">Sign out</button></form></div>'
            )
        return (
            '<!doctype html><html lang="en"><head><meta charset="utf-8">'
            '<meta name="viewport" content="width=device-width,initial-scale=1">'
            f'<title>{_text(title)} · Software Production Pipeline</title>'
            '<link rel="stylesheet" href="/static/app.css"></head><body>'
            '<a class="skip-link" href="#main">Skip to content</a>'
            f'<header class="topbar"><div class="topbar-inner">{header}</div></header>'
            f'<main id="main" class="content">{body}</main></body></html>'
        )

    def _page(self, title, body, *, session=None, selected="", status=HTTPStatus.OK):
        return self._response(status, self._render(title, body, session=session, selected=selected))

    def _login(self):
        body = (
            '<section class="panel login">' + _head("Sign in to the console", subtitle="Use an authorized GitHub account.")
            + '<a class="button primary" href="/auth/github">Continue with GitHub</a></section>'
        )
        return self._page("Sign in", body)

    def _begin_login(self):
        state = self.oauth_states.issue(True, OAUTH_SECONDS)
        url = self.service.github.authorization_url(self.redirect_uri, state)
        return self._redirect(url, self._cookie(self.oauth_cookie, state, OAUTH_SECONDS))

    def _finish_login(self, environ, cookies):
        values = self._values(environ.get("QUERY_STRING", ""))
        state = values.get("state", "")
        cookie = cookies.get(self.oauth_cookie, "")
        if (not TOKEN.fullmatch(state) or not TOKEN.fullmatch(cookie)
                or not secrets.compare_digest(state, cookie)
                or self.oauth_states.get(state, consume=True) is None):
            raise WebError(HTTPStatus.FORBIDDEN, "This sign-in link expired. Start sign-in again.")
        clear_oauth = self._cookie(self.oauth_cookie, "", 0)
        code = values.get("code")
        if not code:
            raise WebError(HTTPStatus.FORBIDDEN, "GitHub sign-in was not completed.", (clear_oauth,))
        try:
            identity = self.service.github.login(code, self.redirect_uri)
            actor = str(identity["id"])
        except Exception as exc:
            if getattr(exc, "status", None) == 403:
                raise WebError(
                    HTTPStatus.FORBIDDEN, "GitHub denied access to the configured repository.",
                    (clear_oauth,),
                ) from None
            LOGGER.warning("GitHub login failed (%s)", type(exc).__name__)
            raise WebError(HTTPStatus.BAD_GATEWAY, "GitHub sign-in failed. Try again.", (clear_oauth,)) from None
        if not self._authorized(actor):
            raise WebError(
                HTTPStatus.FORBIDDEN, "Your GitHub account is outside this console’s operator allowlist.",
                (clear_oauth,),
            )
        self.sessions.get(cookies.get(self.session_cookie, ""), consume=True)
        session = Session(actor, str(identity.get("login") or actor), secrets.token_urlsafe(32))
        token = self.sessions.issue(session, SESSION_SECONDS)
        return self._redirect("/", self._cookie(self.session_cookie, token, SESSION_SECONDS), clear_oauth)

    @staticmethod
    def _values(encoded):
        try:
            values = parse_qs(encoded, keep_blank_values=True, errors="strict", max_num_fields=20)
        except (UnicodeError, ValueError):
            raise WebError(HTTPStatus.BAD_REQUEST, "The request data is invalid.") from None
        if any(len(items) != 1 for items in values.values()):
            raise WebError(HTTPStatus.BAD_REQUEST, "The request contains repeated parameters.")
        return {key: items[0] for key, items in values.items()}

    def _submission(self, environ, session):
        if environ.get("HTTP_ORIGIN") != self.origin:
            raise WebError(HTTPStatus.FORBIDDEN, "The request must come from this console.")
        if environ.get("CONTENT_TYPE", "").partition(";")[0].strip() != "application/x-www-form-urlencoded":
            raise WebError(HTTPStatus.UNSUPPORTED_MEDIA_TYPE, "Submit using the console form.")
        try:
            length = int(environ.get("CONTENT_LENGTH", ""))
            if length < 0:
                raise ValueError
        except ValueError:
            raise WebError(HTTPStatus.BAD_REQUEST, "The request body is invalid.") from None
        if length > MAX_FORM_BYTES:
            raise WebError(HTTPStatus.REQUEST_ENTITY_TOO_LARGE, "The request body is too large.")
        try:
            encoded = environ["wsgi.input"].read(length).decode("utf-8")
        except UnicodeError:
            raise WebError(HTTPStatus.BAD_REQUEST, "The request body must be UTF-8.") from None
        values = self._values(encoded)
        csrf = values.get("csrf", "")
        if not TOKEN.fullmatch(csrf) or not secrets.compare_digest(csrf, session.csrf):
            raise WebError(HTTPStatus.FORBIDDEN, "The form expired. Reload the page and try again.")
        return values

    def _load_run(self, run_id):
        try:
            run = self.service.get_run(run_id)
        except LookupError:
            run = None
        if run is None:
            raise WebError(HTTPStatus.NOT_FOUND, "This run could not be found.")
        return run

    def _read(self, path, session):
        if path == "/":
            body = _overview(self.service.list_runs(), self.service.connect_status())
            return self._page("Overview", body, session=session, selected=path)
        if path in {"/runs", "/approvals"}:
            runs = self.service.list_runs()
            title = "Runs"
            if path == "/approvals":
                runs = [run for run in runs if _has_action(run, "wait", "APPROVE")]
                title = "Approvals"
            body = _head(title) + f'<section class="panel">{_table(runs)}</section>'
            return self._page(title, body, session=session, selected=path)
        if path == "/connections":
            body = _connections(self.service.connect_status(), session)
            return self._page("Connections", body, session=session, selected="/connections")
        match = RUN_ROUTE.fullmatch(path)
        if match:
            run_id = match["id"]
            run = self._load_run(run_id)
            suffix = match["suffix"]
            if suffix in {"/report.json", "/report.md"}:
                format = suffix.split(".")[1]
                content_type = "application/json" if format == "json" else "text/markdown"
                body = self.service.report(run_id, format)
                return self._response(
                    HTTPStatus.OK, body, content_type=f"{content_type}; charset=utf-8",
                    headers=[("Content-Disposition", f'attachment; filename="{run_id}.{format}"')],
                )
            if not suffix:
                return self._page(_run_name(run), _run_detail(run, session), session=session, selected="/runs")
        raise WebError(HTTPStatus.NOT_FOUND, "This page could not be found.")

    def _write(self, path, environ, session, cookies):
        values = self._submission(environ, session)
        if path == "/auth/logout":
            self.sessions.get(cookies.get(self.session_cookie, ""), consume=True)
            return self._redirect("/", self._cookie(self.session_cookie, "", 0))
        if path in {"/connections/preflight", "/connections/setup"}:
            result = self.service.preflight() if path.endswith("/preflight") else None
            setup = self.service.setup(session.actor) if path.endswith("/setup") else None
            body = _connections(self.service.connect_status(), session, result=result, setup=setup)
            return self._page("Connections", body, session=session, selected="/connections")
        match = RUN_ROUTE.fullmatch(path)
        if match and match["suffix"] == "/decision":
            action, binding = values.get("action"), values.get("binding")
            if action not in ACTIONS or not binding:
                raise WebError(HTTPStatus.BAD_REQUEST, "Choose an available release action.")
            self._load_run(match["id"])
            try:
                result = self.service.decide(match["id"], session.actor, action, binding)
            except ValueError:
                raise WebError(
                    HTTPStatus.CONFLICT, "This action could not be accepted. Reload the run for its current state.",
                ) from None
            return self._redirect(_run_path(result))
        raise WebError(HTTPStatus.NOT_FOUND, "This page could not be found.")

    def __call__(self, environ, start_response):
        session = None
        method, path = environ["REQUEST_METHOD"], environ["PATH_INFO"]
        try:
            if method not in {"GET", "POST"}:
                raise WebError(HTTPStatus.METHOD_NOT_ALLOWED, "Use GET or POST.", (("Allow", "GET, POST"),))
            cookies = self._read_cookies(environ)
            session = self.sessions.get(cookies.get(self.session_cookie, ""))
            if session and not self._authorized(session.actor):
                session = None
            if method == "GET" and path == "/static/app.css":
                output = self._response(HTTPStatus.OK, STYLES.read_bytes(), content_type="text/css; charset=utf-8")
            elif method == "GET" and path == "/auth/github":
                output = self._begin_login()
            elif method == "GET" and path == "/auth/github/callback":
                output = self._finish_login(environ, cookies)
            elif method == "GET" and not session:
                output = self._login() if path == "/" else self._redirect("/")
            elif not session:
                raise WebError(HTTPStatus.UNAUTHORIZED, "Sign in to use the console.")
            elif method == "GET":
                output = self._read(path, session)
            else:
                output = self._write(path, environ, session, cookies)
        except WebError as exc:
            body = _head(exc.status.phrase, subtitle=exc.detail)
            back = '<a class="button secondary" href="/">Back to overview</a>' if session else (
                '<a class="button secondary" href="/">Back to sign in</a>'
            )
            output = self._response(
                exc.status, self._render(exc.status.phrase, body + back, session=session),
                headers=exc.headers,
            )
        except PermissionError:
            body = _head("Access denied", subtitle="Your GitHub account cannot perform this action.")
            output = self._page("Access denied", body, session=session, status=HTTPStatus.FORBIDDEN)
        except Exception as exc:
            LOGGER.error("Console request failed (%s)", type(exc).__name__)
            status = HTTPStatus.INTERNAL_SERVER_ERROR
            body = _head("Request failed", subtitle="Check the server and try again.")
            output = self._page("Request failed", body, session=session, status=status)
        status, headers, content = output
        if path == "/auth/github/callback":
            headers = [
                (name, "no-referrer" if name == "Referrer-Policy" else value) for name, value in headers
            ]
        start_response(f"{status.value} {status.phrase}", headers)
        return [content]


class _ThreadedServer(ThreadingMixIn, WSGIServer):
    daemon_threads = True


class _RequestHandler(WSGIRequestHandler):
    def log_request(self, code="-", size="-"):
        # The callback route may carry a one-time GitHub code in its query.
        LOGGER.debug("Console request finished with status %s", code)


def serve(service, *, host, port) -> None:
    """Serve the operator console with the configured public origin."""
    app = WebApp(service)
    with make_server(host, port, app, _ThreadedServer, _RequestHandler) as server:
        server.serve_forever()

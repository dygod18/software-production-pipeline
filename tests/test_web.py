import io
import re
import unittest
from http.cookies import SimpleCookie
from urllib.parse import parse_qs, urlencode, urlsplit
from wsgiref.util import setup_testing_defaults


class FixtureService:
    def __init__(self):
        self.config = {
            "operator_ids": ["101"],
            "public_url": "https://pipeline.example.test",
        }
        self.github = self
        self.decisions = []
        self.login_calls = []
        self.preflight_calls = 0
        self.setup_calls = []
        self.approval_open = True

    def authorization_url(self, redirect_uri, state):
        return "https://github.com/login/oauth/authorize?" + urlencode(
            {"redirect_uri": redirect_uri, "state": state}
        )

    def login(self, code, redirect_uri):
        self.login_calls.append((code, redirect_uri))
        return {"id": 101 if code == "member" else 202, "login": "release-owner"}

    def list_runs(self):
        return [self.get_run("run-1")]

    def get_run(self, run_id):
        if run_id != "run-1":
            raise KeyError(run_id)
        return {
            "id": run_id,
            "number": 17,
            "title": "<script>alert(1)</script>",
            "phase": "approval",
            "status": "WAITING_APPROVAL",
            "head_sha": "a" * 40,
            "created_at": "2026-12-03T01:00:00Z",
            "wait": {
                "binding": "approval-binding",
                "message": "Review staging evidence",
                "actions": ["APPROVE", "CANCEL"],
            } if self.approval_open else None,
            "rollback": {
                "binding": "rollback-binding",
                "message": "Restore the previous verified image.",
                "actions": ["ROLLBACK"],
            } if not self.approval_open else None,
            "timeline": [{"at": "2026-12-03T01:00:15Z", "stage": "checks",
                          "message": "CI passed"}],
            "evidence": [{"at": "2026-12-03T01:00:16Z", "kind": "CI job",
                          "uri": "javascript:alert(1)"}],
        }

    def decide(self, run_id, actor, action, binding):
        self.decisions.append((run_id, actor, action, binding))
        if action == "ROLLBACK":
            return {**self.get_run(run_id), "id": "rollback-1"}
        return self.get_run(run_id)

    def report(self, run_id, format):
        self.get_run(run_id)
        return '{"status": "WAITING_APPROVAL"}' if format == "json" else "# Report"

    def connect_status(self):
        return {
            "repository": {"configured": True, "name": "owner/repo", "token": "private-secret"},
            "environments": {"configured": True, "staging": "staging", "production": "production"},
            "model": {"configured": False},
        }

    def preflight(self):
        self.preflight_calls += 1
        return {
            "ok": False,
            "repository": {"ok": True, "detail": "Repository accessible"},
            "environments": {"ok": True, "detail": "Deployment environments found"},
            "model": {"ok": False, "detail": "Model credential is missing"},
        }

    def setup(self, actor):
        self.setup_calls.append(actor)
        return {"number": 46, "url": "https://github.com/owner/repo/pull/46"}


class Client:
    def __init__(self, app):
        self.app = app
        self.cookies = SimpleCookie()

    def request(self, path, *, method="GET", data=None, origin=None):
        parsed = urlsplit(path)
        body = urlencode(data or {}).encode()
        environ = {}
        setup_testing_defaults(environ)
        environ.update(
            REQUEST_METHOD=method,
            PATH_INFO=parsed.path,
            QUERY_STRING=parsed.query,
            CONTENT_TYPE="application/x-www-form-urlencoded",
            CONTENT_LENGTH=str(len(body)),
            HTTP_COOKIE="; ".join(f"{name}={cookie.value}" for name, cookie in self.cookies.items()),
            **{"wsgi.input": io.BytesIO(body)}
        )
        if origin is not None:
            environ["HTTP_ORIGIN"] = origin

        response = {}
        def start_response(status, headers):
            response.update(status=int(status.split()[0]), headers=dict(headers), raw_headers=headers)

        response["body"] = b"".join(self.app(environ, start_response)).decode()
        for name, value in response["raw_headers"]:
            if name == "Set-Cookie":
                stored = SimpleCookie(value)
                for key, cookie in stored.items():
                    if cookie["max-age"] == "0":
                        self.cookies.pop(key, None)
                    else:
                        self.cookies[key] = cookie.value
        return response

    def begin_login(self):
        response = self.request("/auth/github")
        location = urlsplit(response["headers"]["Location"])
        return response, parse_qs(location.query)["state"][0]

    def sign_in(self):
        _, state = self.begin_login()
        return self.request("/auth/github/callback?" + urlencode({"code": "member", "state": state}))


class WebTests(unittest.TestCase):
    def setUp(self):
        from spp.web import WebApp

        self.service = FixtureService()
        self.client = Client(WebApp(self.service))

    def test_anonymous_requests_cannot_read_run_or_report(self):
        self.assertNotIn("owner/repo", self.client.request("/")["body"])
        for path in ("/runs", "/runs/run-1", "/runs/run-1/report.json", "/connections"):
            with self.subTest(path=path):
                self.assertIn(self.client.request(path)["status"], (303, 401))
        invalid = self.client.request("/runs/run-1/decision", method="POST",
                                      data={"action": "APPROVE", "binding": "approval-binding"})
        self.assertEqual(invalid["status"], 401)
        self.assertEqual(self.service.decisions, [])

    def test_oauth_state_is_bound_to_browser_and_single_use(self):
        start, state = self.client.begin_login()
        self.assertIn("HttpOnly", start["headers"]["Set-Cookie"])
        self.assertIn("Secure", start["headers"]["Set-Cookie"])
        callback = "/auth/github/callback?" + urlencode({"code": "member", "state": state})
        another = Client(self.client.app)
        self.assertEqual(another.request(callback)["status"], 403)
        self.assertEqual(self.client.request(callback)["status"], 303)
        self.assertEqual(self.client.request(callback)["status"], 403)
        self.assertEqual(self.service.login_calls, [
            ("member", "https://pipeline.example.test/auth/github/callback")
        ])

    def test_numeric_operator_allowlist_blocks_matching_display_name(self):
        _, state = self.client.begin_login()
        callback = "/auth/github/callback?" + urlencode({"code": "stranger", "state": state})
        self.assertEqual(self.client.request(callback)["status"], 403)
        self.assertIn(self.client.request("/runs")["status"], (303, 401))

    def test_approval_checks_origin_nonce_and_forwards_binding(self):
        sign_in = self.client.sign_in()
        cookie = next(value for name, value in sign_in["raw_headers"]
                      if name == "Set-Cookie" and "session" in value)
        self.assertIn("HttpOnly", cookie)
        self.assertIn("SameSite=Lax", cookie)
        self.assertIn("Secure", cookie)
        detail = self.client.request("/runs/run-1")["body"]
        csrf = re.search(r'name="csrf" value="([A-Za-z0-9_-]+)"', detail).group(1)
        action = {"action": "APPROVE", "binding": "approval-binding", "csrf": csrf}
        for origin, data in (("https://malicious.test", action),
                             (None, action),
                             ("https://pipeline.example.test", {**action, "csrf": "bad"})):
            response = self.client.request("/runs/run-1/decision", method="POST",
                                           origin=origin, data=data)
            self.assertEqual(response["status"], 403)
        self.assertEqual(self.service.decisions, [])
        response = self.client.request("/runs/run-1/decision", method="POST",
                                       origin="https://pipeline.example.test", data=action)
        self.assertEqual(response["status"], 303)
        self.assertEqual(self.service.decisions, [("run-1", "101", "APPROVE", "approval-binding")])

    def test_run_evidence_is_escaped_and_report_is_attachment(self):
        self.client.sign_in()
        detail = self.client.request("/runs/run-1")
        self.assertEqual(detail["status"], 200)
        self.assertIn("&lt;script&gt;", detail["body"])
        self.assertNotIn("<script>alert(1)</script>", detail["body"])
        self.assertNotIn('href="javascript:', detail["body"])
        self.assertEqual(self.client.request("/runs/missing")["status"], 404)
        report = self.client.request("/runs/run-1/report.md")
        self.assertEqual(report["status"], 200)
        self.assertIn("attachment", report["headers"]["Content-Disposition"])
        self.assertEqual(report["body"], "# Report")

    def test_rollback_opens_the_new_tracked_run(self):
        self.service.approval_open = False
        self.client.sign_in()
        detail = self.client.request("/runs/run-1")["body"]
        self.assertIn('value="ROLLBACK"', detail)
        csrf = re.search(r'name="csrf" value="([A-Za-z0-9_-]+)"', detail).group(1)
        result = self.client.request(
            "/runs/run-1/decision", method="POST", origin="https://pipeline.example.test",
            data={"action": "ROLLBACK", "binding": "rollback-binding", "csrf": csrf},
        )
        self.assertEqual(result["status"], 303)
        self.assertEqual(result["headers"]["Location"], "/runs/rollback-1")
        self.assertEqual(self.service.decisions, [("run-1", "101", "ROLLBACK", "rollback-binding")])

    def test_preflight_and_setup_require_explicit_post_and_hide_raw_values(self):
        self.client.sign_in()
        connections = self.client.request("/connections")["body"]
        self.assertIn("owner/repo", connections)
        self.assertNotIn("private-secret", connections)
        self.assertEqual(self.service.preflight_calls, 0)
        csrf = re.search(r'name="csrf" value="([A-Za-z0-9_-]+)"', connections).group(1)
        result = self.client.request("/connections/preflight", method="POST",
                                     origin="https://pipeline.example.test", data={"csrf": csrf})
        self.assertEqual(result["status"], 200)
        self.assertIn("Model credential is missing", result["body"])
        self.assertEqual(self.service.preflight_calls, 1)
        self.assertEqual(self.service.setup_calls, [])
        result = self.client.request("/connections/setup", method="POST",
                                     origin="https://pipeline.example.test", data={"csrf": csrf})
        self.assertEqual(result["status"], 200)
        self.assertIn("https://github.com/owner/repo/pull/46", result["body"])
        self.assertEqual(self.service.setup_calls, ["101"])


if __name__ == "__main__":
    unittest.main()

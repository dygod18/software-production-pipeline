"""Run the release controller, initialize configuration, verify connections or inspect local data."""

from __future__ import annotations

import argparse
import json
import logging
import sys
import threading
from pathlib import Path

from .config import load, normalize
from .pipeline import build_service


def _prompt(label: str, default: str = "") -> str:
    suffix = f" [{default}]" if default else ""
    answer = input(f"{label}{suffix}: ").strip()
    return answer or default


def _init_config(args: argparse.Namespace) -> int:
    output = Path(args.output)
    if output.exists() and not args.force:
        print(f"{output} already exists. Pass --force to overwrite.", file=sys.stderr)
        return 1

    if args.non_interactive:
        repo = args.repo or "example-org/service"
        operator_id = args.operator_id or "1234567"
        ci_mode = args.ci_mode
        prod_ns = args.prod_namespace
        prod_dep = args.prod_deployment
        prod_container = args.prod_container
        prod_health = args.prod_health_url
        with_staging = bool(args.staging_namespace)
        with_model = bool(args.model_base_url)
        notify_type = args.notify_type or ""
    else:
        print("Software Production Pipeline — Quick Setup\n")
        repo = _prompt("GitHub repository (owner/name)", args.repo or "example-org/service")
        operator_id = _prompt("Your GitHub numeric user ID (run `gh api user --jq .id`)", args.operator_id or "1234567")
        ci_mode = _prompt("CI mode ('managed' bundled workflow or 'external' BYO-CI)", args.ci_mode)
        prod_ns = _prompt("Production Kubernetes namespace", args.prod_namespace)
        prod_dep = _prompt("Production Deployment name", args.prod_deployment)
        prod_container = _prompt("Production container name", args.prod_container)
        prod_health = _prompt("Production health URL", args.prod_health_url)
        with_staging = _prompt("Configure a staging environment? (y/N)", "n").lower().startswith("y")
        with_model = _prompt("Enable optional AI review & auto-repair? (y/N)", "n").lower().startswith("y")
        notify_type = _prompt("Notification webhook channel (slack/feishu/dingtalk/wecom/generic or blank)", "")

    environments: dict = {
        "production": {
            "namespace": prod_ns,
            "deployment": prod_dep,
            "container": prod_container,
            "health_url": prod_health,
            "max_restart_delta": 0,
        }
    }
    if with_staging:
        st_ns = args.staging_namespace if args.non_interactive else _prompt("Staging namespace", "staging")
        st_dep = args.staging_deployment if args.non_interactive else _prompt("Staging Deployment", prod_dep)
        st_health = args.staging_health_url if args.non_interactive else _prompt(
            "Staging health URL", f"http://{st_dep}.{st_ns}.svc.cluster.local/health"
        )
        environments["staging"] = {
            "namespace": st_ns,
            "deployment": st_dep,
            "container": prod_container,
            "health_url": st_health,
        }

    raw: dict = {
        "public_url": args.public_url,
        "operator_ids": [operator_id],
        "allow_repo_viewers": True,
        "repository": {
            "repository": repo,
            "app_id": int(args.app_id),
            "installation_id": int(args.installation_id),
            "client_id": args.client_id,
            "private_key_env": "SPP_GITHUB_PRIVATE_KEY",
            "client_secret_env": "SPP_GITHUB_CLIENT_SECRET",
            "webhook_secret_env": "SPP_GITHUB_WEBHOOK_SECRET",
            "ci_mode": ci_mode,
            "workflow": "software-production.yml",
            "platform": args.platform,
            "allowed_registries": [args.registry] if args.registry else ["ghcr.io/"],
        },
        "environments": environments,
        "notifications": {
            "pr_comments": True,
            "pr_commands": True,
            "webhooks": (
                [{"type": notify_type, "url_env": f"SPP_{notify_type.upper()}_WEBHOOK_URL"}]
                if notify_type else []
            ),
        },
        "policy": {
            "poll_seconds": 30,
            "observation_seconds": 86400,
            "observation_check_seconds": 300,
            "action_timeout_seconds": 3600,
            "fix_rounds": 2,
            "repair_paths": ["src/"],
            "auto_rollback_on_failure": False,
        },
    }
    if with_model:
        raw["model"] = {
            "name": args.model_name if args.non_interactive else _prompt("Model name", "gpt-4.1"),
            "base_url": args.model_base_url if args.non_interactive else _prompt("Model OpenAI-compatible base URL", "https://api.openai.com/v1"),
            "api_key_env": "SPP_MODEL_API_KEY",
        }
    normalized = normalize(raw)
    output.write_text(json.dumps(normalized, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"Wrote validated config to {output}")
    print("\nNext steps (local run using your current ~/.kube/config):")
    print("  export SPP_GITHUB_PRIVATE_KEY=\"$(cat github-app.pem)\"")
    print("  export SPP_GITHUB_CLIENT_SECRET=\"<your-client-secret>\"")
    if notify_type:
        print(f"  export SPP_{notify_type.upper()}_WEBHOOK_URL=\"<your-webhook-url>\"")
    print(f"  spp doctor --config {output}")
    print(f"  spp serve --config {output}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="spp")
    commands = parser.add_subparsers(dest="command", required=True)
    init_cmd = commands.add_parser("init", help="Generate a minimal local or cluster configuration")
    init_cmd.add_argument("--output", type=Path, default=Path("config.local.json"))
    init_cmd.add_argument("--force", action="store_true")
    init_cmd.add_argument("--non-interactive", action="store_true")
    init_cmd.add_argument("--repo", default="")
    init_cmd.add_argument("--operator-id", default="")
    init_cmd.add_argument("--app-id", default="123456")
    init_cmd.add_argument("--installation-id", default="12345678")
    init_cmd.add_argument("--client-id", default="replace-with-github-app-client-id")
    init_cmd.add_argument("--ci-mode", choices=("managed", "external"), default="external")
    init_cmd.add_argument("--platform", choices=("linux/amd64", "linux/arm64"), default="linux/amd64")
    init_cmd.add_argument("--registry", default="ghcr.io/")
    init_cmd.add_argument("--public-url", default="http://127.0.0.1:8080")
    init_cmd.add_argument("--prod-namespace", default="default")
    init_cmd.add_argument("--prod-deployment", default="app")
    init_cmd.add_argument("--prod-container", default="web")
    init_cmd.add_argument("--prod-health-url", default="http://app.default.svc.cluster.local/health")
    init_cmd.add_argument("--staging-namespace", default="")
    init_cmd.add_argument("--staging-deployment", default="app")
    init_cmd.add_argument("--staging-health-url", default="")
    init_cmd.add_argument("--model-base-url", default="")
    init_cmd.add_argument("--model-name", default="gpt-4.1")
    init_cmd.add_argument("--notify-type", choices=("", "slack", "feishu", "dingtalk", "wecom", "generic"), default="")

    for name in ("serve", "doctor", "tick", "runs", "report"):
        sub = commands.add_parser(name)
        sub.add_argument("--config", type=Path, default=Path("config.local.json"))
        sub.add_argument("--data-dir", type=Path, default=Path(".spp"))
        if name == "serve":
            sub.add_argument("--host", default="127.0.0.1")
            sub.add_argument("--port", type=int, default=8080)
        if name == "report":
            sub.add_argument("run_id")
            sub.add_argument("--format", choices=("json", "md"), default="json")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO)
    if args.command == "init":
        try:
            return _init_config(args)
        except (ValueError, OSError) as exc:
            print(str(exc), file=sys.stderr)
            return 1
    try:
        service = build_service(load(args.config), args.data_dir)
    except (ValueError, OSError) as exc:
        parser.error(str(exc))
    try:
        if args.command == "serve":
            from .web import serve

            stop = threading.Event()
            worker = threading.Thread(target=service.worker, args=(stop,), daemon=True)
            worker.start()
            try:
                serve(service, host=args.host, port=args.port)
            finally:
                stop.set()
                worker.join()
        elif args.command == "report":
            sys.stdout.write(service.report(args.run_id, args.format))
        else:
            result = {"doctor": service.preflight, "tick": service.tick, "runs": service.list_runs}[args.command]()
            print(json.dumps(result, indent=2, ensure_ascii=False))
            return int(isinstance(result, dict) and result.get("ok") is False)
    except KeyboardInterrupt:
        return 130
    except (KeyError, ValueError, RuntimeError, OSError) as exc:
        print(str(exc), file=sys.stderr)
        return 1
    finally:
        service.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

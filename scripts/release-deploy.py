#!/usr/bin/env python3
"""Validate or deploy a compatible immutable Legacy to AI release on the current Docker host."""
import argparse
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
from urllib.parse import urlsplit
from uuid import UUID

ROOT = Path(__file__).resolve().parents[1]
REGISTRY = "ghcr.io/jaisato/legacy-to-ai"
CLOUD_HOST = "legacy-ai.jasato.com"
IMAGES = {
    "app": ("APP_IMAGE", ("app", "migrate")),
    "search": ("SEARCH_IMAGE", ("search", "index-migrate")),
    "analytics-ingest": ("ANALYTICS_INGEST_IMAGE", ("analytics-ingest", "analytics-migrate")),
    "analytics-publisher": ("ANALYTICS_PUBLISHER_IMAGE", (
        "catalog-init", "table-init", "analytics-publish", "dagster-init",
        "analytics-code", "analytics-daemon", "analytics-web", "analytics-query")),
}
MIGRATIONS = ("src/main/resources/db/migration", "services/search/src/main/resources/db/migration",
              "services/analytics-ingest/migrations")


def migrations():
    digest = hashlib.sha256()
    for directory in MIGRATIONS:
        for file in sorted((ROOT / directory).glob("*.sql")):
            digest.update(str(file.relative_to(ROOT)).encode() + b"\0" + file.read_bytes() + b"\0")
    return digest.hexdigest()


def private(path):
    if path.is_symlink() or not path.is_file() or path.stat().st_mode & 0o077:
        raise ValueError(f"Expected an owner-only regular file: {path.name}")
    return path.absolute()


def atomic_json(path, data):
    temp = path.with_suffix(".tmp")
    with temp.open("w") as output:
        json.dump(data, output, indent=2)
        output.write("\n")
    temp.replace(path)


@contextmanager
def exclusive(directory):
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    if directory.is_symlink() or directory.stat().st_mode & 0o077:
        raise ValueError("Production state directory must be private")
    with (directory / "deploy.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def release(path, *, match_schema=True):
    data = json.loads(path.read_text())
    if not re.fullmatch(r"[0-9a-f]{40}", data.get("commit", "")):
        raise ValueError("Release must identify a Git commit")
    if match_schema and data.get("migration_sha256") != migrations():
        raise ValueError("Release migrations differ from the checked-out schema")
    for name in IMAGES:
        if not re.fullmatch(re.escape(f"{REGISTRY}-{name}@sha256:") + r"[0-9a-f]{64}", data["images"].get(name, "")):
            raise ValueError(f"Expected a digest of the private {name} package")
    return data


def ingress(team, audience, credentials):
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{1,62}", team) or not re.fullmatch(r"[a-f0-9]{64}", audience):
        raise ValueError("Invalid Cloudflare team name or application audience")
    tunnel = str(UUID(json.loads(credentials.read_text())["TunnelID"]))
    return {"tunnel": tunnel, "credentials-file": "/etc/cloudflared/credential.json", "ingress": [
        {"hostname": CLOUD_HOST, "service": "http://app:8080",
         "originRequest": {"access": {"required": True, "teamName": team, "audTag": [audience]}}},
        {"service": "http_status:404"},
    ]}


def render(command, env, manifest):
    process = subprocess.run([*command, "--profile", "search", "--profile", "analytics", "--profile", "ingress",
                              "--profile", "maintenance", "config", "--format", "json"],
                             env=env, cwd=ROOT, capture_output=True, text=True, timeout=45)
    if process.returncode:
        raise ValueError("Production Compose validation failed. Verify the env file and Compose version")
    services = json.loads(process.stdout)["services"]
    for name, service in services.items():
        if service.get("ports") or service.get("build") or "@sha256:" not in service.get("image", ""):
            raise ValueError(f"{name} has a published port, local build or mutable image")
    for component, (_, names) in IMAGES.items():
        for name in names:
            if services[name]["image"] != manifest["images"][component]:
                raise ValueError(f"Unexpected release image for {name}")
    runtime = services["app"]["environment"]
    model = urlsplit(runtime.get("ASSISTANT_MODEL_BASE_URL", ""))
    if (model.scheme != "https" or not model.hostname or model.username or model.password or
            model.query or model.fragment or not runtime.get("ASSISTANT_MODEL") or
            not runtime.get("ASSISTANT_MODEL_API_KEY") or runtime["SESSION_COOKIE_SECURE"] != "true"):
        raise ValueError("Require an HTTPS production model endpoint, credential, model and secure cookies")
    return len(services)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("fingerprint", "check", "deploy", "rollback"))
    parser.add_argument("--manifest", type=Path)
    parser.add_argument("--env", type=Path, default=ROOT / ".env.production")
    parser.add_argument("--state", type=Path, default=ROOT / ".local/production")
    parser.add_argument("--cloudflare-team")
    parser.add_argument("--cloudflare-audience")
    parser.add_argument("--cloudflare-credentials", type=Path)
    args = parser.parse_args()
    if args.action == "fingerprint":
        print(migrations())
        return
    if not (args.cloudflare_team and args.cloudflare_audience and args.cloudflare_credentials):
        parser.error("Set the Cloudflare team, Access audience and credential path")
    if args.action != "rollback" and not args.manifest:
        parser.error("Set --manifest to the immutable release manifest")
    os.umask(0o077)
    with exclusive(args.state):
        active = args.state / "active.json"
        previous = args.state / "previous.json"
        manifest = release(previous if args.action == "rollback" else args.manifest)
        if active.exists():
            release(active, match_schema=args.action == "rollback")
        credentials = private(args.cloudflare_credentials)
        config = args.state / "ingress.json"
        named_tunnel = ingress(args.cloudflare_team, args.cloudflare_audience, credentials)
        # A check uses its own file. It cannot change live ingress.
        if args.action == "check":
            config = args.state / "ingress-check.json"
        env = {k: os.environ[k] for k in ("PATH", "HOME", "LANG", "XDG_RUNTIME_DIR") if k in os.environ}
        env.update({env_name: manifest["images"][name] for name, (env_name, _) in IMAGES.items()})
        env.update(CLOUDFLARE_CONFIG=str(config.absolute()), CLOUDFLARE_CREDENTIALS=str(credentials))
        command = ["docker", "compose", "--project-name", "legacy-to-ai-prod", "--env-file", str(private(args.env)),
                   "-f", "compose.yaml", "-f", "compose.search.yaml", "-f", "compose.analytics.yaml", "-f", "compose.production.yaml"]
        count = render(command, env, manifest)
        atomic_json(config, named_tunnel)
        if args.action == "check":
            print(f"Validated {count} Compose services with immutable images and no published ports")
            return

        def run(*items, timeout=900):
            subprocess.run([*command, *items], env=env, cwd=ROOT, check=True, timeout=timeout)

        # The tunnel starts after the data services and active index are ready.
        run("--profile", "search", "--profile", "analytics", "--profile", "ingress", "pull")
        run("up", "-d", "--no-build", "--wait", "--wait-timeout", "300")
        run("run", "--rm", "--no-deps", "connector-init")
        run("--profile", "search", "--profile", "analytics", "up", "-d", "--no-build", "--wait", "--wait-timeout", "600")
        run("--profile", "search", "run", "--rm", "--no-deps", "--entrypoint", "python",
            "maintenance", "/generations.py", "upgrade-v3")
        run("--profile", "ingress", "up", "-d", "--no-deps", "--no-build", "cloudflared")
        if active.exists() and json.loads(active.read_text()) != manifest:
            atomic_json(previous, json.loads(active.read_text()))
        atomic_json(active, manifest)
        print(f"Applied release {manifest['commit']} on the current Docker host")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, KeyError, OSError) as failure:
        raise SystemExit(str(failure)) from None

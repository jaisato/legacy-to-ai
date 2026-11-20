#!/usr/bin/env python3
"""Cold encrypted backup and restore into new project volumes."""
import argparse
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
VOLUMES = ("postgres-data", "kafka-data", "qdrant-data", "lake-data", "dagster-data")
IMAGE = "python:3.12-slim-bookworm@sha256:935c3c5b12357a7e10caa9c1e6ca5692344d97cf229832ef584be2cec9fc03df"


def docker(*args, capture=False):
    return subprocess.run(["docker", *args], check=True, capture_output=capture, text=True).stdout


def mounts(project, target, readonly=False):
    args = []
    for name in VOLUMES:
        volume = f"{project}_{name}"
        label = docker("volume", "inspect", "-f", '{{index .Labels "com.docker.compose.project"}}', volume, capture=True)
        if label.strip() != project:
            raise ValueError(f"Volume {volume} does not belong to {project}")
        option = f"type=volume,source={volume},target={target}/{name}"
        args.extend(("--mount", option + (",readonly" if readonly else "")))
    return args


def process(producer, consumer, output=None):
    with subprocess.Popen(producer, stdout=subprocess.PIPE) as first:
        try:
            with subprocess.Popen(consumer, stdin=first.stdout, stdout=output) as second:
                first.stdout.close()
                second_status = second.wait()
                first_status = first.wait()
        finally:
            if first.poll() is None:
                first.kill()
        if first_status or second_status:
            raise ValueError(f"Backup pipeline failed ({first_status}, {second_status})")


def ensure_stopped(project):
    if docker("ps", "-q", "--filter", f"label=com.docker.compose.project={project}", capture=True).strip():
        raise ValueError(f"Stop the {project} Compose project before copying its data volumes")


def service_images(project):
    containers = docker("ps", "-aq", "--filter", f"label=com.docker.compose.project={project}",
                        "--filter", "label=com.docker.compose.oneoff=False", capture=True).split()
    if not containers:
        return {}
    template = '{{index .Config.Labels "com.docker.compose.service"}} {{.Image}}'
    rows = docker("inspect", "--format", template, *containers, capture=True).splitlines()
    return dict(row.split() for row in rows)


def backup(project, destination, gpg):
    ensure_stopped(project)
    if destination.exists() or destination.is_symlink():
        raise ValueError("Choose a new backup path")
    args = mounts(project, "/bundle", readonly=True)
    with tempfile.TemporaryDirectory(prefix="legacy-backup-") as workspace:
        manifest = Path(workspace) / "manifest.json"
        manifest.write_text(json.dumps({"format": 1, "project": project, "volumes": VOLUMES,
                                        "created_at": datetime.now(timezone.utc).isoformat(),
                                        "service_images": service_images(project),
                                        "tools_commit": subprocess.check_output(["git", "rev-parse", "HEAD"],
                                                                          cwd=ROOT, text=True).strip()}) + "\n")
        producer = ["docker", "run", "--rm", "--network", "none", "--read-only", "--cap-drop", "ALL",
                    "--cap-add", "DAC_READ_SEARCH", "--security-opt", "no-new-privileges", *args,
                    "--mount", f"type=bind,source={manifest},target=/bundle/manifest.json,readonly",
                    IMAGE, "tar", "-C", "/bundle", "--numeric-owner", "-czf", "-", "manifest.json", *VOLUMES]
        with tempfile.NamedTemporaryFile(dir=destination.parent, prefix=".backup-", delete=False) as output:
            pending = Path(output.name)
            try:
                process(producer, [*gpg, "--no-symkey-cache", "--cipher-algo", "AES256", "--symmetric"], output)
                ensure_stopped(project)
                output.flush()
                os.fsync(output.fileno())
                os.link(pending, destination)
            finally:
                pending.unlink(missing_ok=True)


def restore(project, source, gpg):
    ensure_stopped(project)
    if docker("ps", "-aq", "--filter", f"label=com.docker.compose.project={project}", capture=True).strip():
        raise ValueError("Restore project already has containers")
    existing = set(docker("volume", "ls", "--format", "{{.Name}}", capture=True).splitlines())
    names = tuple(f"{project}_{name}" for name in VOLUMES)
    if existing.intersection(names):
        raise ValueError("Restore requires a fresh project name")
    for name, volume in zip(VOLUMES, names, strict=True):
        docker("volume", "create", "--label", f"com.docker.compose.project={project}",
               "--label", f"com.docker.compose.volume={name}", volume, capture=True)
    args = mounts(project, "/restore")
    consumer = ["docker", "run", "--rm", "-i", "--network", "none", "--read-only", "--cap-drop", "ALL",
                "--cap-add", "CHOWN", "--cap-add", "FOWNER", "--cap-add", "DAC_OVERRIDE",
                "--security-opt", "no-new-privileges", *args,
                "--mount", f"type=bind,source={ROOT / 'docker/backup/restore.py'},target=/restore.py,readonly",
                IMAGE, "python", "/restore.py"]
    process([*gpg, "--decrypt", str(source)], consumer)
    print("Restored into fresh volumes. Use the matching release and service credentials to verify them.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("backup", "restore-check"))
    parser.add_argument("--project", required=True)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--key-file", type=Path, required=True)
    args = parser.parse_args()
    if args.action == "backup" and args.project not in ("legacy-to-ai", "legacy-to-ai-prod") and not re.fullmatch(
            r"legacy-to-ai-drill-[a-z0-9-]{1,30}", args.project):
        parser.error("Backup is restricted to this project's local, production or drill stack")
    if args.action == "restore-check" and not re.fullmatch(r"legacy-to-ai-drill-[a-z0-9-]{1,30}", args.project):
        parser.error("Restore is restricted to fresh legacy-to-ai-drill-* project names")
    if args.key_file.is_symlink() or not args.key_file.is_file() or args.key_file.stat().st_mode & 0o077:
        parser.error("The GPG passphrase file must be owner-only and separate from the archive")
    os.umask(0o077)
    lock_dir = ROOT / ".local"
    lock_dir.mkdir(mode=0o700, exist_ok=True)
    with (lock_dir / "backup.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        gpg = ["gpg", "--batch", "--no-tty", "--pinentry-mode", "loopback",
               "--passphrase-file", str(args.key_file.absolute()), "--output", "-"]
        action = backup if args.action == "backup" else restore
        action(args.project, args.archive.absolute(), gpg)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, subprocess.CalledProcessError) as failure:
        raise SystemExit(str(failure)) from None

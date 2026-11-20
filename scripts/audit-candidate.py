#!/usr/bin/env python3
"""Produce SBOMs and vulnerability summaries for the actual local runtime images."""
import argparse
from datetime import datetime, timezone
import json
import os
import re
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
SYFT = "anchore/syft:v1.38.0@sha256:825cad3a952c87676a6d07e9a3bb05ac9c401d598360070e970aa46d54c1727e"
TRIVY = "aquasec/trivy:0.68.2@sha256:05d0126976bdedcd0782a0336f77832dbea1c81b9cc5e4b3a5ea5d2ec863aca7"
IMAGES = ("legacy-to-ai", "legacy-to-ai-search", "legacy-to-ai-analytics-ingest", "legacy-to-ai-analytics-publisher")


def run(*args, **kwargs):
    return subprocess.run(args, cwd=ROOT, check=True, **kwargs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tag", default="local")
    parser.add_argument("--policy", choices=("all", "actionable"), default="all",
                        help="Actionable fails on all critical findings and high findings with a fix")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,80}", args.tag):
        parser.error("Invalid local image tag")
    os.umask(0o077)
    now = datetime.now(timezone.utc)
    output = ROOT / ".local/audit" / now.strftime("%Y%m%dT%H%M%S%fZ")
    output.mkdir(parents=True)
    cache = ROOT / ".local/trivy-cache"
    cache.mkdir(exist_ok=True)
    uid = f"{os.getuid()}:{os.getgid()}"
    report = {"created_at": now.isoformat(), "syft": SYFT, "trivy": TRIVY,
              "status": "running", "tag": args.tag, "policy": args.policy, "images": {}}
    try:
        with tempfile.TemporaryDirectory(dir=output) as tmp:
            bundle = Path(tmp) / "image.tar"
            scratch = Path(tmp) / "scratch"
            scratch.mkdir()
            sandbox = ["--cpus", "2", "--user", uid, "-v", f"{scratch}:/scan",
                       "-e", "TMPDIR=/scan", "-e", "XDG_CACHE_HOME=/scan"]
            for name in IMAGES:
                inspect = json.loads(run("docker", "image", "inspect", f"{name}:{args.tag}",
                                         capture_output=True, text=True).stdout)[0]
                image = inspect["Id"]
                report["images"][name] = {"id": image, "repo_digests": inspect.get("RepoDigests") or []}
                run("docker", "image", "save", "-o", str(bundle), image)
                mount = ["-v", f"{bundle}:/image.tar:ro"]
                with (output / f"{name}.cdx.json").open("w") as sbom:
                    run("docker", "run", "--rm", "--network", "none", *sandbox, "-e", "SYFT_CHECK_FOR_APP_UPDATE=false", *mount, SYFT,
                        "docker-archive:/image.tar", "-o", "cyclonedx-json", stdout=sbom)
                scan = output / f"{name}.trivy.json"
                with scan.open("w") as vulnerability:
                    run("docker", "run", "--rm", *sandbox, *mount,
                        "-v", f"{cache}:/cache", TRIVY, "--cache-dir", "/cache", "image", "--quiet", "--skip-version-check",
                        "--input", "/image.tar", "--scanners", "vuln", "--severity", "HIGH,CRITICAL",
                        "--format", "json", "--timeout", "8m", stdout=vulnerability)
                findings = [v for result in json.loads(scan.read_text()).get("Results", [])
                            for v in result.get("Vulnerabilities", []) or []]
                for severity in ("HIGH", "CRITICAL"):
                    report["images"][name][severity.lower()] = sum(v["Severity"] == severity for v in findings)
                image_report = report["images"][name]
                image_report["fixable_high"] = sum(
                    v["Severity"] == "HIGH" and bool(v.get("FixedVersion", "").strip())
                    for v in findings
                )
                critical = image_report["critical"]
                fixable = image_report["fixable_high"]
                unfixed = image_report["high"] - fixable
                message = f"{name}: {critical} critical, {fixable} fixable high, {unfixed} high without a fix"
                if os.getenv("GITHUB_ACTIONS") == "true":
                    if critical or fixable:
                        message = f"::error title=Runtime security audit::{message}"
                    elif unfixed:
                        message = f"::warning title=Runtime security audit::{message}"
                print(message, flush=True)
                bundle.unlink()
        report["status"] = ("findings" if any(v["high"] or v["critical"] for v in report["images"].values())
                            else "passed")
    except BaseException as failure:
        report.update(status="failed", error=type(failure).__name__)
        raise
    finally:
        (output / "summary.json").write_text(json.dumps(report, indent=2) + "\n")
        print(f"{report['status']}: {output}")
    if args.policy == "actionable":
        return int(any(v["critical"] or v["fixable_high"] for v in report["images"].values()))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    sys.exit(main())

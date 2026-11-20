#!/usr/bin/env python3
"""Exercise deployment state and Cloudflare Access verification without network access."""
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from uuid import uuid4

spec = spec_from_file_location("deployment", Path(__file__).with_name("release-deploy.py"))
deployment = module_from_spec(spec)
spec.loader.exec_module(deployment)


class AccessTests(unittest.TestCase):
    def test_requires_approved_login_url_or_denial_and_authenticated_origin(self):
        login = "https://example-team.cloudflareaccess.com/cdn-cgi/access/login/legacy-ai.jasato.com"
        healthy = (200, "", b'{"status":"UP"}')
        headers = {"CF-Access-Client-Id": "test-id", "CF-Access-Client-Secret": "test-secret"}
        with patch.object(deployment, "readiness", side_effect=[(302, login, b""), healthy]) as request:
            deployment.verify_access("example-team", headers, seconds=0)
            self.assertEqual([call.args for call in request.call_args_list], [({},), (headers,)])

        for anonymous, authenticated in [
            (healthy, healthy),
            ((302, login.replace("example-team", "another-team"), b""), healthy),
            ((403, "", b""), (403, "", b"")),
            ((403, "", b""), (200, "", b'{"status":"DOWN"}')),
        ]:
            with self.subTest(status=(anonymous, authenticated)):
                with patch.object(deployment, "readiness", side_effect=[anonymous, authenticated]):
                    with self.assertRaisesRegex(ValueError, "could not be verified"):
                        deployment.verify_access("example-team", headers, seconds=0)


class ManifestTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.state = self.root / "state"
        self.env = self.write("env", {})
        self.tunnel = self.write("tunnel.json", {"TunnelID": str(uuid4())})
        self.access = self.write("access.json", {"client_id": "test-id", "client_secret": "test-secret"})
        self.first = self.manifest("a")
        self.second = self.manifest("b")

    def write(self, filename, value):
        path = self.root / filename
        path.write_text(json.dumps(value))
        path.chmod(0o600)
        return path

    def manifest(self, character):
        images = {name: f"{deployment.REGISTRY}-{name}@sha256:{character * 64}" for name in deployment.IMAGES}
        return self.write(f"{character}.json", {"commit": character * 40, "images": images,
                                                "migration_sha256": deployment.migrations()})

    def run_action(self, action, manifest, expected_failure=None, apply_results=None):
        args = ["release-deploy.py", action, "--env", str(self.env), "--state", str(self.state),
                "--cloudflare-team", "example-team", "--cloudflare-audience", "a" * 64,
                "--cloudflare-credentials", str(self.tunnel), "--access-service-token", str(self.access)]
        if manifest:
            args += ["--manifest", str(manifest)]
        with patch.object(sys, "argv", args), patch.object(deployment, "render", return_value=37), \
                patch.object(deployment, "apply", side_effect=apply_results) as apply:
            if expected_failure:
                with self.assertRaisesRegex(ValueError, expected_failure):
                    deployment.main()
            else:
                deployment.main()
        return [call.args[1]["APP_IMAGE"] for call in apply.call_args_list]

    def active(self):
        return json.loads((self.state / "active.json").read_text())["commit"][0]

    def test_verified_deploy_then_verified_rollback(self):
        self.run_action("deploy", self.first)
        self.run_action("deploy", self.second)
        self.assertEqual("b", self.active())
        self.run_action("rollback", None)
        self.assertEqual("a", self.active())

    def test_failed_candidate_keeps_verified_release_and_restores_its_images(self):
        self.run_action("deploy", self.first)
        images = self.run_action("deploy", self.second, "Verified restoration",
                                 [subprocess.CalledProcessError(1, "compose"), None])
        self.assertEqual(["b", "a"], [image[-1] for image in images])
        self.assertEqual("a", self.active())
        self.assertFalse((self.state / "previous.json").exists())


if __name__ == "__main__":
    unittest.main()

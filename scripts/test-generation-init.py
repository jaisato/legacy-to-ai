#!/usr/bin/env python3
"""Generation bootstrap must reject changed manifests and unusable model output."""
import importlib.util
from pathlib import Path
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("generation", Path(__file__).resolve().parents[1] / "docker/models/generation.py")
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class GenerationInitTest(unittest.TestCase):
    def test_existing_model_and_download(self):
        tags = {"models": [{"name": module.MODEL, "digest": "sha256:" + module.DIGEST}]}
        ready = {"message": {"content": '{"ready":true}'}}
        for replies in ([tags, ready], [{"models": []}, {"status": "success"}, tags, ready]):
            with patch.object(module, "request", side_effect=replies):
                module.verify()

    def test_fail_closed(self):
        tags = {"models": [{"name": module.MODEL, "digest": module.DIGEST}]}
        for replies in ([{"models": [{"name": module.MODEL, "digest": "wrong"}]}],
                        [{"models": []}, {"status": "failed"}],
                        [{"models": []}, {"status": "success"}, {"models": []}],
                        [tags, {"message": {"content": '{"ready":false}'}}]):
            with patch.object(module, "request", side_effect=replies), self.assertRaises(RuntimeError):
                module.verify()


if __name__ == "__main__":
    unittest.main()

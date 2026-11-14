"""Model initialization contract; no network or real model downloads in CI."""
import contextlib
import io
import json
from pathlib import Path
import runpy
import unittest
from unittest.mock import patch

SCRIPT = Path(__file__).resolve().parents[1] / 'docker/models/initialize.py'
PIN = '7907646426070047a77226ac3e684fbbe8410524f7b4a74d02837e43f2146bab'


def tags(digest):
    return {'models': [{'name': 'bge-m3:567m', 'digest': digest}]}


class ModelInitializationTest(unittest.TestCase):
    def execute(self, responses):
        self.requests = []
        self.bodies = []
        def respond(request, *, timeout):
            self.requests.append((request.full_url, timeout))
            self.bodies.append(json.loads(request.data) if request.data else None)
            return io.BytesIO(json.dumps(responses.pop(0)).encode())
        with patch('urllib.request.urlopen', side_effect=respond), contextlib.redirect_stdout(io.StringIO()):
            runpy.run_path(str(SCRIPT))

    def test_existing_reviewed_model_embeds_without_pull(self):
        self.execute([tags('sha256:' + PIN), {'embeddings': [[0.0] * 1024]}])
        self.assertEqual(['/api/tags', '/api/embed'], [url.removeprefix('http://ollama:11434') for url, _ in self.requests])
        self.assertEqual({'num_ctx': 8192}, self.bodies[-1]['options'])
        self.assertIs(self.bodies[-1]['truncate'], False)
        self.assertEqual(-1, self.bodies[-1]['keep_alive'])
        self.assertEqual('Verificación del modelo local', self.bodies[-1]['input'])

    def test_first_install_checks_downloaded_digest_and_dimension(self):
        self.execute([{'models': []}, {'status': 'success'}, tags(PIN), {'embeddings': [[0.0] * 1024]}])
        self.assertEqual([15, 1800, 15, 180], [timeout for _, timeout in self.requests])
        self.assertEqual({'num_ctx': 8192}, self.bodies[-1]['options'])
        self.assertIs(self.bodies[-1]['truncate'], False)
        self.assertEqual(-1, self.bodies[-1]['keep_alive'])

    def test_mutated_tag_rejected_before_embedding(self):
        with self.assertRaisesRegex(SystemExit, 'digest differs'):
            self.execute([tags('wrong')])
        self.assertEqual(1, len(self.requests))

    def test_changed_registry_manifest_rejected_after_download(self):
        with self.assertRaisesRegex(SystemExit, 'digest differs'):
            self.execute([{'models': []}, {'status': 'success'}, tags('wrong')])

    def test_bad_dimension_rejected(self):
        with self.assertRaisesRegex(SystemExit, 'dimension mismatch'):
            self.execute([tags(PIN), {'embeddings': [[0.0] * 768]}])

    def test_failed_download_rejected(self):
        with self.assertRaisesRegex(SystemExit, 'download failed'):
            self.execute([{'models': []}, {'status': 'error'}])


if __name__ == '__main__':
    unittest.main()

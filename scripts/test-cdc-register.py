"""Exercise the real bootstrap shell/curl against isolated HTTP fixtures."""
import http.server
import json
import os
from pathlib import Path
import subprocess
import tempfile
import threading
import time
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / 'docker/cdc/register.sh'
RUNNING = {'connector': {'state': 'RUNNING'}, 'tasks': [{'id': 0, 'state': 'RUNNING'}]}


class RegistrationTest(unittest.TestCase):
    def run_fixture(self, responses, mode='register', timeout=8, put_status=200):
        requests = []
        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass
            def do_PUT(self):
                requests.append('PUT')
                self.rfile.read(int(self.headers.get('Content-Length', 0)))
                self.send_response(put_status)
                self.end_headers()
            def do_GET(self):
                requests.append('GET')
                status = responses[min(requests.count('GET') - 1, len(responses) - 1)]
                if status == 'disconnect':
                    self.close_connection = True
                    return
                body = RUNNING
                if status in ('FAILED', 'UNASSIGNED'):
                    body = {'connector': {'state': 'RUNNING'}, 'tasks': [{'id': 0, 'state': status}]}
                    status = 200
                if status == 'CONNECTOR_FAILED':
                    body = {'connector': {'state': 'FAILED'}, 'tasks': [{'id': 0, 'state': 'RUNNING'}]}
                    status = 200
                self.send_response(status)
                self.end_headers()
                self.wfile.write(json.dumps(body, separators=(',', ':')).encode())
        with http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler) as server:
            worker = threading.Thread(target=server.serve_forever, daemon=True)
            worker.start()
            try:
                with tempfile.NamedTemporaryFile(mode='w') as config:
                    config.write('{}')
                    config.flush()
                    env = dict(os.environ, CDC_CONNECT_URL=f'http://127.0.0.1:{server.server_port}',
                               CDC_CONNECTOR_CONFIG=config.name, CDC_READY_TIMEOUT_SECONDS=str(timeout))
                    started = time.monotonic()
                    result = subprocess.run(['bash', str(SCRIPT), mode], env=env,
                                            capture_output=True, text=True, timeout=timeout + 5)
                    elapsed = time.monotonic() - started
            finally:
                server.shutdown()
                worker.join()
        return result, requests, elapsed

    def test_registration_retries_transient_status(self):
        result, requests, _ = self.run_fixture([404, 503, 200])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(requests, ['PUT', 'GET', 'GET', 'GET'])

    def test_registration_retries_transport(self):
        result, requests, _ = self.run_fixture(['disconnect', 200])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(requests, ['PUT', 'GET', 'GET'])

    def test_deadline(self):
        result, requests, elapsed = self.run_fixture([503], timeout=1)
        self.assertNotEqual(result.returncode, 0)
        self.assertLess(elapsed, 2)
        self.assertEqual(requests, ['PUT', 'GET'])

    def test_fatal_status_does_not_retry(self):
        for status in (400, 401, 403, 500):
            with self.subTest(status=status):
                result, requests, _ = self.run_fixture([status, 200])
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(requests, ['PUT', 'GET'])

    def test_bad_registration_fails_without_status_poll(self):
        result, requests, _ = self.run_fixture([200], put_status=400)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(requests, ['PUT'])

    def test_check_is_read_only_and_immediate(self):
        for status in (404, 503, 'disconnect', 'FAILED', 'UNASSIGNED', 'CONNECTOR_FAILED', 200):
            with self.subTest(status=status):
                result, requests, elapsed = self.run_fixture([status, 200], mode='check')
                self.assertEqual(result.returncode == 0, status == 200)
                self.assertEqual(requests, ['GET'])
                self.assertLess(elapsed, 1)


if __name__ == '__main__':
    unittest.main()

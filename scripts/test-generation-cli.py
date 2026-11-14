#!/usr/bin/env python3
"""No-runtime regression checks for upgrade admission, resume, and explicit failure."""
import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import sys
import unittest
import urllib.error
from unittest.mock import patch
import uuid

spec = importlib.util.spec_from_file_location('generations', Path(__file__).with_name('generations.py'))
cli = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cli)
OLD = '00000000-0000-0000-0000-000000000001'
NEW = '00000000-0000-0000-0000-000000000003'


def status(active=OLD, candidate=False, work=None):
    generations = [{'id': OLD, 'template_revision': 'v1', 'lifecycle': 'active' if active == OLD else 'retired'}]
    if candidate or active == NEW:
        generations.append({'id': NEW, 'template_revision': 'v3', 'lifecycle': 'active' if active == NEW else 'building'})
    return {'control': {'active_id': active, 'gated': False, 'revision': 0}, 'generations': generations,
            'work': work or [], 'operations': []}


class UpgradeTests(unittest.TestCase):
    def invoke(self, responses, args=None):
        requests = []
        self.last_requests = requests

        def open_request(request, timeout):
            requests.append((request.method, request.full_url, json.loads(request.data) if request.data else None))
            response = responses.pop(0)
            if isinstance(response, BaseException):
                raise response
            if callable(response):
                response = response()
            return io.BytesIO(json.dumps(response).encode())

        with patch.dict(os.environ, {'INDEX_ADMIN_TOKEN': 'x' * 32}), patch.object(sys, 'argv',
                ['generations.py', 'upgrade-v3', *(args or [])]), patch.object(cli.urllib.request, 'urlopen', open_request), patch.object(cli.time, 'sleep'), contextlib.redirect_stdout(io.StringIO()) as output:
            result = cli.main()
        self.last_output = output.getvalue()
        self.assertFalse(responses)
        return result, requests

    def test_503_admission_retry_reuses_exact_id_and_body(self):
        unavailable = urllib.error.HTTPError('http://search', 503, 'busy', {}, io.BytesIO(b'{"error":"busy"}'))
        result, calls = self.invoke([status(), unavailable, {}, {'phase': 'complete', 'target_id': NEW},
            status(candidate=True), {}, {'phase': 'complete'}, status(active=NEW)])
        posts = [c for c in calls if c[0] == 'POST']
        self.assertEqual(posts[0], posts[1])
        self.assertEqual(len(posts), 3)
        self.assertIn('uncertain_or_busy', self.last_output)
        self.assertEqual(result, 0)

    def test_transport_uncertainty_reuses_exact_admission(self):
        result, calls = self.invoke([status(), urllib.error.URLError('connection reset'), {},
            {'phase': 'complete', 'target_id': NEW}, status(candidate=True), {}, {'phase': 'complete'}, status(active=NEW)])
        posts = [c for c in calls if c[0] == 'POST']
        self.assertEqual(posts[0], posts[1])
        self.assertEqual(result, 0)

    def test_zero_wait_never_retries_uncertain_admission(self):
        unavailable = urllib.error.HTTPError('http://search', 503, 'busy', {}, io.BytesIO(b'{}'))
        with self.assertRaisesRegex(SystemExit, 'admission deadline exhausted'):
            self.invoke([status(), unavailable], ['--wait-seconds', '0'])
        self.assertEqual(len(self.last_requests), 2)

    def test_retry_stops_when_positive_deadline_exhausted(self):
        unavailable = urllib.error.HTTPError('http://search', 503, 'busy', {}, io.BytesIO(b'{}'))
        with patch.object(cli.time, 'monotonic', side_effect=[0, 0, 0, 2]):
            with self.assertRaisesRegex(SystemExit, 'admission deadline exhausted'):
                self.invoke([status(), unavailable], ['--wait-seconds', '1'])
        self.assertEqual(len(self.last_requests), 2)

    def test_admission_latency_consumes_polling_deadline(self):
        clock = [0]
        def accepted_slowly():
            clock[0] = 2
            return {}
        with patch.object(cli.time, 'monotonic', side_effect=lambda: clock[0]):
            with self.assertRaisesRegex(SystemExit, 'CLI deadline exhausted'):
                self.invoke([status(), accepted_slowly], ['--wait-seconds', '1'])
        self.assertEqual(len(self.last_requests), 2)

    def test_upgrade_shares_budget_across_rebuild_and_activate(self):
        clock = [0]
        def rebuild_admitted():
            clock[0] = 2
            return {}
        def activate_admitted():
            clock[0] = 6
            return {}
        with patch.object(cli.time, 'monotonic', side_effect=lambda: clock[0]):
            with self.assertRaisesRegex(SystemExit, 'CLI deadline exhausted'):
                self.invoke([status(), rebuild_admitted, {'phase': 'complete', 'target_id': NEW},
                    status(candidate=True), activate_admitted], ['--wait-seconds', '5'])
        self.assertEqual([c[2]['kind'] for c in self.last_requests if c[0] == 'POST'], ['rebuild', 'activate'])

    def test_non503_http_failures_are_not_retried(self):
        for code in (400, 401, 403, 409, 429, 500, 502, 504):
            with self.subTest(code=code):
                error = urllib.error.HTTPError('http://search', code, 'failure', {}, io.BytesIO(b'{}'))
                with self.assertRaisesRegex(SystemExit, 'HTTP ' + str(code)):
                    self.invoke([status(), error])
                self.assertEqual(len(self.last_requests), 2)

    def test_fresh_upgrade_uses_stable_admission_and_switch_protocol(self):
        rebuild = {'phase': 'complete', 'target_id': NEW}
        activate = {'phase': 'complete', 'target_id': NEW}
        result, calls = self.invoke([status(), {}, rebuild, status(candidate=True), {}, activate, status(active=NEW)])
        posts = [r for r in calls if r[0] == 'POST']
        self.assertEqual([p[2]['kind'] for p in posts], ['rebuild', 'activate'])
        self.assertTrue(posts[0][1].endswith(str(uuid.uuid5(uuid.UUID(OLD), 'upgrade-v3-rebuild-0-1'))))
        self.assertEqual(posts[0][2]['template'], 'v3')
        self.assertEqual(result, 0)

    def test_retained_v3_uses_fresh_physical_rollback(self):
        before = status(candidate=True)
        before['generations'][1]['lifecycle'] = 'retired'
        before['control']['revision'] = 4
        result, calls = self.invoke([before, {}, {'phase': 'complete'}, status(active=NEW)])
        posts = [c for c in calls if c[0] == 'POST']
        self.assertEqual([c[2]['kind'] for c in posts], ['rollback'])
        self.assertTrue(posts[0][1].endswith(str(uuid.uuid5(uuid.UUID(NEW), 'upgrade-v3-rollback-4'))))
        self.assertEqual(result, 0)

    def test_pruned_candidate_uses_new_admission_epoch(self):
        before = status(candidate=True)
        before['generations'][1]['lifecycle'] = 'pruned'
        result, calls = self.invoke([before, {}, {'phase': 'complete', 'target_id': NEW},
            status(candidate=True), {}, {'phase': 'complete'}, status(active=NEW)])
        post = next(c for c in calls if c[0] == 'POST')
        self.assertTrue(post[1].endswith(str(uuid.uuid5(uuid.UUID(OLD), 'upgrade-v3-rebuild-0-2'))))
        self.assertEqual(result, 0)

    def test_idempotent_active_is_read_only(self):
        result, calls = self.invoke([status(active=NEW)])
        self.assertEqual(result, 0)
        self.assertEqual([c[0] for c in calls], ['GET'])

    def test_capacity_never_prunes(self):
        full = status()
        full['generations'].append({'id': NEW, 'template_revision': 'v2', 'lifecycle': 'retired'})
        with self.assertRaisesRegex(SystemExit, 'capacity full'):
            self.invoke([full])

    def test_pending_active_reports_lag_without_requiring_idle(self):
        result, calls = self.invoke([status(active=NEW, work=[{'generation_id': NEW, 'status': 'pending', 'count': 1}])])
        self.assertEqual(result, 0)
        self.assertEqual([c[0] for c in calls], ['GET'])
        self.assertIn('already_active_with_pending', self.last_output)
        self.assertIn('pending_work', self.last_output)

    def test_retained_quarantine_is_reported_without_blocking_active_v3(self):
        result, _ = self.invoke([status(active=NEW, work=[{'generation_id': OLD, 'status': 'quarantined', 'count': 1}])])
        self.assertEqual(result, 0)
        self.assertIn('rollback_limitations', self.last_output)
        self.assertIn('quarantined', self.last_output)

    def test_active_quarantine_blocks_installation_success(self):
        with self.assertRaisesRegex(SystemExit, 'quarantined'):
            self.invoke([status(active=NEW, work=[{'generation_id': NEW, 'status': 'quarantined', 'count': 1}])])

    def test_active_gate_or_recovery_never_reports_installation_success(self):
        for issue in ('gate', 'recovery'):
            with self.subTest(issue=issue):
                current = status(active=NEW)
                if issue == 'gate':
                    current['control']['gated'] = True
                else:
                    current['generations'][1]['recovery_required'] = True
                with self.assertRaisesRegex(SystemExit, 'has not converged'):
                    self.invoke([current])

    def test_pending_candidate_uses_coordinator_barrier(self):
        pending = [{'generation_id': NEW, 'status': 'pending', 'count': 1}]
        result, calls = self.invoke([status(), {}, {'phase': 'complete', 'target_id': NEW},
            status(candidate=True, work=pending), {}, {'phase': 'complete'}, status(active=NEW, work=pending)])
        self.assertEqual(result, 0)
        self.assertIn('active_with_pending', self.last_output)
        self.assertEqual([c[2]['kind'] for c in calls if c[0] == 'POST'], ['rebuild', 'activate'])

    def test_quarantined_candidate_does_not_activate(self):
        before = status(candidate=True)
        operation = str(uuid.uuid4())
        before['operations'] = [{'id': operation, 'target_id': NEW, 'kind': 'rebuild'}]
        after = status(candidate=True, work=[{'generation_id': NEW, 'status': 'quarantined', 'count': 1}])
        with self.assertRaisesRegex(SystemExit, 'quarantined'):
            self.invoke([before, {}, {'phase': 'complete'}, after])

    def test_failed_resume_stays_explicit(self):
        before = status(candidate=True)
        before['operations'] = [{'id': str(uuid.uuid4()), 'target_id': NEW, 'kind': 'rebuild'}]
        with self.assertRaisesRegex(SystemExit, 'operation is failed'):
            self.invoke([before, {}, {'phase': 'failed', 'last_error': 'capacity'}])

    def test_pending_timeout_stays_explicit(self):
        with self.assertRaisesRegex(SystemExit, 'operation is pending'):
            self.invoke([status(), {}, {'phase': 'pending'}], ['--wait-seconds', '0'])


if __name__ == '__main__':
    unittest.main()

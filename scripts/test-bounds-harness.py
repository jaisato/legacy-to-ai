#!/usr/bin/env python3
"""Read-only harness result validation; no Docker or real model calls."""
import importlib.util
from pathlib import Path
import unittest
import uuid

spec = importlib.util.spec_from_file_location('bounds', Path(__file__).with_name('test-real-bounds.py'))
bounds = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bounds)


class RollbackEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.request_id = str(uuid.uuid4())
        self.target = str(uuid.uuid4())
        self.operation = {'id': self.request_id, 'kind': 'rollback', 'target_id': self.target,
                          'phase': 'validating', 'run_id': str(uuid.uuid4())}
        self.status = {'operations': [self.operation]}

    def test_admission_only_deadline_result_resolves_exact_durable_operation(self):
        # CLI stdout may contain only admission metadata when its budget expires before a final GET.
        admission_only = {'request_id': self.request_id, 'kind': 'rollback', 'target': self.target}
        result = bounds.blocked_rollback(admission_only['request_id'], self.status, self.target)
        self.assertEqual(result['phase'], 'validating')
        self.assertEqual(result['run_id'], self.operation['run_id'])

    def test_missing_or_different_request_is_rejected(self):
        for operations in ([], [{**self.operation, 'id': str(uuid.uuid4())}]):
            with self.subTest(operations=operations), self.assertRaisesRegex(AssertionError, 'Exact rollback operation missing'):
                bounds.blocked_rollback(self.request_id, {'operations': operations}, self.target)

    def test_successful_rollback_cannot_count_as_blocked(self):
        self.operation['phase'] = 'complete'
        with self.assertRaisesRegex(AssertionError, 'did not remain blocked'):
            bounds.blocked_rollback(self.request_id, self.status, self.target)

    def test_wrong_kind_or_target_is_rejected(self):
        for change in ({'kind': 'activate'}, {'target_id': str(uuid.uuid4())}):
            with self.subTest(change=change), self.assertRaisesRegex(AssertionError, 'identity mismatch'):
                bounds.blocked_rollback(self.request_id, {'operations': [{**self.operation, **change}]}, self.target)

    def test_no_validation_run_cannot_count_as_blocked(self):
        self.operation['run_id'] = None
        with self.assertRaisesRegex(AssertionError, 'did not enter physical validation'):
            bounds.blocked_rollback(self.request_id, self.status, self.target)

    def test_failed_validation_retains_authoritative_run(self):
        self.operation['phase'] = 'failed'
        self.assertEqual(bounds.blocked_rollback(self.request_id, self.status, self.target), self.operation)


if __name__ == '__main__':
    unittest.main()

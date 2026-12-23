"""Offline tests only. No output from these fixtures is benchmark evidence."""
import copy
import json
from pathlib import Path
import tempfile
import unittest

import cross_perf as cp
from test_cross_perf import FakeCluster


class BarrierTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.out = Path(tmp.name) / 'trial.json'
        self.lab = FakeCluster()
        self.runner = cp.CrossPerfRunner(
            '/opt/private/bin/warmbranch', self.out, 6, env=self.lab.base_env(),
            exec_proc=lambda args, env, t: self.lab.exec_proc(list(args), dict(env), t),
            clock_ns=self.lab.clock_ns, sleep=self.advance,
        )
        self.vx = self.lab._handle_vx

    def advance(self, seconds):
        self.lab._clock_ns += int(seconds * 1e9)

    def intercept(self, kind, change):
        def command(args):
            rc, raw, err = self.vx(args)
            if args == [kind, 'list', '--json']:
                doc = json.loads(raw)
                change(doc)
                raw = json.dumps(doc)
            return rc, raw, err
        self.lab._handle_vx = command

    def fails_cleanly(self, reason):
        with self.assertRaises(cp.CrossPerfError) as caught:
            self.runner.run()
        self.assertEqual(caught.exception.code, reason)
        if reason in ('point_disk_shortage', 'point_residency_timeout'):
            self.assertIn(reason, str(caught.exception))
        doc = json.loads(self.out.read_text())
        self.assertFalse(doc['complete'])
        self.assertEqual(doc['incomplete_reason'], reason)
        self.assertEqual(doc['post_run']['cleanup_errors_count'], 0)
        self.assertEqual(list(self.lab.vx_machines), [self.lab.src_mid])
        self.assertFalse(self.lab.snapshots or self.lab.branches)
        self.assertNotIn('sensitive-vendor-text', self.out.read_text())
        self.assertNotIn('sensitive-vendor-text', str(caught.exception))
        with self.assertRaises(cp.VerificationError):
            cp.verify_report(doc)

    def test_delayed_both_copies_required_before_every_first_arm(self):
        checks = {}
        def change(doc):
            point, = doc['points']
            key = point['id']
            n = checks.get(key, 0)
            checks[key] = n + 1
            if n == 0:
                point['pinned'].update(on=[], waiting="workers' own disks have no room sensitive-vendor-text")
            elif n == 1:
                point['pinned']['on'] = ['worker-0']
            else:
                point['pinned']['on'].reverse()
        self.intercept('point', change)
        report = self.runner.run()
        self.assertEqual(list(checks.values()), [3] * 6)
        self.assertNotIn('sensitive-vendor-text', self.out.read_text())
        self.assertEqual(len(self.lab.created_branches), 12)
        for pair in report['pairs']:
            self.assertGreaterEqual(pair['snapshot']['replication_wait_ms'], 2000)
            self.assertEqual(pair['snapshot']['resident_workers'], list(cp.WORKERS))
            self.assertLess(pair['arms'][0]['branch_wall_ms'], 2000)
        for k, v in [('resident_workers', ['worker-0'] * 2), ('replication_wait_ms', 0),
                     ('replication_wait_ms', 120001), ('replication_wait_ms', True)]:
            bad = copy.deepcopy(report)
            bad['pairs'][0]['snapshot'][k] = v
            with self.assertRaises(cp.VerificationError):
                cp.verify_report(bad)

    def test_disk_shortfall_times_out_without_any_branch(self):
        self.intercept('point', lambda d: d['points'][0]['pinned'].update(
            on=[], waiting="workers' own disks have no room sensitive-vendor-text"))
        self.fails_cleanly('point_disk_shortage')
        self.assertEqual(len(self.lab.created_branches), 0)
        self.assertEqual(len(self.lab.created_snapshots), 1)

    def test_no_second_replica_not_even_for_same_first(self):
        self.intercept('point', lambda d: d['points'][0]['pinned'].update(on=['worker-0']))
        self.fails_cleanly('point_residency_timeout')
        self.assertEqual(len(self.lab.created_branches), 0)

    def test_late_success_is_not_a_pass(self):
        self.intercept('point', lambda d: self.advance(cp.RESIDENCY_TIMEOUT_S + 1))
        self.fails_cleanly('point_residency_timeout')

    def test_pool_space_does_not_replace_local_space(self):
        self.intercept('node', lambda d: d['members'][1].update(disk=25 << 30, poolFree=128 << 30))
        self.fails_cleanly('worker_disk_reserve')
        self.assertFalse(self.lab.created_snapshots)

    def test_worker_storage_boundaries_and_missing_counters(self):
        a = dict(name='worker-0', disk=str(cp.MIN_LOCAL_FREE_BYTES + 1), diskUsed=1, poolFree='1')
        b = dict(a, name='worker-1')
        doc = {'members': [a, {'node': {'worker': {'name': 'worker-1'}},
                               'disk': b['disk'], 'diskUsed': 1, 'poolFree': '1'}]}
        cp._check_worker_storage(doc)
        with self.assertRaises(cp.CrossPerfError):
            cp._check_worker_storage({'members': [a, {'node': {'worker': b}}]})
        for change in (dict(diskUsed=2), dict(diskUsed=None), dict(diskUsed=False),
                       dict(disk='-1'), dict(poolFree=0), dict(name='worker-0')):
            with self.subTest(change=change), self.assertRaises(cp.CrossPerfError):
                cp._check_worker_storage({'members': [a, {**b, **change}]})

    def test_no_foreign_or_ambiguous_point(self):
        pin = dict(workers=2, on=list(cp.WORKERS))
        point = dict(id='pt', of='src', ready=True, pinned=pin)
        for change in [dict(id='foreign'), {'of': 'other'}, dict(failed='failed'),
                       dict(doubtful='doubtful'), dict(ready=False), dict(pinned=None)]:
            with self.subTest(change=change), self.assertRaises(cp.CrossPerfError):
                cp._point_state([{**point, **change}], 'pt', 'src')
        for change in [dict(on=['worker-1', 'worker-1']), dict(to=['worker-1']),
                       dict(on=['other', 'worker-0']), dict(workers=True), dict(workers=3)]:
            with self.subTest(change=change), self.assertRaises(cp.CrossPerfError):
                cp._point_state([dict(point, pinned={**pin, **change})], 'pt', 'src')
        with self.assertRaises(cp.CrossPerfError):
            cp._point_state([point, point], 'pt', 'src')

    def test_no_reuse_of_prior_points(self):
        wb = self.lab._handle_wb
        def reuse(args, _env, timeout_s):
            rc, raw, err = wb(args, _env, timeout_s)
            if args[0] == 'snapshot':
                doc = json.loads(raw)
                rec = doc['snapshot']
                self.lab.snapshots[rec['name']]['point_id'] = rec['point_id'] = 'same-id'
                raw = json.dumps(doc)
            return rc, raw, err
        self.lab._handle_wb = reuse
        self.fails_cleanly('point_identity_mismatch')
        self.assertEqual(len(self.lab.created_branches), 2)


if __name__ == '__main__':
    unittest.main()

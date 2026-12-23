"""Synthetic negative controls only. No numbers here are benchmark results."""
import unittest
import tempfile
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
import write_pressure as w
from write_pressure import N, ROWS, STEPS, verify


def fixture():
    def samples(count):
        return [[count, 32*1024**2, 24*1024**2+i, 0, 0, 0] for i in range(3)]
    waves = []
    previous = 0
    for pct in STEPS:
        high = ROWS * pct // 100
        waves.append(dict(end=high, stable_transactions=N, transactions=[[1, 2, high-previous, 4, 5] for _ in range(N)],
                          branch_sums=[i*high for i in range(1, N+1)], parent_sums=[0, 0],
                          memory=samples(N+1)))
        previous = high
    return dict(scale=4, writers=N, identities=N, complete=True, primary_only_after=True,
                baseline=samples(1), idle=samples(N+1), waves=waves)


class WriteEvidence(unittest.TestCase):
    def test_complete(self):
        self.assertEqual(sum(x['rows_written'] for x in verify(fixture())), N*ROWS)

    def test_corruption(self):
        for path, value in [(['complete'], False), (['primary_only_after'], False),
                            (['waves', 1, 'stable_transactions'], 31),
                            (['identities'], 31), (['waves', 0, 'transactions', 0, 1], 4),
                            (['waves', 1, 'transactions', 3, 2], 0),
                            (['waves', 2, 'branch_sums', 1], 0),
                            (['waves', 3, 'parent_sums', 0], 10),
                            (['waves', 4, 'memory', 1, 4], 1), (['idle', 0, 0], 31),
                            (['idle', 0, 3], 1), (['baseline', 2, 2], 0)]:
            with self.subTest(path=path):
                data = fixture()
                ref = data
                for key in path[:-1]:
                    ref = ref[key]
                ref[path[-1]] = value
                with self.assertRaises(ValueError):
                    verify(data)

    def test_stale_samples(self):
        data = fixture()
        data['idle'][1] = list(data['idle'][0])
        with self.assertRaisesRegex(ValueError, 'pressure'):
            verify(data)

    def test_probe_adapter(self):
        node = dict(node={'worker': {'name': 'one', 'at': 'TEST'}},
                    memoryTotal=32*1024**3, memoryGiven=384*w.MIB, memoryPutAway=0)
        machines = [dict(id='fixture', on='one', phase='RUNNING')]
        def probe(value):
            return f'TEST\nMemTotal: {32*1024**2} kB\nMemAvailable: {value} kB\nSwapTotal: 0 kB\n'
        values = [3*1024**2+i for i in (0, 0, 1, 2)]
        flat = dict(node, name='one', at='TEST')
        del flat['node']
        calls = [machines, [dict(node, memoryGiven=0)]] + [machines, [node], machines, [flat]] * 2
        with patch.object(w, 'vx', side_effect=calls), patch.object(w.time, 'sleep'), \
                patch.object(w.sp, 'check_output', side_effect=[probe(v) for v in values]):
            self.assertEqual([r[2] for r in w.sample('alias', 'one', {'fixture'})], values[1:])
        with patch.object(w, 'vx', side_effect=[machines, [node]]), patch.object(w.time, 'sleep'), \
                patch.object(w.sp, 'check_output', return_value=probe(values[0]).replace('TEST', 'OTHER')):
            with self.assertRaisesRegex(ValueError, 'address mismatch'):
                w.sample('alias', 'one', {'fixture'})

    def test_overlap(self):
        data = fixture()
        data['waves'][0]['transactions'][0][3:] = [5, 6]
        data['waves'][0]['transactions'][0][1] = 4
        with self.assertRaisesRegex(ValueError, 'early commit'):
            verify(data)

    def test_timeout(self):
        client = w.Client.__new__(w.Client)
        client.writer = SimpleNamespace(write=len)
        client.poll = SimpleNamespace(select=lambda *args: [])
        with self.assertRaisesRegex(ValueError, 'SQL timeout'):
            client.request('SELECT 1;')

    def test_cleanup_error_keeps_report_incomplete(self):
        state = dict(sources=[dict(name='seed', machine_id='parent', proxy_port=6543)],
                     snapshots=[], branches=[], incomplete_ops=[])
        def command(args, **kw):
            if args[1] == 'status':
                return json.dumps(state)
            if args[1] == 'snapshot':
                return json.dumps(dict(snapshot=dict(postmaster_start_time='fixture')))
            if args[1] == 'branch':
                i = int(args[4].split('-')[-1])
                rec = dict(machine_id=str(i), proxy_port=7000+i, postmaster_start_time='fixture')
                return json.dumps(dict(branch=rec, writable=True, postmaster_preserved=True,
                                       branch_worker='worker', source_worker='worker', attested_machine_id=str(i)))
            if args[1] == 'rm':
                raise RuntimeError('removal failed')
            raise AssertionError('unexpected call')
        with tempfile.TemporaryDirectory() as tmp, patch.dict(w.os.environ, WARMBRANCH_DB='fixture', PGPASSWORD='fixture'), \
                patch.object(w, 'vx', return_value=[dict(id='parent', on='worker')]), \
                patch.object(w.sp, 'check_output', side_effect=command), patch.object(w, 'open_client'), \
                patch.object(w, 'wave', side_effect=lambda *args: {}), patch.object(w, 'inspect_rows'), \
                patch.object(w, 'sample', return_value=[]):
            opt = SimpleNamespace(binary='fixture', worker_ssh='alias', out=Path(tmp)/'test.json')
            with self.assertRaisesRegex(RuntimeError, 'removal failed'):
                w.run(opt)
            self.assertFalse(json.loads(opt.out.read_text())['complete'])

    def test_incomplete(self):
        for path in ('waves', 'transactions', 'memory'):
            with self.subTest(path=path):
                data = fixture()
                (data if path == 'waves' else data['waves'][0])[path].pop()
                with self.assertRaises(ValueError):
                    verify(data)


if __name__ == '__main__':
    unittest.main()
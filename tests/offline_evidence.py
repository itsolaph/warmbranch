"""Check the recorded evidence and exercise the release CLI without a cluster."""
import argparse
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]


def check_recordings():
    readme = (ROOT / 'README.md').read_text()
    for filename in ('a8157ec-pg17-scale15.json', 'live-pg17-scale15.json'):
        record = json.loads((ROOT / 'benchmarks' / filename).read_text())
        warm, cold = record['warm_branch'], record['cold_disk_branch']
        assert warm['postmaster_preserved'] and not cold['postmaster_preserved']
        assert warm['buffers_before_first_query'] == record['source_buffers'] == 28717
        assert cold['buffers_before_first_query'] == 0
        row, = (r for r in readme.splitlines() if r.startswith('| [') and filename in r)
        for metric in ['first_lookup_5k', 'second_lookup_5k']:
            cells = ' / '.join(f"{arm[metric]['execution_ms']:,.3f}" for arm in (warm, cold))
            assert cells + ' ms' in row.replace('**', '')
        assert ' / '.join(f"{arm['first_lookup_5k']['shared_read']:,}" for arm in (warm, cold)) in row
        print('Recorded pair matches README:', filename)


def check_cli(binary):
    with tempfile.TemporaryDirectory() as directory:
        db = Path(directory) / 'fixture.db'
        env = {'HOME': directory, 'NO_COLOR': '1', 'VIRTAX_API': 'invalid://offline'}

        def cli(*args, success=True):
            p = subprocess.run([binary, '--db', db, *args], env=env, capture_output=True,
                               stdin=subprocess.DEVNULL, text=True, timeout=5)
            assert (p.returncode == 0) == success, (args, p.returncode)
            assert 'private-marker' not in p.stdout + p.stderr
            return p.stdout

        for command, flag in [('series', '--rounds'), ('density', '--branches'),
                              ('branch', '--on'), ('lineage', '--once')]:
            assert flag in cli(command, '--help')
        cli('lineage', '--once', success=False)
        assert not db.exists()
        # Synthetic labels test rendering only. They are not measurements.
        journal = (ROOT / 'crates/warmbranch/src/journal.rs').read_text()
        schema = journal.split('conn.execute_batch(', 1)[1].split('"', 2)[1]
        conn = sqlite3.connect(db)
        try:
            conn.executescript(schema)
            conn.execute("INSERT INTO sources VALUES ('alpha','private-marker','n','a','b','bench','items','user','private-marker','epoch',15432,'SERVING',1)")
            conn.execute("INSERT INTO snapshots VALUES ('checkpoint','alpha','private-marker','a','b','epoch','0/1',7,1,'READY',2)")
            conn.execute("INSERT INTO branches VALUES ('twig','alpha','checkpoint','private-marker','n','c','d',15433,'PUBLISHED','epoch',7,3)")
            conn.commit()
            before = conn.execute('PRAGMA data_version').fetchone()
            output = cli('lineage', '--once')
            assert all(x in output for x in ['alpha', 'checkpoint', 'twig'])
            assert 'twig' not in cli('lineage', '--filter', 'notmatched')
            conn.execute("UPDATE branches SET state='HIBERNATED' WHERE name='twig'")
            conn.commit()
            assert 'HIBERNATED' in cli('lineage', '--filter', 'twig')
            assert before == conn.execute('PRAGMA data_version').fetchone()
        finally:
            conn.close()
        print('CLI flags, missing journal, fixture tree, filter, refresh and read-only access: PASS')


if __name__ == '__main__':
    if not __debug__:
        raise RuntimeError('Run without -O; assertions are required')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path)
    opts = parser.parse_args()
    check_recordings()
    if opts.binary:
        check_cli(os.fspath(opts.binary.resolve()))

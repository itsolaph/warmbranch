"""Run on a dedicated disposable scale-4 primary and a single idle worker.

Existing prerequisites: warmbranch serve, a private WARMBRANCH_DB, PGPASSWORD,
PSQL, vx, and a pinned SSH alias for that worker. Never write to the source.
The coordinator holds all 32 updated transactions open before allowing any
COMMIT. Timing includes client transport and barriers, not just PostgreSQL.
"""
import argparse
import concurrent.futures as cf
import contextlib
import json
import os
from pathlib import Path
import re
import selectors
import statistics
import subprocess as sp
import time

N = 32
ROWS = 400000
STEPS = (1, 10, 25, 50, 100)
MIB = 1024**2


def require(ok, msg):
    if not ok:
        raise ValueError(msg)


class Client:
    def __init__(self, cmd):
        self.p = sp.Popen(cmd, stdin=sp.PIPE, stdout=sp.PIPE, bufsize=0,
                          stderr=sp.DEVNULL, env={k: v for k, v in os.environ.items()
                                                   if k in ('PATH', 'HOME', 'PGPASSWORD', 'LANG')})
        if self.p.stdin is None or self.p.stdout is None:
            self.p.kill()
            self.p.wait()
            raise RuntimeError('client pipes unavailable')
        self.writer = self.p.stdin
        self.reader = self.p.stdout
        self.poll = selectors.DefaultSelector()
        self.poll.register(self.reader, selectors.EVENT_READ)

    def request(self, statement):
        raw = (statement + '\n').encode()
        require(self.writer.write(raw) == len(raw), 'short write')
        deadline = time.monotonic() + 150
        answer = b''
        while not answer.endswith(b'\n'):
            require(self.poll.select(max(0, deadline - time.monotonic())), 'SQL timeout')
            part = os.read(self.reader.fileno(), 256)
            require(part and len(answer) < 256, 'SQL client exited or sent excessive output')
            answer += part
        require(answer.count(b'\n') == 1, 'unexpected query output')
        return answer.decode().strip()

    def close(self):
        self.poll.close()
        self.writer.close()
        self.reader.close()
        try:
            self.p.wait(8)
        except sp.TimeoutExpired:
            self.p.kill()
            self.p.wait()


def open_client(port):
    return Client([os.environ.get('PSQL', 'psql'), '-X', '-qAtw', '-h', '127.0.0.1',
                   '-p', str(port), '-U', 'postgres', '-d', 'bench', '-v', 'ON_ERROR_STOP=1'])


def inspect_rows(client, writer, end, rows):
    result = client.request(f'''SELECT count(*), count(*) FILTER (WHERE
      abalance IS DISTINCT FROM CASE WHEN aid <= {end} THEN {writer} ELSE 0 END),
      min(aid), max(aid), sum(abalance) FROM pgbench_accounts;''')
    require(result == f'{rows}|0|1|{rows}|{writer * end}', 'unexpected account state')
    return int(result.split('|')[-1])


def wave(clients, parent, pool, low, high, rows=ROWS):
    require(len(clients) == N and 0 <= low < high <= rows, 'bad wave')
    txids = [str()] * N
    start = time.monotonic_ns()

    def prepare(item):
        rank, client = item
        t0 = time.monotonic_ns() - start
        result = client.request(f'''BEGIN; WITH delta AS (UPDATE pgbench_accounts
          SET abalance = {rank} WHERE aid > {low} AND aid <= {high}
          RETURNING abalance) SELECT count(*), sum(abalance), txid_current() FROM delta;''')
        result, xid = result.rsplit('|', 1)
        require(xid.isdigit() and result == f'{high-low}|{(high-low)*rank}', 'incorrect update')
        txids[rank - 1] = xid
        return [t0, time.monotonic_ns() - start, int(result.split('|')[0])]

    indexed = list(enumerate(clients, 1))
    traces = list(pool.map(prepare, indexed))
    # No commits have been dispatched. Check the parent while all writes are pending.
    pending_parent = inspect_rows(parent, 0, 0, rows)

    def commit(item):
        rank, client = item
        t0 = time.monotonic_ns() - start
        require(client.request('SELECT txid_current();') == txids[rank - 1], 'transaction changed')
        require(client.request("COMMIT; SELECT 'committed';") == 'committed', 'commit failed')
        traces[rank - 1].extend([t0, time.monotonic_ns() - start])

    list(pool.map(commit, indexed))
    sums = list(pool.map(lambda item: inspect_rows(item[1], item[0], high, rows), indexed))
    after = inspect_rows(parent, 0, 0, rows)
    return dict(end=high, stable_transactions=N, transactions=traces, branch_sums=sums, parent_sums=[pending_parent, after])


def vx(kind):
    response = json.loads(sp.check_output(['vx', kind, 'list', '--json'], timeout=25, stderr=sp.DEVNULL))
    if isinstance(response, list):
        return response
    return response['members' if kind == 'node' else 'machines']


def sample(alias, worker, ids):
    require(re.fullmatch(r'[a-zA-Z0-9][a-zA-Z0-9._-]+', alias), 'invalid SSH alias')
    result = []
    first_state = None
    for _ in range(24):
        time.sleep(2)
        machines = vx('machine')
        require(len(ids) == len(machines) and {m['id'] for m in machines} == ids and
                all(m['on'] == worker and m['phase'].lower() == 'running' for m in machines),
                'unexpected guest inventory or placement')
        nodes = [x for x in vx('node') if 'memoryGiven' in x]
        require(len(nodes) == 1, 'one worker required')
        state = nodes[0]
        # vx 0.1.17 flattens Learner.worker into the membership record.
        member = state['node']['worker'] if 'node' in state else state
        require(member['name'] == worker and int(state['memoryPutAway']) == 0,
                'telemetry or page-out mismatch')
        if int(state['memoryGiven']) != len(ids)*384*MIB:
            result.clear()
            first_state = None
            continue
        # No sequence number is exposed. Record whether a worker-reported counter
        # changed after reaching the expected allocation. This is not a page-out log.
        fingerprint = tuple(state.get(k) for k in ('memoryInUse', 'memoryReclaimable',
                                                   'diskUsed', 'diskUnpushed', 'diskCached'))
        if first_state is None:
            first_state = fingerprint
        data = sp.check_output(['ssh', '-oBatchMode=yes', '-oStrictHostKeyChecking=yes',
                                '-oClearAllForwardings=yes', '-oForwardAgent=no', '--', alias,
                                'hostname -I && cat /proc/meminfo'], text=True, timeout=15,
                               env={k: os.environ[k] for k in ('PATH', 'HOME')}, stderr=sp.DEVNULL)
        require(member['at'] in data.splitlines()[0].split(), 'worker address mismatch')
        mem = {k: int(v) for k, v in re.findall(r'^(MemTotal|MemAvailable|SwapTotal):\s+(\d+) kB', data, re.M)}
        require(mem['SwapTotal'] == 0 and mem['MemAvailable'] > 2*1024**2, 'memory guard')
        require(mem['MemTotal']*1024 == int(state['memoryTotal']), 'worker size mismatch')
        if any(s[2] == mem['MemAvailable'] for s in result):
            continue
        result.append([len(ids), mem['MemTotal'], mem['MemAvailable'], mem['SwapTotal'], int(state['memoryPutAway']),
                       int(first_state != fingerprint)])
        if len(result) == 3:
            return result
    raise ValueError('insufficient fresh memory samples')


def verify(report):
    require(report['complete'] is True and report['scale'] == 4 and report['writers'] == N and
            report['identities'] == N and report['primary_only_after'] is True, 'incomplete run')
    phases = report['waves']
    require(len(phases) == len(STEPS), 'missing phases')
    total = report['baseline'][0][1]

    def used(samples, guests):
        require(len(samples) == 3 and len({x[2] for x in samples}) == 3 and all(len(x) == 6 and all(type(v) is int for v in x)
                and x[0] == guests and x[1] == total > 30*1024**2 and 2*1024**2 < x[2] < total
                and x[3:5] == [0, 0] and x[5] in (0, 1) for x in samples), 'invalid pressure sample')
        return statistics.median(x[1] - x[2] for x in samples) / 1024

    base = used(report['baseline'], 1)
    idle = used(report['idle'], N + 1)
    summary = []
    previous = 0
    for pct, phase in zip(STEPS, phases):
        end = ROWS * pct // 100
        require(phase['end'] == end and phase['stable_transactions'] == N and phase['parent_sums'] == [0, 0] and
                phase['branch_sums'] == [end * i for i in range(1, N+1)], 'divergence mismatch')
        tx = phase['transactions']
        require(len(tx) == N and all(len(x) == 5 and all(type(v) is int for v in x) and
                0 <= x[0] < x[1] < x[3] < x[4] and x[2] == end - previous for x in tx), 'bad trace')
        require(max(x[1] for x in tx) < min(x[3] for x in tx), 'early commit')
        elapsed = max(x[4] for x in tx) / 1e9
        pressure = used(phase['memory'], N+1)
        summary.append(dict(percent=pct, rows_written=N*(end-previous), seconds=elapsed,
                            delta_idle_mib=pressure-idle, delta_primary_mib=pressure-base,
                            counter_change_observed=all(any(x[5] for x in group) for group in
                                                        (report['baseline'], report['idle'], phase['memory']))))
        previous = end
    return summary


def run(opt):
    require(all(os.environ.get(k) for k in ('WARMBRANCH_DB', 'PGPASSWORD')), 'missing private environment')
    require(not opt.out.exists(), 'refusing overwrite')

    def call(*args):
        raw = sp.check_output([opt.binary, *args, '--json'], timeout=420 if args[0] == 'branch' else 240,
                              stderr=sp.DEVNULL)
        return json.loads(raw) if args[0] != 'rm' else None

    def primary():
        state = call('status')
        require(len(state['sources']) == 1 and not any(state[k] for k in
                ('branches', 'snapshots', 'incomplete_ops')), 'dedicated journal required')
        return state['sources'][0]

    source = primary()
    machines = vx('machine')
    require(len(machines) == 1 and machines[0]['id'] == source['machine_id'], 'dedicated worker required')
    worker = machines[0]['on']
    ids = {source['machine_id']}
    tag = f'wp{time.time_ns()}'
    owned = []
    report: dict = dict(complete=False, scale=4, writers=N, waves=[])
    with opt.out.open('x') as f:
        try:
            snap = call('snapshot', source['name'], '--name', tag)['snapshot']
            owned.append(tag)
            report['baseline'] = sample(opt.worker_ssh, worker, ids)
            ports = [source['proxy_port']]
            for rank in range(1, N+1):
                name = tag + '-' + str(rank)
                created = call('branch', tag, '--as', name, '--on', worker)
                owned.append(name)
                branch = created['branch']
                require(created['postmaster_preserved'] and created['writable'] and
                        created['attested_machine_id'] == branch['machine_id'] not in ids and
                        created['branch_worker'] == created['source_worker'] == worker and
                        branch['postmaster_start_time'] == snap['postmaster_start_time'] and
                        branch['proxy_port'] not in ports, 'bad fork')
                ids.add(branch['machine_id'])
                ports.append(branch['proxy_port'])
            report['identities'] = len(ids)-1
            with contextlib.ExitStack() as stack:
                sessions = []
                for port in ports:
                    client = open_client(port)
                    stack.callback(client.close)
                    sessions.append(client)
                parent, clients = sessions[0], sessions[1:]
                with cf.ThreadPoolExecutor(N) as pool:
                    list(pool.map(lambda c: inspect_rows(c, 0, 0, ROWS), sessions))
                    report['idle'] = sample(opt.worker_ssh, worker, ids)
                    low = 0
                    for pct in STEPS:
                        high = ROWS * pct // 100
                        phase = wave(clients, parent, pool, low, high)
                        phase['memory'] = sample(opt.worker_ssh, worker, ids)
                        report['waves'].append(phase)
                        low = high
                        print('verified writes through', pct, '%', flush=True)
            for name in reversed(owned):
                call('rm', name)
            owned.clear()
            require(primary()['machine_id'] == source['machine_id'], 'source changed')
            report['primary_only_after'] = True
            verify(dict(report, complete=True))
            report['complete'] = True
        finally:
            json.dump(report, f, indent=2)
            # An interrupted creation may leave an intent. The dedicated owner must
            # reconcile before cleanup; never reconcile another user's journal.
            for name in reversed(owned):
                with contextlib.suppress(Exception):
                    call('rm', name)
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--verify', type=Path)
    parser.add_argument('--binary')
    parser.add_argument('--worker-ssh')
    parser.add_argument('--out', type=Path)
    args = parser.parse_args()
    if not args.verify and not (args.binary and args.worker_ssh and args.out):
        parser.error('supply --verify or --binary, --worker-ssh and --out')
    evidence = json.loads(args.verify.read_text()) if args.verify else run(args)
    print(json.dumps(verify(evidence), indent=2))
"""Exercise a dedicated pgbench source through its running WarmBranch SQL proxy.
Run on disposable data only, with no other clients or coordinators. Uses psql
(or a compatible executable in PSQL), WARMBRANCH_DB and PGPASSWORD from env.
No credentials or machine identifiers are written to the public report.
"""
import argparse
import json
import os
import select
import subprocess as sp
import time


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def cmd(*args, fault=None):
    env = dict(os.environ, RUST_LOG='error')
    env.pop('WARMBRANCH_EXIT_AFTER', None)
    if fault:
        env['WARMBRANCH_EXIT_AFTER'] = fault
    result = sp.run([opt.fault_binary if fault else opt.binary, *args, '--json'],
                    capture_output=True, env=env, timeout=420 if args[0] == 'branch' else 190, text=True)
    if fault:
        require(result.returncode == 86, f'fault did not trigger: {fault}')
    else:
        require(result.returncode == 0, f'{args[0]} failed: {result.stderr[-280:]}')
        if args[0] != 'rm':
            return json.loads(result.stdout)


def client(port):
    return [os.environ.get('PSQL', 'psql'), '-X', '-qAtw', '-h', '127.0.0.1', '-p',
            str(port), '-U', 'postgres', '-d', 'bench', '-v', 'ON_ERROR_STOP=1']


def sql(port, statement):
    return sp.check_output(client(port) + ['-c', statement], text=True, timeout=55).strip()


def release_trial(tag, port):
    owned = {tag, tag + '-copy', tag + '-fault'}
    failures = []
    try:
        state = cmd('status')
        if state['incomplete_ops']:
            require(all(op['target_name'] in owned for op in state['incomplete_ops']),
                    'unrelated pending operations, refusing global recovery')
            cmd('reconcile')
            state = cmd('status')
        for kind in ('branches', 'snapshots'):
            for item in state[kind]:
                if item['name'] in owned:
                    try:
                        cmd('rm', item['name'])
                    except Exception as exc:
                        failures.append(str(exc))
        final = cmd('status')
        require(not final['incomplete_ops'] and not final['branches'] and not final['snapshots'],
                'journal still contains trial resources')
    except Exception as exc:
        failures.append(str(exc))
    try:
        sql(port, f'DROP TABLE IF EXISTS {tag}')
    except Exception as exc:
        failures.append(str(exc))
    if failures:
        raise RuntimeError('trial cleanup failed: ' + '; '.join(failures))


def exercise():
    status = cmd('status')
    require(len(status['sources']) == 1 and not any(status[k] for k in
            ('branches', 'snapshots', 'incomplete_ops')), 'dedicated clean journal required')
    src = status['sources'][0]
    name, port = src['name'], src['proxy_port']
    tag = f't{time.time_ns()}'
    check = f"SELECT string_agg(v::text,',' ORDER BY id) FROM {tag}"
    report: dict = {}
    try:
        sql(port, f'CREATE TABLE {tag}(id int primary key, v int); INSERT INTO {tag} VALUES(1,100),(2,100)')
        # Keep the writer open across capture. Release it only after the Point exists.
        writer = sp.Popen(client(port), stdin=sp.PIPE, stdout=sp.PIPE, text=True, bufsize=1)
        try:
            if writer.stdin is None or writer.stdout is None:
                raise RuntimeError('writer unavailable')
            writer.stdin.write(f"BEGIN; UPDATE {tag} SET v=CASE id WHEN 1 THEN 70 ELSE 130 END; SELECT 'pending';\n")
            writer.stdin.flush()
            require(select.select([writer.stdout], [], [], 40)[0] and writer.stdout.readline().strip() == 'pending', 'no pending transaction')
            require(sql(port, check) == '100,100', 'dirty read before capture')
            snap = cmd('snapshot', name, '--name', tag, '--drain-ms', '250')
            writer.communicate('COMMIT;\n', timeout=35)
            require(writer.returncode == 0 and sql(port, check) == '70,130', 'parent did not commit')
        finally:
            if writer.poll() is None:
                writer.kill()
                writer.wait()
        fork = tag + '-copy'
        args = ['--on', opt.on] if opt.on else []
        b = cmd('branch', tag, '--as', fork, *args)
        require(b['postmaster_preserved'] and b['writable'] and b['attested_machine_id'] == b['branch']['machine_id'] != src['machine_id'], 'identity or readiness mismatch')
        # The after-start hook may already have detached the inherited writer.
        # Check lock release by updating both rows below, not by counting later kills.
        require(b['branch']['postmaster_start_time'] == snap['snapshot']['postmaster_start_time'], 'postmaster restarted')
        if opt.on:
            require(b['branch_worker'] == opt.on and b['source_worker'] and b['source_worker'] != opt.on, 'not a cross-worker run')
        child = b['branch']['proxy_port']
        require(sql(child, check) == '100,100', 'in-flight write leaked into fork')
        sql(child, f"SET lock_timeout='5s'; BEGIN; UPDATE {tag} SET v=0; ROLLBACK;")
        require(sql(child, check) == '100,100', 'rollback altered child')
        sql(child, f'UPDATE {tag} SET v=CASE id WHEN 1 THEN 120 ELSE 80 END')
        cmd('hibernate', fork)
        require(sql(child, check) == '120,80' and sql(port, check) == '70,130', 'divergent writes or auto-wake failed')
        report.update(cross_worker=bool(opt.on), postmaster_preserved=True, identity_verified=True,
                      initial=[100,100], parent_after_commit=[70,130], child_after_rollback=[100,100],
                      child_after_wake=[120,80], pin_wait_ms=b['pin_wait_ms'], branch_ms=b['total_ms'],
                      verify_phase_backends_terminated=b['terminated_stale_backends'])
        cmd('rm', fork)
        report['faults'] = []
        for boundary in ['POINT_CREATED', 'DISK_ALLOCATED', 'MACHINE_CREATED']:
            before = cmd('status')['cluster_machines']
            params = ['snapshot', name, '--name', tag+'-fault'] if boundary=='POINT_CREATED' else ['branch', tag, '--as', tag+'-fault', *args]
            cmd(*params, fault=boundary)
            pending = cmd('status')['incomplete_ops']
            require(len(pending)==1 and pending[0]['state']==boundary, 'expected WAL record missing')
            preview = cmd('reconcile', '--dry-run')
            first = cmd('reconcile')
            second = cmd('reconcile')
            require(preview['incomplete_ops_found']==first['incomplete_ops_found']==1 and second['incomplete_ops_found']==0, 'recovery not idempotent')
            actual = [len(first['cleaned_'+k]) for k in ('machines','points','disks')]
            want = {'POINT_CREATED':[0,1,0], 'DISK_ALLOCATED':[0,0,2], 'MACHINE_CREATED':[1,0,2]}[boundary]
            require(actual==want, 'unexpected cleanup inventory')
            after = cmd('status')
            require(before is not None and before==after['cluster_machines'] and not after['branches'] and len(after['snapshots'])==1, 'published state changed')
            require(sql(port,check)=='70,130', 'source no longer usable')
            report['faults'].append(dict(exit_after=boundary,machines=actual[0],points=actual[1],disks=actual[2],pending_after_second_reconcile=0))
        cmd('rm',tag)
        return report
    finally:
        release_trial(tag, port)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', default='warmbranch')
    parser.add_argument('--fault-binary', required=True)
    parser.add_argument('--on', help='Require this target to differ from the running source worker')
    opt=parser.parse_args()
    print(json.dumps(exercise(), indent=2))
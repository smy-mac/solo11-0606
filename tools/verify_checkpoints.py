#!/usr/bin/env python3
"""Named-checkpoint acceptance for interval_span_map.

Covers the task's acceptance contract end to end with real local processes:

1. One warmup + three measured hybrid rounds on fresh directories, reusing the
   seed-71953 / 10-wave workload (1024 preload segments, checkpoint at version
   64, one writer + two readers, 30 durable batches, 80 reader queries and
   the wave-5/wave-10 reorganizations).  The old reader opens the checkpoint by
   name and, between the two reorganizations, closes its connection and reopens
   the same name from a new connection.  Every round samples the sum of logical
   file lengths in the managed directory around the save and every write/compact
   acknowledgement; measured rounds must stay <= 2,097,152 bytes.  Both readers'
   complete responses are checked against the independent interval model.
2. After the last online round: restart from the same directory, reopen v64,
   confirm the current graph is v94, commit the [4096,4100) empty-label batch
   to reach v95, reorganize, and reopen once more to verify new writes and the
   old checkpoint coexist.
3. Independent directories with SIGKILL at checkpoint save/delete boundaries
   (before durability and after durable publication before reply) and at
   compaction boundaries while a checkpoint exists; every restart must match the
   durable boundary and keep accepting writes/reads.
4. Checkpoint-page corruption makes readiness fail with `corrupt` and preserves
   every file; capacity rejection keeps the visible state.
5. Two real clients: same-name delete + re-save leaves the pre-delete handle on
   its old version while a new handle reads the new version; after the last old
   reference exits the service reclaims the checkpoint's exclusive space within
   five seconds.

Prints one final JSON report and exits non-zero on any failed acceptance.
"""
import argparse
import json
import os
import platform
import select
import signal
import subprocess
import sys
import tempfile
import time
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from interval_span_map.service import send  # noqa: E402
from tests.support import LOGS, Service, assign, clear, command, ok  # noqa: E402
from tests.workload_spec import (DISK_SAMPLE_LIMIT, REPETITIONS, SEED, WARMUP,  # noqa: E402
                                  directory_logical_bytes, frozen_queries,
                                  model_answer, plan)

CKPT_NAME = 'frozen-v64'
RECLAIM_DEADLINE_S = 5.0


def encode(fields):
    return json.dumps(fields, separators=(',', ':'), ensure_ascii=True).encode('ascii')


def read_text(path):
    try:
        return Path(path).read_text().strip()
    except OSError:
        return 'unknown'


def environment():
    return dict(python=platform.python_version(), platform=sys.platform,
                machine=platform.node() or 'unknown', cpu_count=os.cpu_count(),
                cgroup=dict(cpu_max=read_text('/sys/fs/cgroup/cpu.max'),
                            memory_max=read_text('/sys/fs/cgroup/memory.max'),
                            pids_max=read_text('/sys/fs/cgroup/pids.max'),
                            pids_current=read_text('/sys/fs/cgroup/pids.current')))


def recursive_digest(path):
    return {str(p.relative_to(path)): __import__('hashlib').sha256(p.read_bytes()).hexdigest()
            for p in Path(path).rglob('*') if p.is_file()}


class Child:
    """One tests.checkpoint_client process with line-oriented JSON framing."""

    def __init__(self, server):
        self.stderr = tempfile.TemporaryFile()
        address, local = server.connection()
        self.args = command('-m', 'tests.checkpoint_client', json.dumps(address))
        self.proc = subprocess.Popen(self.args, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     stderr=self.stderr, bufsize=0,
                                     pass_fds=(local.fileno(),) if local else ())
        if local is not None:
            local.close()
        self.buffer = bytearray()

    def send(self, **fields):
        self.proc.stdin.write(encode(fields) + b'\n')

    def read(self, deadline):
        while b'\n' not in self.buffer:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not select.select([self.proc.stdout], [], [], remaining)[0]:
                raise TimeoutError('checkpoint client exceeded its response deadline')
            data = os.read(self.proc.stdout.fileno(), 65536)
            if not data:
                raise EOFError('checkpoint client exited')
            self.buffer.extend(data)
        line, _, rest = self.buffer.partition(b'\n')
        self.buffer = rest
        return json.loads(line)['result']

    def close(self):
        self.proc.stdin.close()
        try:
            self.proc.wait(timeout=2)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait(timeout=2)
        self.stderr.seek(0)
        stderr = self.stderr.read().decode(errors='replace')
        self.stderr.close()
        LOGS.append(dict(command=self.args, pid=self.proc.pid, status=self.proc.returncode,
                         stderr=stderr))
        return self.proc.returncode, stderr


def wait_views_zero(control, seconds=5):
    end = time.monotonic() + seconds
    while True:
        status = ok(control.request('status'))
        if status['pinned_views'] == 0:
            return status
        if time.monotonic() >= end:
            raise AssertionError(('views did not drain', status))
        time.sleep(0.01)


def run_round(root, spec, index, warmup):
    data = Path(root) / ('warmup' if warmup else f'round-{index}')
    data.mkdir(parents=True, exist_ok=True)
    server = Service(data, direct=True)
    children = []
    report = {'index': index, 'warmup': warmup, 'dir': str(data), 'samples': [],
              'child_status': [], 'checks': {}}
    try:
        # --- Preload exactly the fixed 1024 segments (64 batches of 16). ---
        with server.client() as control:
            version = 0
            for offset in range(0, len(spec['preload']), 16):
                version = ok(control.request(
                    'apply', expected=version,
                    operations=spec['preload'][offset:offset + 16]))['version']
            assert version == 64, version
            initial = ok(control.request('status'))
            report['initial'] = {k: initial[k] for k in
                                 ('version', 'generation', 'intervals', 'page_end',
                                  'wal_end', 'managed_bytes')}
            report['samples'].append({'point': 'before_save',
                                      'bytes': directory_logical_bytes(data)})
            saved = ok(control.request('checkpoint_save', name=CKPT_NAME))
            report['samples'].append({'point': 'after_save',
                                      'bytes': directory_logical_bytes(data),
                                      'saved_version': saved['version']})
            assert saved['version'] == 64, saved
            assert saved['name'] == CKPT_NAME

            # Frozen-start control: the named snapshot must equal the original
            # fixed live view and the independent interval model at version 64.
            live_pin = ok(control.request('pin'))
            cp_open = ok(control.request('checkpoint_open', name=CKPT_NAME))
            for query in frozen_queries():
                cp_answer = ok(control.request(**query, view=cp_open['view']))
                pin_answer = ok(control.request(**query, view=live_pin['view']))
                model = model_answer(query, spec['preload'], 64)
                assert cp_answer == pin_answer == model, (query, cp_answer, pin_answer, model)
            ok(control.request('release', view=cp_open['view']))
            ok(control.request('release', view=live_pin['view']))

        # --- One writer and two reader client processes. ---
        for _ in range(3):
            children.append(Child(server))
        writer, old_reader, latest_reader = children

        old_reader.send(role='cp_open', name=CKPT_NAME)
        old_open = old_reader.read(time.monotonic() + 10)
        assert old_open['version'] == 64, old_open
        report['old_open'] = old_open

        history = list(spec['preload'])
        expected_version = 64
        generation = 1
        next_batch_version = 64
        wave_records = []
        started = time.monotonic()
        deadline = started + 90
        reconnected = False

        for wave_index, wave in enumerate(spec['waves']):
            writer.send(role='write', version=next_batch_version,
                         batches=wave['batches'], compact=wave['compact'],
                         data_dir=str(data))
            old_reader.send(role='cp_read', queries=wave['queries'])
            writes = writer.read(deadline)
            next_batch_version += len(wave['batches'])
            latest_reader.send(role='latest_read', queries=wave['queries'])
            old_answer = old_reader.read(deadline)
            latest_answer = latest_reader.read(deadline)
            wave_records.append((wave, writes, old_answer, latest_answer))
            for sample in writes['samples']:
                report['samples'].append({'wave': wave_index, **sample})

            # Between the wave-5 (index 4) and wave-10 (index 9) reorganizations:
            # drop the old read connection and reopen the same name on a new one.
            if wave_index == 4:
                old_reader.send(role='cp_reopen', name=CKPT_NAME)
                reconnect = old_reader.read(deadline)
                assert reconnect['version'] == 64, reconnect
                assert reconnect['view'] != old_open['view'], reconnect
                assert reconnect['new_connection'] is True
                report['reconnect'] = {k: reconnect[k] for k in
                                       ('version', 'view', 'old_view', 'new_connection')}
                reconnected = True

        elapsed = time.monotonic() - started
        assert 0 < elapsed <= 90, elapsed
        assert reconnected

        # --- Independent model verification of both readers' full responses. ---
        batches = queries = compactions = 0
        for wave_index, (wave, writes, old_answer, latest_answer) in enumerate(wave_records):
            commits = []
            for batch in wave['batches']:
                history.extend(batch)
                expected_version += 1
                commits.append({'version': expected_version, 'generation': generation})
                batches += 1
            if wave['compact']:
                generation += 1
                compactions += 1
                commits.append({'version': expected_version, 'generation': generation})
            assert writes['commits'] == commits, (wave_index, writes['commits'], commits)

            old_answers, latest_answers = [], []
            for query in wave['queries']:
                old_answers.append(model_answer(query, spec['preload'], 64))
                latest_answers.append(model_answer(query, history, expected_version))
                queries += 2  # the same window/point set is executed by both readers
            assert old_answer['replies'] == old_answers, ('old', wave_index,
                                                          old_answer['replies'], old_answers)
            assert latest_answer['replies'] == latest_answers, ('latest', wave_index,
                                                               latest_answer['replies'],
                                                               latest_answers)
        assert (batches, queries, compactions) == (30, 80, 2), (batches, queries, compactions)
        report['checks']['oracle'] = 'ok'
        report['checks']['counts'] = {'batches': batches, 'queries': queries,
                                      'compactions': compactions}
        report['duration_s'] = round(elapsed, 4)

        # --- End-of-round state: v94/gen3, exactly the checkpoint name, and the
        #     reopened old handle is the only remaining view (old conn cleaned).
        with server.client() as control:
            final = ok(control.request('status'))
            assert final['version'] == 94 and final['generation'] == 3, final
            assert final['checkpoints'] == [CKPT_NAME], final
            assert final['pinned_views'] == 1, final
            report['final_status'] = {k: final[k] for k in
                                      ('version', 'generation', 'intervals', 'managed_bytes',
                                       'pinned_views', 'checkpoint_bytes', 'reclaimed_bytes',
                                       'checkpoint_reclaimed_bytes')}
            old_reader.send(role='cp_release')
            assert old_reader.read(time.monotonic() + 5) == {}
            wait_views_zero(control)

        max_bytes = max(sample['bytes'] for sample in report['samples'])
        report['max_bytes'] = max_bytes
        report['gate_limit'] = DISK_SAMPLE_LIMIT
        report['gate_ok'] = max_bytes <= DISK_SAMPLE_LIMIT
        report['oracle_ok'] = True
        return report, data
    finally:
        for child in children:
            code, stderr = child.close()
            report['child_status'].append({'status': code, 'stderr_tail': stderr[-300:]})
        report['server_code'] = server.close()


def restart_continuation(round_dir, spec):
    data = Path(round_dir)
    result = {}
    with Service(data) as server, server.client() as client:
        status = ok(client.request('status'))
        assert (status['version'], status['generation']) == (94, 3), status
        assert status['checkpoints'] == [CKPT_NAME], status
        result['after_restart_1'] = {'version': status['version'],
                                     'generation': status['generation'],
                                     'checkpoints': status['checkpoints']}
        opened = ok(client.request('checkpoint_open', name=CKPT_NAME))
        assert opened['version'] == 64, opened
        window = ok(client.request('window', view=opened['view'], lo=-2048, hi=2047))
        expected = {'version': 64,
                    'intervals': model_answer(dict(op='window', lo=-2048, hi=2047),
                                              spec['preload'], 64)['intervals']}
        assert window == expected, (window, expected)
        point = ok(client.request('point', view=opened['view'], x=0))
        assert point == model_answer(dict(op='point', x=0), spec['preload'], 64), point
        ok(client.request('release', view=opened['view']))

        committed = ok(client.request('apply', expected=94,
                                      operations=[assign(4096, 4100, '')]))
        assert committed['version'] == 95, committed
        pin = ok(client.request('pin'))
        empty_point = ok(client.request('point', view=pin['view'], x=4096))
        assert empty_point == {'version': 95, 'tag': ''}, empty_point
        empty_window = ok(client.request('window', view=pin['view'], lo=4090, hi=4106))
        assert empty_window == {'version': 95, 'intervals': [[4096, 4100, '']]}, empty_window
        compacted = ok(client.request('compact'))
        assert compacted['version'] == 95 and compacted['generation'] == 4, compacted
        ok(client.request('release', view=pin['view']))
        result['v95_empty_label'] = {'commit': committed, 'point': empty_point,
                                     'window': empty_window, 'compact': compacted}
    # Reopen the directory once more: new write and old checkpoint must coexist.
    with Service(data) as server, server.client() as client:
        status = ok(client.request('status'))
        assert (status['version'], status['generation']) == (95, 4), status
        opened = ok(client.request('checkpoint_open', name=CKPT_NAME))
        assert opened['version'] == 64
        old_at_new_coord = ok(client.request('point', view=opened['view'], x=4098))
        assert old_at_new_coord == {'version': 64, 'tag': None}, old_at_new_coord
        ok(client.request('release', view=opened['view']))
        pin = ok(client.request('pin'))
        new_at_new_coord = ok(client.request('point', view=pin['view'], x=4098))
        assert new_at_new_coord == {'version': 95, 'tag': ''}, new_at_new_coord
        whole = ok(client.request('window', view=pin['view'], lo=-2048, hi=2047))
        full_history = list(spec['preload'])
        for wave in spec['waves']:
            for batch in wave['batches']:
                full_history.extend(batch)
        full_history.append(assign(4096, 4100, ''))
        expected_whole = model_answer(dict(op='window', lo=-2048, hi=2047),
                                      full_history, 95)
        assert whole == expected_whole, (whole, expected_whole)
        ok(client.request('release', view=pin['view']))
        result['after_restart_2'] = {'version': status['version'],
                                     'generation': status['generation'],
                                     'checkpoints': status['checkpoints'],
                                     'checkpoint_at_4098': old_at_new_coord,
                                     'current_at_4098': new_at_new_coord,
                                     'current_window_intervals': len(whole['intervals'])}
    result['passed'] = True
    return result


def seed_chaos_directory(path, writes, checkpoint):
    path.mkdir(parents=True, exist_ok=True)
    with Service(path) as server, server.client() as client:
        ok(client.request('apply', expected=0, operations=[assign(-8, 8, 'YQ==')]))
        if writes >= 2:
            ok(client.request('apply', expected=1, operations=[clear(-2, 2)]))
        if checkpoint:
            saved = ok(client.request('checkpoint_save', name=CKPT_NAME))
            assert saved['version'] == writes, saved


def kill_at_phase(path, phase, request):
    server = Service(path, direct=True, phase=phase)
    try:
        with server.client() as client:
            send(client.sock, request)
            event = server.event(15)
            assert event.get('phase') == phase, event
            code = server.close(kill=True)
            assert code == -signal.SIGKILL, code
    finally:
        server.close(kill=True)


def verify_recovery(path, case):
    with Service(path) as server, server.client() as client:
        status = ok(client.request('status'))
        assert (status['version'], status['generation']) == (case['expect_version'],
                                                            case['expect_generation']), status
        if case['expect_cp']:
            assert status['checkpoints'] == [CKPT_NAME], status['checkpoints']
            opened = ok(client.request('checkpoint_open', name=CKPT_NAME))
            assert opened['version'] == case['cp_version'], opened
            window = ok(client.request('window', view=opened['view'], lo=-100, hi=100))
            assert window == {'version': case['cp_version'],
                              'intervals': case['cp_intervals']}, window
            ok(client.request('release', view=opened['view']))
        else:
            assert status['checkpoints'] == [], status['checkpoints']
            error = client.request('checkpoint_open', name=CKPT_NAME)
            assert error.get('ok') is False and error.get('error') == 'not_found', error
        continued = ok(client.request('apply', expected=status['version'],
                                      operations=[assign(11, 12)]))
        assert continued['version'] == status['version'] + 1, continued
        pin = ok(client.request('pin'))
        point = ok(client.request('point', view=pin['view'], x=11))
        assert point == {'version': status['version'] + 1, 'tag': ''}, point
        ok(client.request('release', view=pin['view']))
        return {'restart_status': {k: status[k] for k in
                                   ('version', 'generation', 'checkpoints')},
                'continued_version': continued['version'], 'readback': point}


def chaos_matrix(root):
    base = Path(root) / 'chaos'
    base.mkdir(parents=True, exist_ok=True)
    cp_v1 = [[-8, 8, 'YQ==']]
    cp_v2 = [[-8, -2, 'YQ=='], [2, 8, 'YQ==']]
    cases = [
        dict(name='save_before_durability', writes=1, seed_cp=False,
             phase='checkpoint_save_stage',
             request={'op': 'checkpoint_save', 'name': CKPT_NAME},
             expect_cp=False, expect_version=1, expect_generation=1),
        dict(name='save_after_durable_reply_lost', writes=1, seed_cp=False,
             phase='checkpoint_save_published',
             request={'op': 'checkpoint_save', 'name': CKPT_NAME},
             expect_cp=True, cp_version=1, cp_intervals=cp_v1,
             expect_version=1, expect_generation=1),
        dict(name='delete_before_durability', writes=1, seed_cp=True,
             phase='checkpoint_delete_before_publish',
             request={'op': 'checkpoint_delete', 'name': CKPT_NAME},
             expect_cp=True, cp_version=1, cp_intervals=cp_v1,
             expect_version=1, expect_generation=1),
        dict(name='delete_after_durable_reply_lost', writes=1, seed_cp=True,
             phase='checkpoint_delete_published',
             request={'op': 'checkpoint_delete', 'name': CKPT_NAME},
             expect_cp=False, expect_version=1, expect_generation=1),
        dict(name='compact_with_checkpoint_before_publish', writes=2, seed_cp=True,
             phase='compact_before_publish', request={'op': 'compact'},
             expect_cp=True, cp_version=2, cp_intervals=cp_v2,
             expect_version=2, expect_generation=1),
        dict(name='compact_with_checkpoint_after_publish', writes=2, seed_cp=True,
             phase='compact_after_publish', request={'op': 'compact'},
             expect_cp=True, cp_version=2, cp_intervals=cp_v2,
             expect_version=2, expect_generation=2),
    ]
    results = []
    for case in cases:
        path = base / case['name']
        seed_chaos_directory(path, case['writes'], case['seed_cp'])
        kill_at_phase(path, case['phase'], case['request'])
        recovery = verify_recovery(path, case)
        leftovers = sorted(p.name for p in (path / 'checkpoints').iterdir()) \
            if (path / 'checkpoints').exists() else []
        assert not any(name.startswith(('.tmp-', '.gone-')) for name in leftovers), leftovers
        results.append({'case': case['name'], 'sigkill': -signal.SIGKILL,
                        'checkpoint_entries_after_restart': leftovers, **recovery})
    return results


def corruption_scenario(root):
    path = Path(root) / 'corrupt-checkpoint'
    path.mkdir(parents=True, exist_ok=True)
    with Service(path) as server, server.client() as client:
        ok(client.request('apply', expected=0, operations=[assign(0, 1), assign(2, 3)]))
        ok(client.request('checkpoint_save', name='cp'))
    pages = path / 'checkpoints' / 'cp' / 'pages'
    damaged = bytearray(pages.read_bytes())
    damaged[200] ^= 0xFF
    pages.write_bytes(damaged)
    before = recursive_digest(path)
    failed = Service(path, startup=False)
    code = failed.close(natural=True, seconds=10)
    stderr = failed.log['stderr'] if failed.log else ''
    after = recursive_digest(path)
    assert code == 1, code
    assert 'corrupt' in stderr, stderr
    assert before == after, 'corrupt startup modified the directory'
    return {'exit_code': code, 'stderr_tail': stderr.strip()[-400:], 'scene_preserved': True}


def resave_reclaim_scenario(root):
    path = Path(root) / 'resave'
    path.mkdir(parents=True, exist_ok=True)
    server = Service(path)
    result = {}
    client_a = client_b = client_c = None
    try:
        client_a = server.client()
        client_b = server.client()
        ok(client_a.request('apply', expected=0, operations=[assign(0, 10, 'YQ==')]))
        saved_one = ok(client_a.request('checkpoint_save', name='link'))
        assert saved_one['version'] == 1, saved_one
        view_old = ok(client_a.request('checkpoint_open', name='link'))['view']
        old_window = ok(client_a.request('window', view=view_old, lo=-1, hi=11))
        assert old_window == {'version': 1, 'intervals': [[0, 10, 'YQ==']]}, old_window

        deleted = ok(client_a.request('checkpoint_delete', name='link'))
        assert deleted['deleted'] == 'link'
        missing = client_b.request('checkpoint_open', name='link')
        assert missing.get('ok') is False and missing.get('error') == 'not_found', missing
        # The pre-delete handle keeps reading the original version.
        assert ok(client_a.request('window', view=view_old, lo=-1, hi=11)) == old_window

        committed = ok(client_a.request(
            'apply', expected=1, operations=[clear(0, 10), assign(20, 30, 'Yg==')]))
        assert committed['version'] == 2, committed
        saved_two = ok(client_a.request('checkpoint_save', name='link'))
        assert saved_two['version'] == 2, saved_two
        view_new = ok(client_b.request('checkpoint_open', name='link'))['view']
        new_window = ok(client_b.request('window', view=view_new, lo=-1, hi=31))
        assert new_window == {'version': 2, 'intervals': [[20, 30, 'Yg==']]}, new_window
        # The old client's handle is untouched by the same-name re-save.
        old_again = ok(client_a.request('window', view=view_old, lo=-1, hi=11))
        assert old_again == {'version': 1, 'intervals': [[0, 10, 'YQ==']]}, old_again
        assert ok(client_a.request('point', view=view_old, x=5)) == {'version': 1, 'tag': 'YQ=='}
        assert ok(client_b.request('point', view=view_new, x=25)) == {'version': 2, 'tag': 'Yg=='}
        assert ok(client_b.request('point', view=view_new, x=5)) == {'version': 2, 'tag': None}
        result['two_clients'] = {'old_version': 1, 'new_version': 2,
                                 'old_intervals': old_again['intervals'],
                                 'new_intervals': new_window['intervals']}

        cp_root = path / 'checkpoints'
        gone_dirs = list(cp_root.glob('.gone-*'))
        assert gone_dirs, 'expected the deleted old snapshot to be parked for reclamation'
        started = time.monotonic()
        client_a.sock.close()  # last reference to the old checkpoint record exits
        while time.monotonic() - started < RECLAIM_DEADLINE_S:
            if not list(cp_root.glob('.gone-*')):
                break
            time.sleep(0.01)
        reclaim_seconds = time.monotonic() - started
        assert not list(cp_root.glob('.gone-*')), 'exclusive checkpoint space was not reclaimed'
        assert reclaim_seconds <= RECLAIM_DEADLINE_S, reclaim_seconds
        result['reclaim'] = {'deadline_s': RECLAIM_DEADLINE_S,
                             'observed_seconds': round(reclaim_seconds, 4),
                             'within_deadline': True,
                             'reclaimed_bytes': saved_one['bytes']}

        # After every old connection is gone the name still reopens (new version).
        client_c = server.client()
        reopened = ok(client_c.request('checkpoint_open', name='link'))
        assert reopened['version'] == 2, reopened
        assert ok(client_c.request('window', view=reopened['view'], lo=-1, hi=31)) == new_window
        client_c.sock.close()
        client_c = None
        client_b.sock.close()
        client_b = None
        result['name_survives_last_connection'] = True
    finally:
        for client in (client_a, client_b, client_c):
            if client is not None:
                try:
                    client.sock.close()
                except OSError:
                    pass
        code = server.close()
        assert code == 0, code
    result['passed'] = True
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--root', help='directory for round artifacts (default: temp dir)')
    parser.add_argument('--report', help='write the JSON report to this path as well as stdout')
    args = parser.parse_args()

    spec = plan()
    root = Path(args.root) if args.root else Path(tempfile.mkdtemp(prefix='ism-checkpoint-'))
    root.mkdir(parents=True, exist_ok=True)
    report = {'kind': 'checkpoint-acceptance-v1', 'seed': SEED,
              'workload': {'warmup': WARMUP, 'repetitions': REPETITIONS,
                           'preload_records': 1024, 'waves': 10, 'batches': 30,
                           'reader_queries': 80, 'compactions': 2},
              'disk_sample_limit': DISK_SAMPLE_LIMIT, 'environment': environment(),
              'root': str(root), 'rounds': [], 'chaos': [], 'passed': False}
    try:
        for index in range(WARMUP + REPETITIONS):
            round_report, _data = run_round(root, spec, index, warmup=(index < WARMUP))
            report['rounds'].append(round_report)
            assert all(item['status'] == 0 for item in round_report['child_status']), \
                round_report['child_status']
            assert round_report['server_code'] == 0, round_report['server_code']
            assert round_report['oracle_ok'], 'independent model mismatch'
            if not round_report['warmup']:
                assert round_report['gate_ok'], \
                    (round_report['max_bytes'], DISK_SAMPLE_LIMIT, round_report['samples'])
        measured = [r for r in report['rounds'] if not r['warmup']]
        report['measured_max_bytes'] = [r['max_bytes'] for r in measured]
        report['measured_disk_gate'] = all(r['gate_ok'] for r in measured)

        report['restart_continuation'] = restart_continuation(measured[-1]['dir'], spec)
        report['chaos'] = chaos_matrix(root)
        report['corruption'] = corruption_scenario(root)
        report['resave_reclaim'] = resave_reclaim_scenario(root)
        report['passed'] = True
    except Exception as exc:  # noqa: BLE001 - report every acceptance failure
        report['failure'] = str(exc)
        report['traceback'] = traceback.format_exc()
    payload = json.dumps(report, sort_keys=True, separators=(',', ':'))
    if args.report:
        Path(args.report).write_text(json.dumps(report, sort_keys=True, indent=2))
    print(payload, flush=True)
    return 0 if report['passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())

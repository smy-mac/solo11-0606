"""One measured round of the scope-protection acceptance.

Modes:
  freeze   - the original ten-wave hybrid workload against the SOURCE tree
             (which is the pristine git HEAD extracted by verify_scoped).
  modified - the required new workload: wave first batches use scoped_apply
             with base 64 and the batch window as guard; waves 2..10 are
             preceded by the nine base-64 probes on the wave-1 window trying
             to clear [4096,4100); old reader stays pinned at version 64;
             the current reader runs the 80 queries at the live version.
  oldfmt   - open a directory produced by the frozen service with the current
             code and check direct opening plus the open-time base rule.

Disk samples are the sum of logical st_size of every regular file in the
data directory at: after preload, after each wave (once replies are in and
unreferenced generations are reclaimed), and after the old view release
drives pending bytes to zero.  The orchestrator compares per-round maxima.
"""
import argparse
import json
import os
import select
import subprocess
import sys
import tempfile
import time
import traceback
from pathlib import Path


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def plan():
    """Exact frozen hybrid plan: 1024 preload intervals, seed 71953, 10 waves."""
    import random
    tags = ('YQ==', 'Yg==')
    preload = [assign(4 * j, 4 * j + 2, tags[j % 2]) for j in range(-512, 512)]
    rng = random.Random(71953)
    waves = []
    for wave in range(10):
        j = -512 + wave * 3 * 32
        a = j * 4
        r = rng.randrange(8)
        lo, hi = a + 32 + r, a + 48 + r
        waves.append({'batches': [[assign(a, a + 126, tags[j % 2])], [clear(lo, hi)],
                                  [assign(lo, hi, tags[j % 2]), assign(a + 112, a + 120, tags[1 - j % 2])]],
                      'compact': wave in (4, 9),
                      'queries': [dict(op='point', x=lo), dict(op='point', x=a + 116),
                                  dict(op='window', lo=a - 6, hi=a + 134),
                                  dict(op='window', lo=a - 100, hi=a + 226)]})
    return {'preload': preload, 'waves': waves,
            'barriers': ['preload', 'pin_old', ['writer', 'old_reader'], 'latest_reader', 'release_old']}


def assign(lo, hi, tag=''):
    return dict(op='assign', lo=lo, hi=hi, tag=tag)


def clear(lo, hi):
    return dict(op='clear', lo=lo, hi=hi)


def dir_logical_bytes(directory):
    total = 0
    names = []
    with os.scandir(directory) as listing:
        for entry in listing:
            try:
                st = entry.stat(follow_symlinks=False)
            except FileNotFoundError:
                continue
            if entry.is_file(follow_symlinks=False):
                total += st.st_size
                names.append((entry.name, st.st_size))
    return total, sorted(names)


class ClientProc:
    """Driver-side wrapper around ``python -m tests.load_client``."""

    def __init__(self, server, source):
        from tests.support import command
        self.stderr = tempfile.TemporaryFile()
        address, local = server.connection()
        args = command('-m', 'tests.load_client', json.dumps(address))
        self.proc = subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     stderr=self.stderr, bufsize=0,
                                     cwd=str(source),
                                     pass_fds=(local.fileno(),) if local else ())
        if local is not None:
            local.close()
        self.buffer = bytearray()
        self.log = None

    def send(self, **fields):
        self.proc.stdin.write(encode(fields) + b'\n')

    def read(self, deadline):
        while b'\n' not in self.buffer:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not select.select([self.proc.stdout], [], [], remaining)[0]:
                raise TimeoutError('load client did not reply before deadline')
            data = os.read(self.proc.stdout.fileno(), 65536)
            if not data:
                raise EOFError('load client exited')
            self.buffer.extend(data)
        line, _, rest = self.buffer.partition(b'\n')
        self.buffer = rest
        return json.loads(line)['result']

    def close(self):
        try:
            self.proc.stdin.close()
        except OSError:
            pass
        try:
            self.proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait(timeout=3)
        self.stderr.seek(0)
        stderr = self.stderr.read().decode(errors='replace')
        self.stderr.close()
        self.log = dict(pid=self.proc.pid, status=self.proc.returncode, stderr=stderr[-4000:])
        return self.log


def settle_samples(control, data, label, samples, *, seconds=2.0):
    """Wait until the service's maintenance collect quiesces unreferenced gens."""
    end = time.monotonic() + seconds
    last = None
    stable_since = None
    status = None
    while time.monotonic() < end:
        status = control.request('status')
        key = (status['pending_bytes'], status['managed_bytes'])
        now = time.monotonic()
        if key == last:
            if stable_since is None:
                stable_since = now
            elif now - stable_since >= 0.12:
                break
        else:
            stable_since = None
            last = key
        time.sleep(.02)
    total, files = dir_logical_bytes(data)
    samples.append({'at': label, 'bytes': total, 'pending_bytes': status['pending_bytes'],
                    'managed_bytes': status['managed_bytes'], 'files': files})
    return total


def run_round(mode, source, data, round_index, warmup, result_path):
    source = Path(source).resolve()
    sys.path.insert(0, str(source))
    os.chdir(source)
    from tests.support import Service, ok, expected_point, expected_window
    spec = plan()
    checks = []

    def check(name, condition, detail=''):
        checks.append({'name': name, 'passed': bool(condition), 'detail': detail})
        if not condition:
            raise AssertionError(f'{name}: {detail}')

    data = Path(data)
    data.mkdir(parents=True, exist_ok=True)
    samples = []
    client_logs = []
    server = Service(str(data), direct=True)
    clients = []
    started = time.monotonic_ns()
    try:
        with server.client() as control:
            # ---- Preset: 64 batches of 16 -> version 64, 1024 intervals. ----
            version = 0
            preload = spec['preload']
            for offset in range(0, len(preload), 16):
                version = ok(control.request('apply', expected=version,
                                             operations=preload[offset:offset + 16]))['version']
            initial = ok(control.request('status'))
            check('preload_version_64', version == 64, version)
            check('preload_intervals_1024', initial['intervals'] == 1024, initial['intervals'])
            settle_samples(control, data, 'preload', samples)

            writer = ClientProc(server, source)
            clients.append(writer)
            old_reader = ClientProc(server, source)
            clients.append(old_reader)
            current_reader = ClientProc(server, source)
            clients.append(current_reader)
            old_reader.send(role='pin')
            pinned = old_reader.read(time.monotonic() + 5)
            check('old_reader_pinned_v64', pinned['version'] == 64 and pinned['generation'] == 1, pinned)

            history = list(preload)
            expected_version = initial['version']
            generation = pinned['generation']
            results = []
            probe_replies = []
            wave_start = time.monotonic_ns()
            deadline = wave_start / 1e9 + 90.0
            w0_first = spec['waves'][0]['batches'][0][0]
            w0_guard = [{'lo': w0_first['lo'], 'hi': w0_first['hi']}]
            probe_op = assign(4096, 4100, '')

            for w, wave in enumerate(spec['waves']):
                if mode == 'modified' and w >= 1:
                    # Current reader probes BEFORE this wave's first batch.
                    current_reader.send(role='probe', base=64, guards=w0_guard,
                                        operation=probe_op)
                    probe = current_reader.read(deadline)
                    reply = probe['reply']
                    probe_replies.append(reply)
                    check(f'probe_wave_{w}_conflict', reply.get('error') == 'conflict', reply)

                if mode == 'freeze':
                    writer.send(role='write', version=version, batches=wave['batches'],
                                compact=wave['compact'])
                else:
                    first = wave['batches'][0][0]
                    writer.send(role='scoped_wave', base=64,
                                guard=[first['lo'], first['hi']],
                                batches=wave['batches'], compact=wave['compact'])
                old_reader.send(role='read', view=pinned['view'], queries=wave['queries'])
                writes = writer.read(deadline)
                version += len(wave['batches'])
                current_reader.send(role='read', queries=wave['queries'])
                old = old_reader.read(deadline)
                latest = current_reader.read(deadline)
                results.append((writes, old, latest))
                settle_samples(control, data, f'wave-{w}', samples)

            elapsed = (time.monotonic_ns() - wave_start) / 1e9
            check('wave_loop_within_90s', 0 < elapsed <= 90, f'{elapsed:.3f}s')

            # ---- Independent interval model verification of both readers. ----
            batches = queries = compactions = 0
            commits_expected = []
            for w, (wave, (writes, old, latest)) in enumerate(zip(spec['waves'], results)):
                wave_commits = []
                for batch in wave['batches']:
                    history.extend(batch)
                    expected_version += 1
                    batches += 1
                    wave_commits.append({'version': expected_version, 'generation': generation})
                    commits_expected.append(wave_commits[-1])
                if wave['compact']:
                    generation += 1
                    compactions += 1
                    wave_commits.append({'version': expected_version, 'generation': generation})
                    commits_expected.append(wave_commits[-1])
                check(f'wave_{w}_commit_stream', writes == wave_commits,
                      f'{writes} != {wave_commits}')
                for result, model, ver in ((old, preload, initial['version']),
                                           (latest, history, expected_version)):
                    answers = []
                    for query in wave['queries']:
                        if query['op'] == 'point':
                            answers.append({'version': ver,
                                            'tag': expected_point(model, query['x'])})
                        else:
                            answers.append({'version': ver,
                                            'intervals': expected_window(model, query['lo'], query['hi'])})
                        queries += 1
                    check(f'wave_{w}_reader_answers', result['replies'] == answers,
                          f'mismatch wave {w}')
            check('counts_30_batches_80_queries_2_compactions',
                  (batches, queries, compactions) == (30, 80, 2),
                  (batches, queries, compactions))
            check('final_version_94', expected_version == 94, expected_version)
            if mode == 'modified':
                check('nine_probe_conflicts', len(probe_replies) == 9 and
                      all(r.get('error') == 'conflict' for r in probe_replies),
                      probe_replies)
                check_view = ok(control.request('pin'))['view']
                gap = ok(control.request('point', view=check_view, x=4098))
                check('address_4096_4100_still_gap', gap['tag'] is None, gap)
                gw = ok(control.request('window', view=check_view, lo=4096, hi=4100))
                check('window_4096_4100_empty', gw['intervals'] == [], gw)
                ok(control.request('release', view=check_view))
                # The wave-1 window footprint still blocks a base-64 guard.
                still = control.request('scoped_apply', base=64, guards=w0_guard,
                                       operations=[assign(99999, 100000)])
                check('w0_guard_still_conflicts_after_waves', still.get('error') == 'conflict', still)

            # ---- Release the old fixed view and wait for physical reclaim. ----
            before_release = ok(control.request('status'))
            check('before_release_generation_3', before_release['generation'] == 3,
                  before_release['generation'])
            old_pages = data / '1.pages'
            check('old_generation_pages_present', old_pages.stat().st_size >= initial['page_end'],
                  old_pages.stat().st_size if old_pages.exists() else 'missing')
            check('compaction_shrank_pages', 0 < before_release['page_end'] < initial['page_end'],
                  (before_release['page_end'], initial['page_end']))
            check('pending_bytes_positive', before_release['pending_bytes'] > 0,
                  before_release['pending_bytes'])
            old_reader.send(role='release', view=pinned['view'])
            released = old_reader.read(time.monotonic() + 5)
            check('old_view_released', released == {}, released)
            end = time.monotonic() + 8
            final = before_release
            while True:
                final = ok(control.request('status'))
                if not final['pending_bytes']:
                    break
                if time.monotonic() >= end:
                    raise AssertionError(('pending bytes never reached zero', final))
                time.sleep(.01)
            check('old_generation_files_removed',
                  not old_pages.exists() and not (data / '1.wal').exists())
            check('reclaimed_covers_gen1',
                  final['reclaimed_bytes'] >= initial['page_end'] + initial['wal_end'],
                  (final['reclaimed_bytes'], initial['page_end'] + initial['wal_end']))
            settle_samples(control, data, 'released', samples)

            if mode == 'modified':
                # Post-reclaim: base 64 still usable with an untouched scope.
                extra = ok(control.request('scoped_apply', base=64,
                                           guards=[{'lo': 70000, 'hi': 70016}],
                                           operations=[assign(70000, 70004, 'YQ==')]))
                check('post_release_base64_commit_v95', extra['version'] == 95, extra)
                view = ok(control.request('pin'))['view']
                got_point = ok(control.request('point', view=view, x=70002))
                check('post_release_readback_point', got_point['tag'] == 'YQ==', got_point)
                got_window = ok(control.request('window', view=view, lo=70000, hi=70016))
                check('post_release_readback_window',
                      got_window['intervals'] == [[70000, 70004, 'YQ==']], got_window)
                ok(control.request('release', view=view))
                final = ok(control.request('status'))

        for client in clients:
            client_logs.append(client.close())
        code = server.close()
        check('service_exit_zero', code == 0, code)
        check('client_processes_zero', all(log['status'] == 0 for log in client_logs),
              [log['status'] for log in client_logs])
        rss = server.rss
    except BaseException as exc:
        try:
            for client in clients:
                client_logs.append(client.close())
        except Exception:
            pass
        result = {'mode': mode, 'round': round_index, 'warmup': bool(warmup),
                  'passed': False, 'error': repr(exc),
                  'traceback': traceback.format_exc(), 'samples': samples,
                  'checks': checks, 'client_logs': client_logs}
        try:
            server.close(kill=True)
        except Exception:
            pass
        Path(result_path).write_text(json.dumps(result, indent=2, sort_keys=True))
        print('@@ROUND_RESULT@@ ' + json.dumps(result, sort_keys=True), flush=True)
        return 1

    max_sample = max(samples, key=lambda s: s['bytes'])
    result = {'mode': mode, 'round': round_index, 'warmup': bool(warmup), 'passed': True,
              'duration_wave_s': elapsed, 'duration_total_s': (time.monotonic_ns() - started) / 1e9,
              'rss_kib': rss, 'samples': samples,
              'max_bytes': max_sample['bytes'], 'max_at': max_sample['at'],
              'plan_sha256': hashlib_sha(encode(spec)),
              'probe_conflicts': len(probe_replies) if mode == 'modified' else 0,
              'final_version': final['version'], 'final_status': {
                  k: final[k] for k in ('version', 'generation', 'intervals', 'page_end', 'wal_end',
                                        'managed_bytes', 'pending_bytes', 'reclaimed_bytes',
                                        'scope_history') if k in final},
              'checks': checks, 'client_logs': client_logs}
    Path(result_path).write_text(json.dumps(result, indent=2, sort_keys=True))
    print('@@ROUND_RESULT@@ ' + json.dumps(result, sort_keys=True), flush=True)
    return 0


def hashlib_sha(data):
    import hashlib
    return hashlib.sha256(data).hexdigest()


def run_oldfmt(source, data, result_path):
    """Open a directory produced by the frozen build with the current build."""
    source = Path(source).resolve()
    sys.path.insert(0, str(source))
    os.chdir(source)
    from interval_span_map import Store
    checks = []

    def check(name, condition, detail=''):
        checks.append({'name': name, 'passed': bool(condition), 'detail': detail})
        if not condition:
            raise AssertionError(f'{name}: {detail}')

    data = Path(data)
    result = {'mode': 'oldfmt', 'passed': False, 'checks': checks}
    try:
        with Store(str(data)) as store:
            status = store.status()
            result['opened_version'] = status['version']
            result['opened_generation'] = status['generation']
            result['has_history_file'] = (data / 'HIST').exists()
            check('old_dir_opens', status['version'] >= 94, status)
            check('old_dir_has_no_journal', not (data / 'HIST').exists())
            # The version at open is a valid base even without backfilled history.
            reply = store.scoped_apply(status['version'], [], [assign(61000, 61004, 'YQ==')])
            check('base_at_open_version_works', reply['version'] == status['version'] + 1, reply)
            from interval_span_map.store import StaleBase
            try:
                store.scoped_apply(status['version'] - 1, [], [assign(61010, 61011)])
                check('pre_open_base_stale', False, 'accepted without history')
            except StaleBase:
                check('pre_open_base_stale', True)
            owner = object()
            view = store.pin(owner)['view']
            window = store.window(owner, view, 61000, 61010)['intervals']
            check('forward_commit_readback', window == [[61000, 61004, 'YQ==']], window)
            store.release(owner, view)
        result['passed'] = all(c['passed'] for c in checks)
    except BaseException as exc:
        result['error'] = repr(exc)
        result['traceback'] = traceback.format_exc()
        result['passed'] = False
    Path(result_path).write_text(json.dumps(result, indent=2, sort_keys=True))
    print('@@OLDfmt_RESULT@@ ' + json.dumps(result, sort_keys=True), flush=True)
    return 0 if result['passed'] else 1


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--mode', choices=('freeze', 'modified', 'oldfmt'), required=True)
    parser.add_argument('--source', required=True)
    parser.add_argument('--data', required=True)
    parser.add_argument('--round', type=int, default=0)
    parser.add_argument('--warmup', type=int, default=0)
    parser.add_argument('--result', required=True)
    args = parser.parse_args()
    if args.mode == 'oldfmt':
        code = run_oldfmt(args.source, args.data, args.result)
    else:
        code = run_round(args.mode, args.source, args.data, args.round, args.warmup, args.result)
    sys.exit(code)


if __name__ == '__main__':
    main()

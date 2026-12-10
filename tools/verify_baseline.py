"""Compile, test and measure the frozen implementation using only local processes."""
import concurrent.futures
import hashlib
import json
import math
import os
import platform
import random
import select
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import time
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import interval_span_map
from tests.support import LOGS, Service, assign, clear, command, expected_point, expected_window, ok

SEED = 71953
REPETITIONS = 3
WARMUP = 1


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def plan():
    tags = ('YQ==', 'Yg==')
    preload = [assign(4*j, 4*j+2, tags[j % 2]) for j in range(-512, 512)]
    rng = random.Random(SEED)
    waves = []
    for wave in range(10):
        j = -512 + wave * 3 * 32
        a = j * 4
        r = rng.randrange(8)
        lo, hi = a+32+r, a+48+r
        waves.append({'batches': [[assign(a, a+126, tags[j % 2])], [clear(lo, hi)],
                                  [assign(lo, hi, tags[j % 2]), assign(a+112, a+120, tags[1-j % 2])]],
                      'compact': wave in (4, 9),
                      'queries': [dict(op='point', x=lo), dict(op='point', x=a+116),
                                  dict(op='window', lo=a-6, hi=a+134),
                                  dict(op='window', lo=a-100, hi=a+226)]})
    return {'preload': preload, 'waves': waves,
            'barriers': ['preload', 'pin_old', ['writer', 'old_reader'], 'latest_reader', 'release_old']}


class LoadClient:
    def __init__(self, server):
        self.stderr = tempfile.TemporaryFile()
        address, local = server.connection()
        self.args = command('-m', 'tests.load_client', json.dumps(address))
        try:
            self.process = subprocess.Popen(self.args, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                            stderr=self.stderr, bufsize=0, pass_fds=(local.fileno(),) if local else ())
        finally:
            if local:
                local.close()
        self.output = bytearray()
        self.buffer = bytearray()

    def send(self, **fields):
        self.process.stdin.write(encode(fields) + b'\n')

    def read(self, deadline):
        while b'\n' not in self.buffer:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not select.select([self.process.stdout], [], [], remaining)[0]:
                raise TimeoutError('mixed workload client exceeded deadline')
            data = os.read(self.process.stdout.fileno(), 65536)
            if not data:
                raise EOFError('mixed workload client exited')
            self.output.extend(data)
            self.buffer.extend(data)
        line, _, rest = self.buffer.partition(b'\n')
        self.buffer = rest
        return json.loads(line)['result']

    def close(self):
        self.process.stdin.close()
        try:
            self.process.wait(timeout=2)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=2)
        self.output.extend(self.process.stdout.read())
        self.process.stdout.close()
        self.stderr.seek(0)
        log = dict(command=self.args, pid=self.process.pid, status=self.process.returncode,
                   stdout=self.output.decode(errors='replace'), stderr=self.stderr.read().decode(errors='replace'))
        self.stderr.close()
        LOGS.append(log)
        return log


def mixed(data, spec):
    server = Service(data, direct=True)
    clients, client_logs = [], []
    version = 0
    try:
        with server.client() as control:
            preload = spec['preload']
            for offset in range(0, len(preload), 16):
                version = ok(control.request('apply', expected=version, operations=preload[offset:offset+16]))['version']
            initial = ok(control.request('status'))
        # At most four child processes during the measured interval.
        for _ in range(3):
            clients.append(LoadClient(server))
        writer, old_reader, latest_reader = clients
        old_reader.send(role='pin')
        pinned = old_reader.read(time.monotonic()+5)
        results = []
        initial_version = version
        start = time.monotonic_ns()
        deadline = start / 1e9 + 90
        for wave in spec['waves']:
            writer.send(role='write', version=version, batches=wave['batches'], compact=wave['compact'])
            old_reader.send(role='read', view=pinned['view'], queries=wave['queries'])
            writes = writer.read(deadline)
            version += len(wave['batches'])
            latest_reader.send(role='read', queries=wave['queries'])
            old = old_reader.read(deadline)
            latest = latest_reader.read(deadline)
            results.append((writes, old, latest))
        elapsed = (time.monotonic_ns() - start) / 1e9
        assert 0 < elapsed <= 90
        history = list(preload)
        expected_version = initial_version
        generation = pinned['generation']
        samples = []
        batches = queries = compactions = 0
        for wave, (writes, old, latest) in zip(spec['waves'], results):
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
            assert writes == commits, (writes, commits)
            for result, model, ver in ((old, preload, initial_version), (latest, history, expected_version)):
                samples.extend(result['query_ns'])
                answers = []
                for query in wave['queries']:
                    if query['op'] == 'point':
                        answers.append({'version': ver, 'tag': expected_point(model, query['x'])})
                    else:
                        intervals = expected_window(model, query['lo'], query['hi'])
                        answers.append({'version': ver, 'intervals': intervals})
                    queries += 1
                assert result['replies'] == answers, (result, answers)
        assert (batches, queries, compactions) == (30, 80, 2)
        with server.client() as control:
            before_release = ok(control.request('status'))
            assert before_release['generation'] == 3 and before_release['intervals'] < len(preload)
            old_pages = Path(data) / '1.pages'
            assert old_pages.stat().st_size >= initial['page_end']
            assert 0 < before_release['page_end'] < initial['page_end']
            assert before_release['compaction_bytes'] > before_release['page_end']
            assert before_release['pending_bytes'] > 0
            old_reader.send(role='release', view=pinned['view'])
            assert old_reader.read(time.monotonic()+5) == {}
            end = time.monotonic() + 5
            while True:
                final = ok(control.request('status'))
                if not final['pending_bytes']:
                    break
                assert time.monotonic() < end, final
                time.sleep(.01)
            assert not old_pages.exists() and not (Path(data) / '1.wal').exists()
            assert final['reclaimed_bytes'] >= initial['page_end'] + initial['wal_end']
    finally:
        for child in clients:
            client_logs.append(child.close())
        code = server.close()
    assert code == 0 and all(log['status'] == 0 for log in client_logs)
    assert math.isfinite(server.rss) and server.rss > 0
    return dict(duration_s=elapsed, batches_s=batches/elapsed, service_pid=server.ready['pid'],
                peak_rss_kib=server.rss, batches=batches, queries=queries, compactions=compactions,
                query_round_trip_ns=samples, page_reads=final['page_reads']-initial['page_reads'],
                cache_hits=final['cache_hits']-initial['cache_hits'], compaction_bytes=final['compaction_bytes'],
                reclaimed_bytes=final['reclaimed_bytes'], before_release=before_release, final_status=final)


def managed_lengths(directory):
    total = 0
    for entry in Path(directory).iterdir():
        if entry.is_file():
            total += entry.stat().st_size
    return total


def handoff(data, spec):
    """Seed-71953 sequenced handoff: 30 idempotent batches, replay checks and a zero-growth storm."""
    server = Service(data, direct=True)
    clients, client_logs = [], []
    version = 0
    links = ('A', 'B', 'C')
    wave_requests = {}
    try:
        with server.client() as control:
            preload = spec['preload']
            for offset in range(0, len(preload), 16):
                version = ok(control.request('apply', expected=version,
                                             operations=preload[offset:offset+16]))['version']
            assert version == 64, version
            initial = ok(control.request('status'))
        for _ in range(3):
            clients.append(LoadClient(server))
        writer, old_reader, latest_reader = clients
        old_reader.send(role='pin')
        pinned = old_reader.read(time.monotonic()+5)
        assert pinned['version'] == 64
        results = []
        initial_version = version
        start = time.monotonic_ns()
        deadline = start / 1e9 + 90
        for index, wave in enumerate(spec['waves'], start=1):
            seqs = [index] * 3
            writer.send(role='write', version=version, batches=wave['batches'],
                        compact=wave['compact'], link=list(links), seq=seqs)
            old_reader.send(role='read', view=pinned['view'], queries=wave['queries'])
            writes = writer.read(deadline)
            wave_requests[index] = [
                dict(link=links[i], seq=index, expected=version + i,
                     operations=wave['batches'][i]) for i in range(3)]
            version += len(wave['batches'])
            latest_reader.send(role='read', queries=wave['queries'])
            old = old_reader.read(deadline)
            latest = latest_reader.read(deadline)
            results.append((writes, old, latest))
        elapsed = (time.monotonic_ns() - start) / 1e9
        assert 0 < elapsed <= 90
        history = list(preload)
        expected_version = initial_version
        generation = pinned['generation']
        samples = []
        batches = queries = compactions = 0
        for wave, (writes, old, latest) in zip(spec['waves'], results):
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
            # Sequenced write replies carry the same version/generation, plus a replay flag.
            assert [{'version': w['version'], 'generation': w['generation']} for w in writes] == commits
            assert all(w['replayed'] is False for w in writes[:3])
            for result, model, ver in ((old, preload, initial_version), (latest, history, expected_version)):
                samples.extend(result['query_ns'])
                answers = []
                for query in wave['queries']:
                    if query['op'] == 'point':
                        answers.append({'version': ver, 'tag': expected_point(model, query['x'])})
                    else:
                        answers.append({'version': ver,
                                        'intervals': expected_window(model, query['lo'], query['hi'])})
                    queries += 1
                assert result['replies'] == answers, (result, answers)
        assert (batches, queries, compactions) == (30, 80, 2)
        # Thirty batches confirmed continuously in one process: version must be exactly 94.
        assert version == 94 == expected_version, version
        with server.client() as control:
            assert ok(control.request('status'))['version'] == 94
        # After each confirmed compaction, a fresh connection resends that wave's A/B/C
        # requests. The 8-result window may already have retired older waves; those report
        # seq_evicted explicitly and are never re-applied. Queryable waves return originals.
        replay_originals = {}
        replay_evicted = {}
        for wave_index in (5, 10):
            base_version = 64 + sum(len(w['batches']) for w in spec['waves'][:wave_index]) - 3
            with server.client() as fresh:
                for i, link in enumerate(links):
                    request = wave_requests[wave_index][i]
                    reply = fresh.request('apply_seq', **request)
                    if reply.get('error') == 'seq_evicted':
                        replay_evicted[(wave_index, link)] = reply['error']
                        continue
                    reply = ok(reply)
                    assert reply['replayed'] is True
                    assert reply['version'] == base_version + i + 1, reply
                    replay_originals[(wave_index, link)] = reply['version']
        # Wave 10 is the newest success set: all three links must still return originals.
        assert all((10, link) in replay_originals for link in links), replay_originals
        assert replay_originals[(10, 'A')] == 92
        assert replay_originals[(10, 'B')] == 93
        assert replay_originals[(10, 'C')] == 94
        # Release the version-64 view and wait for the old generation to be reclaimed.
        old_reader.send(role='release', view=pinned['view'])
        assert old_reader.read(time.monotonic()+5) == {}
        with server.client() as control:
            end = time.monotonic() + 5
            while True:
                final = ok(control.request('status'))
                if not final['pending_bytes']:
                    break
                assert time.monotonic() < end, final
                time.sleep(.01)
            assert not (Path(data) / '1.pages').exists()
            boundary_before = tuple(final[k] for k in ('version', 'generation', 'page_end', 'wal_end'))
            peak_bytes = managed_lengths(data)
        # Two clients each replay C wave 10 (C seq 10) 128 times, sequentially, in parallel.
        c10 = wave_requests[10][2]
        storm_start = time.monotonic_ns()

        def storm():
            seen = []
            with server.client() as connection:
                for _ in range(128):
                    reply = ok(connection.request('apply_seq', **c10))
                    assert reply['replayed'] is True
                    seen.append(reply['version'])
            return seen

        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            storm_results = list(pool.map(lambda _: storm(), range(2)))
        storm_elapsed = (time.monotonic_ns() - storm_start) / 1e9
        assert all(seen == [94] * 128 for seen in storm_results)
        with server.client() as control:
            after = ok(control.request('status'))
            boundary_after = tuple(after[k] for k in ('version', 'generation', 'page_end', 'wal_end'))
        assert boundary_after == boundary_before == (94, after['generation'],
                                                      boundary_before[2], boundary_before[3])
        growth = managed_lengths(data) - peak_bytes
        assert growth == 0, growth
    finally:
        for child in clients:
            client_logs.append(child.close())
        code = server.close()
    assert code == 0 and all(log['status'] == 0 for log in client_logs)
    assert math.isfinite(server.rss) and server.rss > 0
    return dict(duration_s=elapsed, storm_s=storm_elapsed, service_pid=server.ready['pid'],
                peak_rss_kib=server.rss, batches=batches, queries=queries, compactions=compactions,
                replay_originals={f'{w}-{l}': v for (w, l), v in replay_originals.items()},
                replay_evicted=[f'{w}-{l}' for (w, l) in replay_evicted],
                storm_replies=sum(len(r) for r in storm_results), managed_growth_bytes=growth,
                final_boundary=boundary_after, final_status=after)


def capture(args, *, cwd, name, timeout, report, env=None):
    with tempfile.TemporaryFile() as stdout, tempfile.TemporaryFile() as stderr:
        process = subprocess.Popen(args, cwd=cwd, stdout=stdout, stderr=stderr,
                                   env=env, start_new_session=True)
        try:
            code = process.wait(timeout=timeout)
        except BaseException:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()
            raise
        finally:
            stdout.seek(0)
            stderr.seek(0)
            report[name] = dict(command=args, status=process.returncode,
                                stdout=stdout.read().decode(errors='replace'),
                                stderr=stderr.read().decode(errors='replace'))
    assert code == 0, (name, code)


def text(path):
    try:
        return Path(path).read_text().strip()
    except OSError:
        return 'unknown'


def environment():
    return dict(machine=platform.node() or 'unknown', architecture=platform.machine() or 'unknown',
                process_platform=sys.platform, host_platform=os.environ.get('BASELINE_HOST_PLATFORM', 'unknown'),
                image=os.environ.get('BASELINE_IMAGE', 'unknown'),
                image_digest=os.environ.get('BASELINE_IMAGE_DIGEST', 'unknown'),
                python=platform.python_version(), target_mac_performance='unknown',
                limits=dict(cpu_max=text('/sys/fs/cgroup/cpu.max'), memory_max=text('/sys/fs/cgroup/memory.max'),
                            pids_max=text('/sys/fs/cgroup/pids.max')),
                ipv4_routes=text('/proc/net/route'), ipv6_routes=text('/proc/net/ipv6_route'))


def timeout(*_):
    raise TimeoutError('600-second baseline deadline')


def main():
    if not __debug__:
        raise RuntimeError('verification requires assertions')
    spec = plan()
    diagnostic = os.getenv('ISM_TEST_SOCKETPAIR') == '1'
    report = dict(kind='systems-baseline-v1', command=['python3', '-B', 'tools/verify_baseline.py'],
                  workload=dict(records=30, concurrency=3, warmup=WARMUP, repetitions=REPETITIONS, seed=SEED,
                                preload_records=1024, input_sha256=hashlib.sha256(encode(spec)).hexdigest()),
                  checks=[], measurements=[], environment=environment(), rounds=[], child_logs=LOGS,
                  transport='test-only inherited socketpairs' if diagnostic else 'TCP 127.0.0.1',
                  rss_scope='Direct wait4 ru_maxrss for the serving PID, from start to exit. Linux KiB; Darwin bytes divided by 1024.')
    check = 'source path and offline build'
    signal.signal(signal.SIGALRM, timeout)
    signal.alarm(600)
    try:
        assert Path(interval_span_map.__file__).resolve().is_relative_to(ROOT), interval_span_map.__file__
        report['engine_source'] = str(Path(interval_span_map.__file__).resolve())
        assert sys.platform in ('linux', 'darwin'), 'unsupported wait4 RSS units'
        with tempfile.TemporaryDirectory(prefix='ism-baseline-') as directory:
            scratch = Path(directory)
            copy = scratch / 'source'
            for package in ('interval_span_map', 'tests', 'tools'):
                shutil.copytree(ROOT/package, copy/package, ignore=shutil.ignore_patterns('__pycache__', '*.pyc'))
            files = sorted(str(p.relative_to(copy)) for p in copy.rglob('*.py'))
            source_hash = hashlib.sha256()
            for name in files:
                source_hash.update(encode([name, hashlib.sha256((copy/name).read_bytes()).hexdigest()]))
            report['source_sha256'] = source_hash.hexdigest()
            capture(command('-m', 'py_compile', *files), cwd=copy, name='build', timeout=30, report=report)
            report['checks'].append(dict(name=check, passed=True))
            check = 'normal and exceptional operations, concurrent snapshots, corruption preservation, SIGKILL and restart'
            capture(command('-m', 'tests.run'), cwd=copy, name='tests', timeout=240, report=report)
            report['checks'].append(dict(name=check, passed=True))
            check = 'fixed multi-process load, endpoint oracle and physical reclamation'
            previous = Path.cwd()
            try:
                os.chdir(copy)
                for i in range(WARMUP + REPETITIONS):
                    round_data = scratch / f'round-{i}'
                    report['rounds'].append(dict(warmup=i < WARMUP, **mixed(round_data, spec)))
            finally:
                os.chdir(previous)
            report['checks'].append(dict(name=check, passed=True))
            check = 'sequenced handoff: idempotent replay, retention window and zero-growth replay storm'
            try:
                os.chdir(copy)
                for i in range(WARMUP + REPETITIONS):
                    handoff_data = scratch / f'handoff-{i}'
                    report.setdefault('handoff_rounds', []).append(
                        dict(warmup=i < WARMUP, **handoff(handoff_data, spec)))
            finally:
                os.chdir(previous)
            measured_handoff = report['handoff_rounds'][WARMUP:]
            for record in measured_handoff:
                assert record['final_boundary'][0] == 94
                assert record['storm_replies'] == 256
                assert record['managed_growth_bytes'] == 0
            report['checks'].append(dict(name=check, passed=True))
            measured = report['rounds'][WARMUP:]
            report['workload']['operations_per_measured_round'] = {k: measured[0][k] for k in ('batches','queries','compactions')}
            measurements = [dict(name='throughput', value=statistics.median(r['batches_s'] for r in measured), unit='batches/s'),
                            dict(name='peak_rss', value=max(r['peak_rss_kib'] for r in measured), unit='KiB')]
            assert all(math.isfinite(m['value']) and m['value'] > 0 for m in measurements)
            if diagnostic:
                report['diagnostic_measurements'] = measurements
                check = 'formal TCP loopback transport'
                raise RuntimeError('Socketpair diagnostic mode does not certify the TCP baseline')
            report['measurements'] = measurements
    except Exception as exc:
        report['checks'].append(dict(name=check, passed=False, detail=str(exc)))
        report['failure_traceback'] = traceback.format_exc()
    finally:
        signal.alarm(0)
    report['report_payload_sha256'] = hashlib.sha256(encode(report)).hexdigest()
    print(encode(report).decode(), flush=True)
    return int(not all(item['passed'] for item in report['checks']))


if __name__ == '__main__':
    raise SystemExit(main())

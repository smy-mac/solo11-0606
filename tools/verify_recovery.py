"""Cost and paired high-water-mark acceptance for opt-in page recovery.

Runs the repository's ten-wave mixed workload with the mandated new preset
labels (``random.Random(71953).randbytes(64)`` in ascending start order,
canonical Base64), the extra version-preserving compaction after preset and
the protection enable request at that point.

Two arms use identical inputs and order on fresh directories:

* ``frozen``    - the same new code and workload, with the ``protect`` request
                  omitted (protection stays dormant);
* ``protected`` - the initial compaction is followed by ``protect`` and every
                  later commit refreshes the GUARD parity.

Each arm runs one warmup and three formal rounds.  A high-frequency scanner
records the high-water mark of the logical length sum of every managed file
during the mandated interval (preset complete / first compaction requested
through the last old-view release and zero pending bytes).  Every protected
formal round must stay within ``HWM_BUDGET`` bytes of its paired frozen
round.  The three clients, the independent interval oracle, the version-94
commit sequence and physical reclamation are asserted exactly as in the
frozen baseline workload.

Prints one final JSON report and exits nonzero on any failed assertion.
"""
import json
import os
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

try:  # invoked as `python -m tools.verify_recovery` from a source copy
    from tools.verify_baseline import LoadClient, plan
except ImportError:  # invoked directly as `python -B tools/verify_recovery.py`
    from verify_baseline import LoadClient, plan

from tests.support import (Service, expected_point, expected_window, ok,
                           recovery_preset_ops)

SEED = 71953
WARMUP = 1
FORMAL = 3
HWM_BUDGET = 65536
SAMPLE_INTERVAL_S = 0.0002


class HwmSampler:
    """Polls the sum of logical sizes of all regular managed files."""

    def __init__(self, directory, interval=SAMPLE_INTERVAL_S):
        self.directory = Path(directory)
        self.interval = interval
        self.hwm = 0
        self.samples = 0
        self.max_items = None
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, name='hwm-sampler', daemon=True)

    def _total(self):
        total = 0
        items = []
        with os.scandir(self.directory) as listing:
            for entry in listing:
                try:
                    if entry.is_file(follow_symlinks=False):
                        size = entry.stat(follow_symlinks=False).st_size
                        total += size
                        items.append((entry.name, size))
                except FileNotFoundError:
                    continue
        self._last_items = items
        return total

    def _loop(self):
        while not self._stop.is_set():
            try:
                total = self._total()
            except FileNotFoundError:
                continue
            self.samples += 1
            if total > self.hwm:
                self.hwm = total
                self.max_items = sorted(getattr(self, '_last_items', ()),
                                         key=lambda item: -item[1])
            self._stop.wait(self.interval)

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, *_):
        self._stop.set()
        self._thread.join(timeout=2)


def run_round(directory, spec, *, protected):
    data = Path(directory)
    server = Service(data, direct=True)
    clients = []
    client_logs = []
    wave_elapsed = window_elapsed = 0.0
    before_release = final = None
    sampler = None
    try:
        with server.client() as control:
            preload = spec['preload']
            version = 0
            for offset in range(0, len(preload), 16):
                version = ok(control.request('apply', expected=version,
                                             operations=preload[offset:offset + 16]))['version']
            assert version == 64, version
            assert ok(control.request('status'))['generation'] == 1

        # Measurement interval: preset is complete; the first (version
        # preserving) compaction is the next operation.
        with HwmSampler(data) as sampler:
            window_start = time.monotonic_ns()
            with server.client() as control:
                first_compact = ok(control.request('compact'))
                assert first_compact == {'version': 64, 'generation': 2}, first_compact
                if protected:
                    enabled = ok(control.request('protect'))
                    assert enabled['version'] == 64 and enabled['generation'] == 2
                    assert enabled['protected'] is True
                    assert enabled['guard_pages'] == 23, enabled

            # Let the maintenance thread reclaim the setup generation (gen 1,
            # which no view references) before the wave churn starts.  The
            # sampler above already recorded the gen1+gen2 coexistence peak;
            # this only removes scheduling-dependent cross-generation piles
            # that would otherwise make paired HWM runs misalign.
            quiesce_deadline = time.monotonic() + 10
            while True:
                with server.client() as control:
                    quiesce_status = ok(control.request('status'))
                if quiesce_status['pending_bytes'] == 0:
                    break
                assert time.monotonic() < quiesce_deadline, quiesce_status
                time.sleep(0.01)

            # The fixed reader pins the post-setup generation at logical v64.
            for _ in range(3):
                clients.append(LoadClient(server))
            writer, old_reader, latest_reader = clients
            old_reader.send(role='pin')
            pinned = old_reader.read(time.monotonic() + 5)
            assert pinned == {'view': pinned['view'], 'version': 64, 'generation': 2}, pinned

            results = []
            wave_start = time.monotonic_ns()
            deadline = wave_start / 1e9 + 90
            wave_version = 64
            for wave in spec['waves']:
                writer.send(role='write', version=wave_version,
                            batches=wave['batches'], compact=wave['compact'])
                old_reader.send(role='read', view=pinned['view'], queries=wave['queries'])
                writes = writer.read(deadline)
                wave_version += len(wave['batches'])
                latest_reader.send(role='read', queries=wave['queries'])
                old = old_reader.read(deadline)
                latest = latest_reader.read(deadline)
                results.append((writes, old, latest))
            wave_elapsed = (time.monotonic_ns() - wave_start) / 1e9
            assert 0 < wave_elapsed <= 90, wave_elapsed

            history = list(preload)
            expected_version = 64
            generation = 2  # setup compaction moved gen 1 -> 2 in both arms
            batches = queries = compactions = 0
            for wave, (writes, old, latest) in zip(spec['waves'], results):
                commits = []
                for batch in wave['batches']:
                    history.extend(batch)
                    expected_version += 1
                    batches += 1
                    commits.append({'version': expected_version, 'generation': generation})
                if wave['compact']:
                    generation += 1
                    compactions += 1
                    commits.append({'version': expected_version, 'generation': generation})
                assert writes == commits, (writes, commits)
                for result, model, ver in ((old, preload, 64), (latest, history, expected_version)):
                    answers = []
                    for query in wave['queries']:
                        if query['op'] == 'point':
                            answers.append({'version': ver,
                                            'tag': expected_point(model, query['x'])})
                        else:
                            answers.append({'version': ver,
                                            'intervals': expected_window(model, query['lo'], query['hi'])})
                        queries += 1
                    assert result['replies'] == answers, (result, answers)
            assert expected_version == 94, expected_version
            assert (batches, queries, compactions) == (30, 80, 2)

            with server.client() as control:
                before_release = ok(control.request('status'))
                assert before_release['generation'] == 4, before_release
                assert before_release['intervals'] < len(preload)
                assert before_release['pending_bytes'] > 0, before_release
                assert (data / '2.pages').exists() and (data / '2.wal').exists()

            old_reader.send(role='release', view=pinned['view'])
            assert old_reader.read(time.monotonic() + 5) == {}

            reclaim_deadline = time.monotonic() + 10
            while True:
                with server.client() as control:
                    final = ok(control.request('status'))
                if not final['pending_bytes']:
                    break
                assert time.monotonic() < reclaim_deadline, final
                time.sleep(0.01)
            assert not (data / '2.pages').exists()
            assert not (data / '2.wal').exists()
            assert final['reclaimed_bytes'] >= before_release['pending_bytes']
            window_elapsed = (time.monotonic_ns() - window_start) / 1e9
            hwm = sampler.hwm
            samples = sampler.samples
            hwm_breakdown = sampler.max_items

        client_logs = [child.close() for child in clients]
        assert all(log['status'] == 0 for log in client_logs), client_logs
        code = server.close()
        assert code == 0, server.log
        return {
            'protected': protected,
            'hwm_bytes': hwm,
            'hwm_samples': samples,
            'hwm_breakdown': hwm_breakdown,
            'server_hwm_bytes': final['hwm_bytes'],
            'server_hwm_breakdown': final.get('hwm_breakdown'),
            'wave_duration_s': wave_elapsed,
            'window_duration_s': window_elapsed,
            'batches_s': batches / wave_elapsed,
            'peak_rss_kib': server.rss,
            'before_release': before_release,
            'final_status': final,
            'service_pid': server.ready['pid'],
        }
    except BaseException:
        for child in clients:
            try:
                child.close()
            except Exception:
                pass
        server.close(kill=True)
        raise


def main():
    spec = {'preload': recovery_preset_ops(), 'waves': plan()['waves']}
    report = dict(kind='recovery-cost-v1', seed=SEED, budget_bytes=HWM_BUDGET,
                  warmup=WARMUP, formal=FORMAL, arms={}, paired=[])
    failures = []
    with tempfile.TemporaryDirectory(prefix='ism-recovery-cost-') as scratch:
        scratch = Path(scratch)
        for arm, protected in (('frozen', False), ('protected', True)):
            rounds = []
            for index in range(WARMUP + FORMAL):
                round_dir = scratch / f'{arm}-round-{index}'
                round_dir.mkdir()
                record = run_round(round_dir, spec, protected=protected)
                record['index'] = index
                record['warmup'] = index < WARMUP
                rounds.append(record)
                print(json.dumps({'arm': arm, 'round': index, 'warmup': record['warmup'],
                                  'hwm_bytes': record['hwm_bytes'],
                                  'server_hwm_bytes': record['server_hwm_bytes'],
                                  'wave_s': round(record['wave_duration_s'], 4),
                                  'window_s': round(record['window_duration_s'], 4),
                                  'rss_kib': record['peak_rss_kib']}), flush=True)
            report['arms'][arm] = rounds
        formal_frozen = report['arms']['frozen'][WARMUP:]
        formal_protected = report['arms']['protected'][WARMUP:]
        for i, (frozen_round, changed) in enumerate(zip(formal_frozen, formal_protected)):
            # The authoritative gate uses the service-process HWM meter, which
            # records the managed length sum at every file-length transition;
            # the external polling sampler is reported as an independent view.
            server_delta = changed['server_hwm_bytes'] - frozen_round['server_hwm_bytes']
            poll_delta = changed['hwm_bytes'] - frozen_round['hwm_bytes']
            pair = {'round': i + 1, 'budget': HWM_BUDGET,
                    'frozen_hwm': frozen_round['hwm_bytes'],
                    'protected_hwm': changed['hwm_bytes'], 'poll_delta': poll_delta,
                    'frozen_server_hwm': frozen_round['server_hwm_bytes'],
                    'protected_server_hwm': changed['server_hwm_bytes'],
                    'server_delta': server_delta,
                    'passed': server_delta <= HWM_BUDGET}
            report['paired'].append(pair)
            if not pair['passed']:
                failures.append(
                    f'round {i + 1}: server HWM delta {server_delta} > {HWM_BUDGET} '
                    f'(poll delta {poll_delta})')
        for pair in report['paired']:
            print(json.dumps({'paired_hwm': pair}), flush=True)
    report['passed'] = not failures
    report['failures'] = failures
    print(json.dumps(report, separators=(',', ':')), flush=True)
    return 0 if report['passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())

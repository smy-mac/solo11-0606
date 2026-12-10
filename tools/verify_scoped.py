"""Offline acceptance for scope-protected commits.

Runs, in independent fresh directories and under the same Python / local
filesystem / loopback / cgroup limits:

  1. the standard-library regression suite of the modified tree (including
     tests/test_scoped.py);
  2. one warmup + three formal rounds of the ORIGINAL hybrid load against
     the pristine git HEAD source ("freeze");
  3. one warmup + three formal rounds of the required scope-protected load
     against the working tree ("modified"), with disk-logical-length
     sampling at the prescribed points and an independent interval model;
  4. an old-format directory produced by the frozen service opened by the
     modified build.

For every formal round the maximum sample is compared with the matching
freeze round; the modified side may grow by at most 65,536 bytes.  The
last JSON line of stdout is the machine-readable report; exit code is
nonzero when any gate fails.
"""
import json
import os
import platform
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ROUND_DRIVER = ROOT / 'tools' / 'scoped_round.py'
SPACE_BUDGET = 65536
ROUNDS = 4  # one warmup + three formal


def run(cmd, *, cwd=None, env=None, timeout=600, input_bytes=None):
    return subprocess.run([str(part) for part in cmd], cwd=cwd, env=env,
                         input=input_bytes, capture_output=True, timeout=timeout)


def cgroup_text(path):
    try:
        return Path(path).read_text().strip()
    except OSError:
        return 'unknown'


def copy_tree(source, target):
    target.mkdir(parents=True, exist_ok=True)
    for package in ('interval_span_map', 'tests'):
        shutil.copytree(ROOT / package, target / package,
                        ignore=shutil.ignore_patterns('__pycache__', '*.pyc'))


def extract_frozen(target):
    target.mkdir(parents=True, exist_ok=True)
    archive = run(['git', '-C', str(ROOT), 'archive', 'HEAD'], timeout=120).stdout
    if not archive:
        raise RuntimeError('git archive HEAD produced no baseline source')
    proc = subprocess.run(['tar', '-xf', '-', '-C', str(target)], input=archive,
                          capture_output=True, timeout=120)
    if proc.returncode != 0:
        raise RuntimeError(f'extract frozen source failed: {proc.stderr.decode(errors="replace")}')
    if not (target / 'interval_span_map' / 'store.py').exists():
        raise RuntimeError('frozen source missing package')


def run_test_suite(current):
    proc = run([sys.executable, '-B', '-m', 'tests.run'], cwd=current, timeout=300)
    out = proc.stdout.decode(errors='replace')
    err = proc.stderr.decode(errors='replace')
    tail = '\n'.join(out.splitlines()[-12:] + err.splitlines()[-12:])
    return proc.returncode == 0, tail, out


def run_scoped_unittest(current):
    proc = run([sys.executable, '-B', '-m', 'unittest', 'tests.test_scoped', '-v'],
               cwd=current, timeout=300)
    out = proc.stdout.decode(errors='replace') + proc.stderr.decode(errors='replace')
    names = [line.split(' ')[0] for line in out.splitlines()
             if ' (tests.test_scoped.' in line and line.rstrip().endswith(('ok', 'FAIL', 'ERROR'))]
    ran = None
    for line in out.splitlines():
        if line.startswith('Ran '):
            ran = line
    return {'returncode': proc.returncode, 'ran': ran, 'case_lines': names,
            'tail': '\n'.join(out.splitlines()[-8:])}


def run_round(work, side, source, i):
    data = work / f'{side}-r{i}-data'
    result_path = work / f'{side}-r{i}-result.json'
    env = os.environ.copy()
    env['PYTHONPATH'] = str(source) + os.pathsep + env.get('PYTHONPATH', '')
    proc = run([sys.executable, '-B', str(ROUND_DRIVER),
                '--mode', side, '--source', str(source), '--data', str(data),
                '--round', str(i), '--warmup', '1' if i == 0 else '0',
                '--result', str(result_path)],
               cwd=source, env=env, timeout=300)
    stdout = proc.stdout.decode(errors='replace')
    stderr = proc.stderr.decode(errors='replace')
    result = None
    if result_path.exists():
        try:
            result = json.loads(result_path.read_text())
        except ValueError:
            result = None
    if result is None:
        marker = [line for line in stdout.splitlines() if line.startswith('@@ROUND_RESULT@@ ')]
        if marker:
            try:
                result = json.loads(marker[-1].split(' ', 1)[1])
            except ValueError:
                pass
    return {'index': i, 'warmup': i == 0, 'returncode': proc.returncode,
            'result': result, 'stdout_tail': stdout[-3000:], 'stderr_tail': stderr[-3000:]}


def run_oldfmt(work, current):
    data = work / 'freeze-r3-data'
    result_path = work / 'oldfmt-result.json'
    env = os.environ.copy()
    env['PYTHONPATH'] = str(current) + os.pathsep + env.get('PYTHONPATH', '')
    proc = run([sys.executable, '-B', str(ROUND_DRIVER), '--mode', 'oldfmt',
                '--source', str(current), '--data', str(data),
                '--result', str(result_path)], cwd=current, env=env, timeout=120)
    result = json.loads(result_path.read_text()) if result_path.exists() else None
    return {'returncode': proc.returncode, 'result': result,
            'stderr_tail': proc.stderr.decode(errors='replace')[-2000:]}


def main():
    work = Path(os.environ.get('ISM_SCOPED_WORK') or
                tempfile.mkdtemp(prefix='ism-scoped-acceptance-'))
    work.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    report = {'kind': 'scope-protected-acceptance-v1', 'work_dir': str(work),
              'python': sys.version.split()[0], 'platform': platform.platform(),
              'cgroup': {'cpu_max': cgroup_text('/sys/fs/cgroup/cpu.max'),
                         'memory_max': cgroup_text('/sys/fs/cgroup/memory.max'),
                         'pids_max': cgroup_text('/sys/fs/cgroup/pids.max'),
                         'pids_current': cgroup_text('/sys/fs/cgroup/pids.current')},
              'checks': [], 'rounds': {}}
    gates = []

    def gate(name, passed, detail=''):
        report['checks'].append({'name': name, 'passed': bool(passed), 'detail': str(detail)[-4000:]})
        gates.append(bool(passed))
        print(f"[scoped] {'PASS' if passed else 'FAIL'} {name} {detail if not passed else ''}",
              flush=True)

    try:
        frozen = work / 'frozen-source'
        current = work / 'current-source'
        extract_frozen(frozen)
        copy_tree(ROOT, current)
        gate('frozen source extracted at git HEAD', (frozen / 'tools' / 'verify_baseline.py').exists())
        gate('modified source copied', (current / 'tests' / 'test_scoped.py').exists())

        tests_ok, tests_tail, _ = run_test_suite(current)
        gate('regression suite (18 tests incl. scoped recovery)', tests_ok, tests_tail)

        scoped_tests = run_scoped_unittest(current)
        report['scoped_unittest'] = scoped_tests
        gate('tests.test_scoped verbose regression',
             scoped_tests['returncode'] == 0 and len(scoped_tests['case_lines']) >= 9,
             scoped_tests['tail'])

        for side, source in (('freeze', frozen), ('modified', current)):
            rounds = []
            for i in range(ROUNDS):
                print(f'[scoped] {side} round {i}/{ROUNDS - 1} ...', flush=True)
                entry = run_round(work, side, source, i)
                rounds.append(entry)
                res = entry['result']
                ok_round = entry['returncode'] == 0 and res is not None and res.get('passed')
                gate(f'{side} round {i} ({"warmup" if i == 0 else "formal"})', ok_round,
                     entry['stderr_tail'][-1200:] if not ok_round else
                     f"max={res.get('max_bytes') if res else '?'}B "
                     f"ver={res.get('final_version') if res else '?'} "
                     f"dur={res.get('duration_wave_s') if res else '?'}s")
            report['rounds'][side] = rounds

        oldfmt = run_oldfmt(work, current)
        of = oldfmt['result'] or {}
        gate('frozen-produced old directory opens on new build with open-time base',
             oldfmt['returncode'] == 0 and of.get('passed'), oldfmt.get('stderr_tail') or of)
        report['old_format'] = oldfmt

        comparison = []
        space_ok = True
        for i in range(1, ROUNDS):
            fr = report['rounds']['freeze'][i]['result']
            mr = report['rounds']['modified'][i]['result']
            if not fr or not mr:
                comparison.append({'round': i, 'error': 'missing result'})
                space_ok = False
                continue
            fmax, mmax = fr['max_bytes'], mr['max_bytes']
            delta = mmax - fmax
            ok = delta <= SPACE_BUDGET
            space_ok &= ok
            comparison.append({'round': i, 'freeze_max_bytes': fmax, 'freeze_max_at': fr['max_at'],
                               'modified_max_bytes': mmax, 'modified_max_at': mr['max_at'],
                               'delta_bytes': delta, 'budget_bytes': SPACE_BUDGET,
                               'within_budget': ok,
                               'freeze_samples': fr['samples'], 'modified_samples': mr['samples'],
                               'freeze_rss_kib': fr.get('rss_kib'),
                               'modified_rss_kib': mr.get('rss_kib'),
                               'freeze_wave_s': fr.get('duration_wave_s'),
                               'modified_wave_s': mr.get('duration_wave_s')})
            gate(f'space budget formal round {i}: delta={delta} <= {SPACE_BUDGET}', ok,
                 f'freeze={fmax} modified={mmax}')
        report['space_comparison'] = comparison

        # Explicit functional gates over the three formal modified rounds.
        for i in range(1, ROUNDS):
            mr = report['rounds']['modified'][i]['result']
            if not mr:
                continue
            names = {c['name']: c['passed'] for c in mr['checks']}
            required = ['preload_version_64', 'preload_intervals_1024',
                        'counts_30_batches_80_queries_2_compactions', 'final_version_94',
                        'nine_probe_conflicts', 'address_4096_4100_still_gap',
                        'post_release_base64_commit_v95', 'old_generation_files_removed',
                        'wave_loop_within_90s']
            missing = [n for n in required if not names.get(n)]
            gate(f'modified formal round {i} functional acceptance', not missing, missing)
            gate(f'modified formal round {i} wave deadline',
                 mr.get('duration_wave_s', 999) <= 90, mr.get('duration_wave_s'))
        gate('all space comparisons within 65536-byte growth', space_ok)
    except Exception as exc:
        import traceback
        report['fatal'] = repr(exc)
        report['traceback'] = traceback.format_exc()
        gate('acceptance orchestration completed', False, traceback.format_exc()[-3000:])

    report['elapsed_s'] = time.monotonic() - started
    report['passed'] = all(gates)
    out_path = work / 'acceptance-report.json'
    out_path.write_text(json.dumps(report, indent=2, sort_keys=True, default=str))
    print('SCOPED_REPORT ' + json.dumps(
        {'passed': report['passed'], 'work_dir': str(work), 'elapsed_s': report['elapsed_s'],
         'checks': report['checks'], 'space_comparison': report.get('space_comparison')},
        sort_keys=True, default=str), flush=True)
    print(f'[scoped] full report: {out_path}', flush=True)
    return 0 if report['passed'] else 1


if __name__ == '__main__':
    sys.exit(main())

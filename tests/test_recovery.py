"""Acceptance regressions for opt-in single-page recovery.

Covers:
* maintenance ``protect`` enablement (version/results unchanged, persistence
  across restart, guard tracking of later writes and compactions, alias and
  field validation);
* automatic repair of exactly one flipped complete 4096-byte page in the
  current committed generation -- leaf, internal and committed-but-unreachable
  pages -- with the post-recovery ``[4096,4100)`` empty-label batch and a
  second restart cross-check;
* refusal (with byte/length-identical directories) for two flipped pages,
  WAL corruption, ROOT corruption and GUARD corruption;
* SIGKILL at every persistence boundary after protection is enabled, followed
  by a page flip chosen from the durable authority, full model verification
  and continued writes/reopens;
* SIGKILL of the repair process itself mid-rewrite, proving the same directory
  recovers again.
"""
import hashlib
import json
import os
import shutil
import signal
import subprocess
import tempfile
import unittest
from pathlib import Path

from interval_span_map.service import send
from interval_span_map.store import GUARD_NAME, ROOT, Head, unseal
from interval_span_map.tree import HEADER, PAGE, decode, encode
from tests.support import (Service, assign, command, expected_window, ok,
                           recovery_preset_ops)

PRESET = recovery_preset_ops()
# Deterministic overlapping churn after enablement so the generation file
# contains pages the current root no longer references.
CHURN = [
    [assign(0, 64, 'YQ==')],
    [dict(op='clear', lo=8, hi=20)],
    [assign(100, 300, 'Yg==')],
    [assign(-2048, -1900, '')],
    [dict(op='clear', lo=200, hi=204)],
]


def snapshot(directory):
    return {p.name: (p.stat().st_size, hashlib.sha256(p.read_bytes()).hexdigest())
            for p in Path(directory).iterdir() if p.is_file()}


def root_head(directory):
    magic, *values = unseal((Path(directory) / 'ROOT').read_bytes(), ROOT)
    assert magic == b'ISR1'
    return Head(*values)


def page_levels(directory, generation):
    raw = (Path(directory) / f'{generation}.pages').read_bytes()
    return [(ident, *HEADER.unpack_from(raw, (ident - 1) * PAGE)[3:5])
            for ident in range(1, len(raw) // PAGE + 1)]


def reachable_idents(directory, head):
    fd = os.open(Path(directory) / f'{head.generation}.pages', os.O_RDONLY)
    seen, stack = set(), [head.root]
    try:
        while stack:
            ident = stack.pop()
            if not ident or ident in seen:
                continue
            seen.add(ident)
            data = os.pread(fd, PAGE, (ident - 1) * PAGE)
            node = decode(data, head.generation, ident)
            if node.level:
                stack.extend(ref[2] for ref in node.entries)
    finally:
        os.close(fd)
    return seen


def flip_bit(directory, generation, ident, offset=2048, bit=1):
    path = Path(directory) / f'{generation}.pages'
    fd = os.open(path, os.O_RDWR)
    try:
        buf = bytearray(os.pread(fd, PAGE, (ident - 1) * PAGE))
        assert len(buf) == PAGE and 0 <= offset < PAGE - 4
        buf[offset] ^= bit
        os.pwrite(fd, bytes(buf), (ident - 1) * PAGE)
        os.fsync(fd)
    finally:
        os.close(fd)


def build_golden(directory):
    """Full mandated preset, version-preserving compaction, protection, churn.

    Returns the independent operation model and the final logical version.
    The serving process is closed cleanly before the directory is copied or
    damaged.
    """
    server = Service(directory, direct=True)
    model, version = [], 0
    try:
        with server.client() as c:
            for offset in range(0, len(PRESET), 16):
                batch = PRESET[offset:offset + 16]
                version = ok(c.request('apply', expected=version, operations=batch))['version']
                model.extend(batch)
            assert version == 64
            assert ok(c.request('compact')) == {'version': 64, 'generation': 2}
            protected = ok(c.request('protect'))
            assert protected['version'] == 64 and protected['generation'] == 2
            assert protected['protected'] is True
            assert protected['guard_pages'] == 23
            for batch in CHURN:
                version = ok(c.request('apply', expected=version, operations=batch))['version']
                model.extend(batch)
        code = server.close()
        assert code == 0, server.log
    except BaseException:
        server.close(kill=True)
        raise
    return model, version


def copy_golden(golden, parent, name):
    target = Path(parent) / name
    shutil.copytree(golden, target)
    return target


class ProtectionEnableTests(unittest.TestCase):
    def test_enable_preserves_version_persists_and_tracks_commits(self):
        with tempfile.TemporaryDirectory(prefix='ism-rec-enable-') as td:
            data = Path(td) / 'data'
            server = Service(data, direct=True)
            try:
                with server.client() as c:
                    self.assertFalse(ok(c.request('status'))['protected'])
                    self.assertFalse((data / GUARD_NAME).exists())
                    self.assertEqual(ok(c.request('apply', expected=0,
                                                   operations=[assign(-8, 8, 'YQ==')]))['version'], 1)
                    self.assertEqual(ok(c.request('apply', expected=1,
                                                   operations=[assign(2, 6, '')]))['version'], 2)
                    enable = ok(c.request('protect'))
                    status = ok(c.request('status'))
                    self.assertEqual(enable['version'], 2)
                    self.assertEqual(enable['generation'], 1)
                    self.assertTrue(enable['protected'])
                    self.assertEqual(enable['guard_pages'], status['page_end'] // PAGE)
                    self.assertEqual(status['version'], 2)
                    self.assertTrue(status['protected'])
                    self.assertEqual(status['guard_generation'], 1)
                    self.assertEqual(status['protection_enables'], 1)
                    # The maintenance alias is accepted and also version-preserving.
                    self.assertEqual(ok(c.request('enable_recovery'))['version'], 2)
                    self.assertEqual(c.request('protect', unexpected=1)['error'], 'invalid')
                self.assertEqual(server.close(), 0, server.log)
            except BaseException:
                server.close(kill=True)
                raise

            server2 = Service(data, direct=True)
            try:
                with server2.client() as c:
                    status = ok(c.request('status'))
                    self.assertEqual((status['version'], status['generation']), (2, 1))
                    self.assertTrue(status['protected'])
                    self.assertEqual(status['guard_generation'], 1)
                    self.assertEqual(status['protection_enables'], 0)
                    view = ok(c.request('pin'))['view']
                    self.assertEqual(
                        ok(c.request('window', view=view, lo=-10, hi=10)),
                        {'version': 2,
                         'intervals': [[-8, 2, 'YQ=='], [2, 6, ''], [6, 8, 'YQ==']]})
                    self.assertEqual(ok(c.request('apply', expected=2,
                                                   operations=[assign(10, 12, 'Yg==')]))['version'], 3)
                    self.assertEqual(ok(c.request('compact')), {'version': 3, 'generation': 2})
                    status = ok(c.request('status'))
                    self.assertTrue(status['protected'])
                    self.assertEqual(status['guard_generation'], 2)
                    self.assertEqual(status['guard_pages'], status['page_end'] // PAGE)
                self.assertEqual(server2.close(), 0, server2.log)
            except BaseException:
                server2.close(kill=True)
                raise

            server3 = Service(data, direct=True)
            try:
                with server3.client() as c:
                    status = ok(c.request('status'))
                    self.assertEqual((status['version'], status['generation']), (3, 2))
                    self.assertTrue(status['protected'])
                    view = ok(c.request('pin'))['view']
                    self.assertEqual(ok(c.request('point', view=view, x=11)),
                                     {'version': 3, 'tag': 'Yg=='})
                self.assertEqual(server3.close(), 0, server3.log)
            except BaseException:
                server3.close(kill=True)
                raise

    def test_formal_supervisor_cli_enable_and_repair(self):
        with tempfile.TemporaryDirectory(prefix='ism-rec-cli-') as td:
            data = Path(td) / 'data'
            server = Service(data)  # formal `interval_span_map serve` supervisor
            try:
                with server.client() as c:
                    self.assertEqual(ok(c.request('apply', expected=0,
                                                   operations=[assign(0, 4096, 'YQ==')]))['version'], 1)
                # The documented CLI path over TCP; under the inherited
                # socketpair diagnostic transport use the test worker client.
                address, local = server.connection()
                if local is None:
                    cli_args = command('-m', 'interval_span_map', 'client', '--port', address)
                    cli_kwargs = {}
                else:
                    cli_args = command('-m', 'tests.worker', 'client', local.fileno())
                    cli_kwargs = {'pass_fds': (local.fileno(),)}
                try:
                    cli = subprocess.run(
                        cli_args, input=json.dumps({'op': 'protect'}) + '\n',
                        capture_output=True, text=True, timeout=15, **cli_kwargs)
                finally:
                    if local is not None:
                        local.close()
                self.assertEqual(cli.returncode, 0, cli.stderr)
                reply = json.loads(cli.stdout.strip())
                self.assertTrue(reply['ok'], reply)
                self.assertEqual(reply['version'], 1)
                self.assertTrue((data / GUARD_NAME).exists())
                self.assertEqual(server.close(), 0, server.log)
            except BaseException:
                server.close(kill=True)
                raise

            head = root_head(data)
            self.assertEqual((head.generation, head.root, head.pages), (1, 1, 1))
            flip_bit(data, head.generation, head.root, offset=1024)
            recovered = Service(data)
            try:
                with recovered.client() as c:
                    status = ok(c.request('status'))
                    self.assertEqual(status['version'], 1)
                    self.assertEqual(status['recovery_repairs'], 1)
                    view = ok(c.request('pin'))['view']
                    self.assertEqual(ok(c.request('point', view=view, x=2048)),
                                     {'version': 1, 'tag': 'YQ=='})
                self.assertEqual(recovered.close(), 0, recovered.log)
            except BaseException:
                recovered.close(kill=True)
                raise


class SinglePageRecoveryTests(unittest.TestCase):
    def test_leaf_internal_and_unreachable_page(self):
        with tempfile.TemporaryDirectory(prefix='ism-rec-kind-') as td:
            golden = Path(td) / 'golden'
            model, version = build_golden(golden)
            head = root_head(golden)
            levels = page_levels(golden, head.generation)
            reachable = reachable_idents(golden, head)
            targets = {
                'leaf': next(ident for ident, level, _ in levels
                             if level == 0 and ident in reachable),
                'internal': next(ident for ident, level, _ in levels
                                 if level > 0 and ident in reachable),
                'dead': next(ident for ident, _, _ in levels if ident not in reachable),
            }
            self.assertGreater(len(levels), len(reachable), 'churn must orphan a committed page')

            for kind, target in targets.items():
                with self.subTest(kind=kind, target=target):
                    data = copy_golden(golden, td, f'case-{kind}')
                    flip_bit(data, head.generation, target, offset=3000)
                    repaired = Service(data, direct=True)
                    try:
                        with repaired.client() as c:
                            status = ok(c.request('status'))
                            self.assertEqual((status['version'], status['generation']),
                                             (version, head.generation))
                            self.assertEqual(status['recovery_repairs'], 1, status)
                            self.assertTrue(status['protected'])
                            view = ok(c.request('pin'))['view']
                            window = ok(c.request('window', view=view, lo=-100000, hi=100000))
                            self.assertEqual(window['version'], version)
                            self.assertEqual(window['intervals'],
                                             expected_window(model, -100000, 100000))
                            # A genuine gap returns null; the random 64-byte
                            # labels survive byte-for-byte through the repair.
                            self.assertEqual(ok(c.request('point', view=view, x=4096)),
                                             {'version': version, 'tag': None})
                            sample_j = 123
                            self.assertEqual(
                                ok(c.request('point', view=view, x=4 * sample_j)),
                                {'version': version,
                                 'tag': PRESET[sample_j + 512]['tag']})
                            # The mandated post-recovery batch: [4096,4100) empty label.
                            reply = ok(c.request('apply', expected=version,
                                                 operations=[assign(4096, 4100, '')]))
                            self.assertEqual(reply['version'], version + 1)
                            new_view = ok(c.request('pin'))['view']
                            self.assertEqual(ok(c.request('point', view=new_view, x=4096)),
                                             {'version': version + 1, 'tag': ''})
                            self.assertEqual(
                                ok(c.request('window', view=new_view, lo=4090, hi=4105))['intervals'],
                                [[4096, 4100, '']])
                        self.assertEqual(repaired.close(), 0, repaired.log)
                    except BaseException:
                        repaired.close(kill=True)
                        raise

                    # The repair was actually written to disk: the page is
                    # CRC-valid and re-encodes canonically to its bytes.
                    raw = (data / f'{head.generation}.pages').read_bytes()
                    page = raw[(target - 1) * PAGE:target * PAGE]
                    node = decode(page, head.generation, target)
                    self.assertEqual(encode(head.generation, target, node), page)

                    # Restart again: protection still holds and the new batch is durable.
                    again = Service(data, direct=True)
                    try:
                        with again.client() as c:
                            status = ok(c.request('status'))
                            self.assertEqual((status['version'], status['generation']),
                                             (version + 1, head.generation))
                            self.assertTrue(status['protected'])
                            self.assertEqual(status['recovery_repairs'], 0)
                            view = ok(c.request('pin'))['view']
                            self.assertEqual(ok(c.request('point', view=view, x=4096)),
                                             {'version': version + 1, 'tag': ''})
                            full_model = model + [assign(4096, 4100, '')]
                            window = ok(c.request('window', view=view, lo=-100000, hi=100000))
                            self.assertEqual(window['intervals'],
                                             expected_window(full_model, -100000, 100000))
                        self.assertEqual(again.close(), 0, again.log)
                    except BaseException:
                        again.close(kill=True)
                        raise


class RecoveryRefusalTests(unittest.TestCase):
    def test_damage_beyond_single_page_or_authority_refuses_unchanged(self):
        with tempfile.TemporaryDirectory(prefix='ism-rec-refuse-') as td:
            golden = Path(td) / 'golden'
            build_golden(golden)
            head = root_head(golden)
            levels = page_levels(golden, head.generation)
            cases = ('two_pages', 'wal', 'root', 'guard')
            for case in cases:
                with self.subTest(case=case):
                    data = copy_golden(golden, td, case)
                    if case == 'two_pages':
                        flip_bit(data, head.generation, levels[0][0], offset=100)
                        flip_bit(data, head.generation, levels[1][0], offset=3000, bit=2)
                    elif case == 'wal':
                        wal = data / f'{head.generation}.wal'
                        damaged = bytearray(wal.read_bytes())
                        damaged[-1] ^= 0x01
                        wal.write_bytes(damaged)
                    elif case == 'root':
                        root = data / 'ROOT'
                        damaged = bytearray(root.read_bytes())
                        damaged[-1] ^= 0xFF
                        root.write_bytes(damaged)
                    else:
                        guard = data / GUARD_NAME
                        damaged = bytearray(guard.read_bytes())
                        damaged[len(damaged) - 4 - 10] ^= 0x01
                        guard.write_bytes(damaged)
                    before = snapshot(data)
                    failed = Service(data, startup=False, direct=True)
                    code = failed.close(natural=True, seconds=10)
                    self.assertEqual(code, 1, failed.log)
                    self.assertIn('corrupt', failed.log['stderr'])
                    if case == 'two_pages':
                        self.assertIn('single-page recovery refuses', failed.log['stderr'])
                    self.assertEqual(snapshot(data), before)


class KillBoundaryRecoveryTests(unittest.TestCase):
    CASES = (
        ('write_wal_half', 'commit_wal_half', 'write'),
        ('write_page_half', 'commit_page_half', 'write'),
        ('write_before_publish', 'commit_before_publish', 'write'),
        ('compact_before_publish', 'compact_before_publish', 'compact'),
        ('write_after_publish', 'commit_after_publish', 'write'),
        ('compact_after_publish', 'compact_after_publish', 'compact'),
    )

    def test_sigkill_then_flip_restart_continue_and_reopen(self):
        with tempfile.TemporaryDirectory(prefix='ism-rec-kill-') as td:
            golden = Path(td) / 'golden'
            model, version = build_golden(golden)
            for index, (name, phase, kind) in enumerate(self.CASES):
                with self.subTest(case=name):
                    data = copy_golden(golden, td, name)
                    stalled = Service(data, direct=True, phase=phase)
                    try:
                        with stalled.client() as c:
                            if kind == 'compact':
                                request = {'op': 'compact'}
                            else:
                                request = {'op': 'apply', 'expected': version,
                                           'operations': [assign(90000, 90004, 'YQ==')]}
                            send(c.sock, request)
                            event = stalled.event(15)
                            self.assertEqual(event.get('phase'), phase, event)
                            self.assertEqual(stalled.close(kill=True), -signal.SIGKILL)
                    finally:
                        stalled.close(kill=True)

                    # The durable ROOT after the kill defines the effective state.
                    head = root_head(data)
                    published = phase.endswith('after_publish')
                    if kind == 'write':
                        eff_version = version + (1 if published else 0)
                        eff_model = model + ([assign(90000, 90004, 'YQ==')] if published else [])
                        self.assertEqual(head.generation, 2)
                    else:
                        eff_version = version
                        eff_model = model
                        self.assertEqual(head.generation, 2 + (1 if published else 0))
                    self.assertEqual(head.version, eff_version)

                    # Choose among pages guaranteed to belong to the durable
                    # ROOT head (a pre-publish kill may leave a longer tail
                    # that startup truncates away).
                    target = (1, head.root, head.pages)[index % 3]
                    self.assertLessEqual(target, head.pages)
                    flip_bit(data, head.generation, target, offset=100 + index * 50)

                    restarted = Service(data, direct=True)
                    try:
                        with restarted.client() as c:
                            status = ok(c.request('status'))
                            self.assertEqual((status['version'], status['generation']),
                                             (eff_version, head.generation), status)
                            self.assertEqual(status['recovery_repairs'], 1, status)
                            self.assertTrue(status['protected'])
                            view = ok(c.request('pin'))['view']
                            window = ok(c.request('window', view=view, lo=-100000, hi=100000))
                            self.assertEqual(window['version'], eff_version)
                            self.assertEqual(window['intervals'],
                                             expected_window(eff_model, -100000, 100000))
                            self.assertIsNone(
                                ok(c.request('point', view=view, x=4096))['tag'])
                            nxt = ok(c.request('apply', expected=eff_version,
                                               operations=[assign(95000, 95004, '')]))
                            self.assertEqual(nxt['version'], eff_version + 1)
                            next_view = ok(c.request('pin'))['view']
                            self.assertEqual(ok(c.request('point', view=next_view, x=95000)),
                                             {'version': eff_version + 1, 'tag': ''})
                            self.assertEqual(
                                ok(c.request('window', view=next_view, lo=94990, hi=95010))['intervals'],
                                [[95000, 95004, '']])
                        self.assertEqual(restarted.close(), 0, restarted.log)
                    except BaseException:
                        restarted.close(kill=True)
                        raise

                    again = Service(data, direct=True)
                    try:
                        with again.client() as c:
                            status = ok(c.request('status'))
                            self.assertEqual(status['version'], eff_version + 1)
                            self.assertTrue(status['protected'])
                            view = ok(c.request('pin'))['view']
                            self.assertEqual(ok(c.request('point', view=view, x=95000)),
                                             {'version': eff_version + 1, 'tag': ''})
                            full_model = eff_model + [assign(95000, 95004, '')]
                            window = ok(c.request('window', view=view, lo=-100000, hi=100000))
                            self.assertEqual(window['intervals'],
                                             expected_window(full_model, -100000, 100000))
                        self.assertEqual(again.close(), 0, again.log)
                    except BaseException:
                        again.close(kill=True)
                        raise


class RepairInterruptionTests(unittest.TestCase):
    def test_kill_during_repair_allows_second_recovery(self):
        with tempfile.TemporaryDirectory(prefix='ism-rec-repairkill-') as td:
            golden = Path(td) / 'golden'
            model, version = build_golden(golden)
            head = root_head(golden)
            for phase, offset in (('recovery_before_restore', 100),
                                  ('recovery_restore_half', 3000)):
                with self.subTest(phase=phase):
                    data = copy_golden(golden, td, phase)
                    flip_bit(data, head.generation, head.root, offset=offset)
                    stalled = Service(data, direct=True, phase=phase, startup=False)
                    try:
                        self.assertEqual(stalled.event(15), {'phase': phase})
                        self.assertEqual(stalled.close(kill=True), -signal.SIGKILL)
                    finally:
                        stalled.close(kill=True)

                    recovered = Service(data, direct=True)
                    try:
                        with recovered.client() as c:
                            status = ok(c.request('status'))
                            self.assertEqual((status['version'], status['generation']),
                                             (version, head.generation), status)
                            self.assertEqual(status['recovery_repairs'], 1, status)
                            view = ok(c.request('pin'))['view']
                            window = ok(c.request('window', view=view, lo=-100000, hi=100000))
                            self.assertEqual(window['intervals'],
                                             expected_window(model, -100000, 100000))
                            reply = ok(c.request('apply', expected=version,
                                                 operations=[assign(7777, 7781, '')]))
                            self.assertEqual(reply['version'], version + 1)
                        self.assertEqual(recovered.close(), 0, recovered.log)
                    except BaseException:
                        recovered.close(kill=True)
                        raise

                    again = Service(data, direct=True)
                    try:
                        with again.client() as c:
                            status = ok(c.request('status'))
                            self.assertEqual(status['version'], version + 1)
                            view = ok(c.request('pin'))['view']
                            self.assertEqual(ok(c.request('point', view=view, x=7777)),
                                             {'version': version + 1, 'tag': ''})
                        self.assertEqual(again.close(), 0, again.log)
                    except BaseException:
                        again.close(kill=True)
                        raise


if __name__ == '__main__':
    unittest.main()

"""Resumable segmented import: durability, isolation, and fixed workload acceptance."""
import base64
import hashlib
import json
import os
import signal
import tempfile
import threading
import time
import unittest
from pathlib import Path

from interval_span_map import Store
from interval_span_map.store import LOW, MAX_SHARDS
from tests.support import LOGS, Service, assign, expected_point, expected_window, ok

WINDOW = (0, 512)
SHARDS = 4


def tag(text):
    return base64.b64encode(text).decode()


def managed(directory):
    return sum(p.stat().st_size for p in Path(directory).iterdir() if p.is_file())


def digest(directory):
    return {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in Path(directory).iterdir()}


def preload(store):
    version = 0
    for j in range(-512, 512, 16):
        batch = [assign(4 * k, 4 * k + 2, 'YQ==' if k % 2 == 0 else 'Yg==') for k in range(j, j + 16)]
        version = store.apply(version, batch)['version']
    return version


def replacement():
    """The 128 replacement intervals, `j` ascending, even empty tag and odd `z`."""
    return [assign(4 * j, 4 * j + 3, '' if j % 2 == 0 else 'eg==') for j in range(128)]


def shards():
    plan = replacement()
    return [plan[i:i + 32] for i in range(0, len(plan), 32)]


def expected_model(history, lo, hi):
    return expected_window(history, lo, hi)


class ImportStoreTests(unittest.TestCase):
    def test_out_of_order_resume_conflict_and_publish(self):
        with tempfile.TemporaryDirectory() as data, Store(data) as store:
            version = preload(store)
            self.assertEqual(version, 64)
            owner = object()
            old = store.pin(owner)['view']
            plan = shards()
            import_id = store.import_begin({'lo': WINDOW[0], 'hi': WINDOW[1]}, SHARDS)['import']
            for index in (2, 0, 3, 1):
                reply = store.import_put(import_id, index, plan[index])
                self.assertEqual(reply['confirmed'], sorted({2, 0, 3, 1} & set(reply['confirmed'])))
            # Duplicate with identical content confirms again without adding a shard.
            self.assertEqual(store.import_put(import_id, 0, plan[0])['confirmed'], [0, 1, 2, 3])
            self.assertEqual(store.import_state(import_id)['pending'], SHARDS)
            # Different content conflicts and the original survives.
            with self.assertRaises(Exception) as conflict:
                store.import_put(import_id, 0, [assign(0, 4, 'eg==')])
            self.assertIn('conflict', type(conflict.exception).__name__.lower())
            self.assertEqual(store.import_state(import_id)['confirmed'], [0, 1, 2, 3])
            # A stale version conflicts; the complete list still publishes at the new one.
            store.apply(64, [assign(2048, 2050, tag(b'c'))])
            with self.assertRaises(Exception):
                store.import_publish(import_id, 64)
            result = store.import_publish(import_id, 65)
            self.assertEqual(result['version'], 66)
            # Consumed: a second publish is rejected.
            with self.assertRaises(Exception):
                store.import_publish(import_id, 66)
            # The pinned old view still answers its full pre-import window.
            self.assertEqual(store.window(owner, old, 0, 512),
                             {'version': 64, 'intervals': expected_model(
                                 [item for j in range(-512, 512, 16)
                                  for item in [assign(4 * k, 4 * k + 2, 'YQ==' if k % 2 == 0 else 'Yg==')
                                               for k in range(j, j + 16)]], 0, 512)})
            new = store.pin(owner)['view']
            expected = expected_window(replacement(), 0, 512)
            # Window is fully replaced: every listed interval, no old tags.
            self.assertEqual(store.window(owner, new, 0, 512), {'version': 66, 'intervals': expected})
            self.assertFalse(any(entry[2] in ('YQ==', 'Yg==') for entry in expected))
            self.assertEqual(store.window(owner, new, 2048, 2050),
                             {'version': 66, 'intervals': [[2048, 2050, 'Yw==']]})
            self.assertFalse((Path(data) / ('import-%s.room' % import_id)).exists())

    def test_incomplete_illegal_overlap_and_capacity_preserve_state(self):
        with tempfile.TemporaryDirectory() as data, Store(data) as store:
            import_id = store.import_begin({'lo': 0, 'hi': 64}, 2)['import']
            store.import_put(import_id, 0, [assign(0, 4)])
            status = store.status()
            room = Path(data) / ('import-%s.room' % import_id)
            size = room.stat().st_size
            # Missing shard: publish fails and the confirmed shard remains.
            with self.assertRaises(Exception) as missing:
                store.import_publish(import_id, 0)
            self.assertIn('incomplete', str(missing.exception))
            self.assertEqual(store.import_state(import_id)['confirmed'], [0])
            self.assertEqual(store.status()['version'], status['version'])
            # Illegal shards leave status and staging intact.
            for bad in ([{'op': 'apply', 'lo': 0, 'hi': 1}],
                        [assign(1.0, 2.0)],
                        [assign(0, 70)],
                        [assign(1, 1)],
                        [assign(i, i + 1) for i in range(64, 96)]):
                with self.assertRaises(Exception):
                    store.import_put(import_id, 1, bad)
                self.assertEqual(room.stat().st_size, size)
                self.assertEqual(store.import_state(import_id)['confirmed'], [0])
                self.assertEqual(store.status()['version'], status['version'])
            # Cross-shard overlap is detected only at publish and keeps the shards.
            store.import_put(import_id, 1, [assign(2, 8)])
            with self.assertRaises(Exception) as overlap:
                store.import_publish(import_id, 0)
            self.assertIn('overlap', str(overlap.exception))
            self.assertEqual(store.import_state(import_id)['confirmed'], [0, 1])
            self.assertEqual(store.status()['version'], status['version'])
            # Cancel releases the staging room.
            store.import_cancel(import_id)
            self.assertFalse(room.exists())
            with self.assertRaises(Exception):
                store.import_cancel(import_id)
            self.assertEqual(store.status()['version'], status['version'])

    def test_capacity_rejection_keeps_shards_and_graph(self):
        from interval_span_map.store import Limits
        with tempfile.TemporaryDirectory() as data:
            limits = Limits(intervals=8)
            with Store(data, limits) as store:
                # Eight live intervals sit outside the window the import replaces.
                store.apply(0, [assign(100 + 10 * i, 102 + 10 * i) for i in range(8)])
                import_id = store.import_begin({'lo': 0, 'hi': 64}, 2)['import']
                store.import_put(import_id, 0, [assign(0, 4)])
                store.import_put(import_id, 1, [assign(10, 14)])
                status = store.status()
                with self.assertRaises(Exception) as cap:
                    store.import_publish(import_id, 1)
                self.assertIn('capacity', type(cap.exception).__name__.lower())
                self.assertEqual(store.import_state(import_id)['confirmed'], [0, 1])
                self.assertEqual(store.status()['version'], status['version'])
                self.assertEqual(store.status()['intervals'], status['intervals'])
                self.assertTrue((Path(data) / ('import-%s.room' % import_id)).exists())

    def test_adjacency_merges_across_shards_and_window_edges(self):
        with tempfile.TemporaryDirectory() as data, Store(data) as store:
            store.apply(0, [assign(40, 44, 'eg==').copy() | {'tag': 'eg=='} if False else
                            {'op': 'assign', 'lo': 40, 'hi': 44, 'tag': 'eg=='},
                            {'op': 'assign', 'lo': -8, 'hi': -4, 'tag': 'eg=='}])
            import_id = store.import_begin({'lo': 0, 'hi': 40}, 2)['import']
            store.import_put(import_id, 0, [{'op': 'assign', 'lo': 0, 'hi': 4, 'tag': 'eg=='},
                                            {'op': 'assign', 'lo': 4, 'hi': 8, 'tag': 'eg=='},
                                            {'op': 'assign', 'lo': 10, 'hi': 12, 'tag': ''},
                                            {'op': 'assign', 'lo': 14, 'hi': 16, 'tag': 'eQ=='}])
            store.import_put(import_id, 1, [{'op': 'assign', 'lo': 16, 'hi': 18, 'tag': 'eQ=='},
                                            {'op': 'assign', 'lo': 36, 'hi': 40, 'tag': 'eg=='}])
            store.import_publish(import_id, 1)
            owner = object()
            view = store.pin(owner)['view']
            # Adjacent same-tag merges within a shard, across shards and across the
            # right window edge; an empty tag stays a value distinct from a gap.
            self.assertEqual(store.window(owner, view, -10, 50),
                             {'version': 2, 'intervals': [[-8, -4, 'eg=='], [0, 8, 'eg=='],
                                                          [10, 12, ''], [14, 18, 'eQ=='],
                                                          [36, 44, 'eg==']]})

    def test_window_outside_kept_and_gaps_become_real(self):
        with tempfile.TemporaryDirectory() as data, Store(data) as store:
            store.apply(0, [{'op': 'assign', 'lo': -40, 'hi': -10, 'tag': 'YQ=='},
                            {'op': 'assign', 'lo': 600, 'hi': 610, 'tag': 'YQ=='}])
            import_id = store.import_begin({'lo': 0, 'hi': 16}, 1)['import']
            store.import_put(import_id, 0, [{'op': 'assign', 'lo': 0, 'hi': 4, 'tag': 'eg=='},
                                            {'op': 'assign', 'lo': 8, 'hi': 12, 'tag': 'eg=='}])
            store.import_publish(import_id, 1)
            owner = object()
            view = store.pin(owner)['view']
            expected = [[-40, -10, 'YQ=='], [0, 4, 'eg=='], [8, 12, 'eg=='], [600, 610, 'YQ==']]
            self.assertEqual(store.window(owner, view, -100, 700), {'version': 2, 'intervals': expected})
            # [4,8) and [12,16) were in-window but unlisted, so they are gaps.
            self.assertIsNone(store.point(owner, view, 6)['tag'])
            self.assertEqual(store.point(owner, view, 0)['tag'], 'eg==')


class ImportServiceTests(unittest.TestCase):
    def test_three_client_scenario_and_budget(self):
        data = tempfile.mkdtemp()
        server = Service(data, direct=True)
        try:
            with server.client() as control:
                version = 0
                for j in range(-512, 512, 16):
                    batch = [assign(4 * k, 4 * k + 2, 'YQ==' if k % 2 == 0 else 'Yg==') for k in range(j, j + 16)]
                    version = ok(control.request('apply', expected=version, operations=batch))['version']
                self.assertEqual(version, 64)
                initial = ok(control.request('status'))
                base = managed(data)
            plan = shards()
            peaks = [base]
            with server.client() as uploader, server.client() as reader, server.client() as writer:
                view = ok(reader.request('pin'))['view']
                begin = ok(uploader.request('import_begin', window={'lo': 0, 'hi': 512}, shards=4))
                import_id = begin['import']
                for index in (2, 0):
                    ok(uploader.request('import_put', **{'import': import_id, 'index': index,
                                                         'intervals': plan[index]}))
                    peaks.append(managed(data))
                # A pinned view answers the full old window mid-import.
                old_mid = ok(reader.request('window', view=view, lo=0, hi=512))
                self.assertEqual(old_mid['version'], 64)
                uploader.sock.close()
                with server.client() as resumed:
                    # Same import on a fresh connection; resend 0 and read confirmations.
                    resent = ok(resumed.request('import_put', **{'import': import_id, 'index': 0,
                                                                 'intervals': plan[0]}))
                    self.assertEqual(resent['confirmed'], [0, 2])
                    state = ok(resumed.request('import_check', **{'import': import_id}))
                    self.assertEqual(state['confirmed'], [0, 2])
                    peaks.append(managed(data))
                    # A normal writer advances to 65 while the import is in flight.
                    self.assertEqual(ok(writer.request('apply', expected=64,
                                                       operations=[assign(2048, 2050, 'Yw==')]))['version'], 65)
                    peaks.append(managed(data))
                    # A stale version conflicts; shards survive for the retry.
                    stale = resumed.request('import_publish', **{'import': import_id, 'expected': 64})
                    self.assertEqual(stale['error'], 'conflict')
                    self.assertEqual(ok(resumed.request('import_check', **{'import': import_id}))['confirmed'],
                                     [0, 2])
                    for index in (3, 1):
                        ok(resumed.request('import_put', **{'import': import_id, 'index': index,
                                                             'intervals': plan[index]}))
                        peaks.append(managed(data))
                    published = ok(resumed.request('import_publish', **{'import': import_id, 'expected': 65}))
                    self.assertEqual(published['version'], 66)
                    peaks.append(managed(data))
                    self.assertEqual(resumed.request('import_publish', **{'import': import_id,
                                                                          'expected': 66})['error'],
                                     'import_unknown')
                # Old pinned view is unchanged; a fresh view sees the full replacement.
                self.assertEqual(ok(reader.request('window', view=view, lo=0, hi=512))['version'], 64)
                with server.client() as fresh:
                    newview = ok(fresh.request('pin'))['view']
                    self.assertEqual(ok(fresh.request('window', view=newview, lo=0, hi=512)),
                                     {'version': 66, 'intervals': expected_window(replacement(), 0, 512)})
                    self.assertEqual(ok(fresh.request('window', view=newview, lo=2048, hi=2050)),
                                     {'version': 66, 'intervals': [[2048, 2050, 'Yw==']]})
            # Growth from before the import to the version-66 publish response.
            self.assertLessEqual(max(peaks) - base, 131072)
            with server.client() as control:
                status = ok(control.request('status'))
                self.assertEqual(status['version'], 66)
                self.assertFalse((Path(data) / ('import-%s.room' % import_id)).exists())
        finally:
            code = server.close()
        self.assertEqual(code, 0)
        LOGS.append({'scenario': 'segmented-import', 'peak_delta': max(peaks) - base})

    def test_invalid_shard_leaves_existing_import(self):
        with tempfile.TemporaryDirectory() as directory, Store(directory) as store:
            import_id = store.import_begin({'lo': 0, 'hi': 64}, 2)['import']
            before = store.status()
            # A shard above the 32-interval cap is rejected before any staging write.
            with self.assertRaises(Exception) as bad:
                store.import_put(import_id, 0, [assign(i, i + 1, 'eg==') for i in range(33)])
            self.assertEqual(type(bad.exception).__name__, 'RequestError')
            self.assertEqual(store.status()['version'], before['version'])
            self.assertEqual(store.import_state(import_id)['confirmed'], [])

    def test_kill_after_shard_confirmed_resumes(self):
        data = tempfile.mkdtemp()
        plan = shards()
        with Service(data) as first, first.client() as c:
            version = 0
            for j in range(-512, 512, 16):
                batch = [assign(4 * k, 4 * k + 2, 'YQ==' if k % 2 == 0 else 'Yg==') for k in range(j, j + 16)]
                version = ok(c.request('apply', expected=version, operations=batch))['version']
            import_id = ok(c.request('import_begin', window={'lo': 0, 'hi': 512}, shards=4))['import']
            ok(c.request('import_put', **{'import': import_id, 'index': 2, 'intervals': plan[2]}))
            ok(c.request('import_put', **{'import': import_id, 'index': 0, 'intervals': plan[0]}))
            self.assertEqual(ok(c.request('import_check', **{'import': import_id}))['confirmed'], [0, 2])
        with Service(data) as restarted, restarted.client() as c:
            self.assertEqual(ok(c.request('import_check', **{'import': import_id}))['confirmed'], [0, 2])
            for index in (3, 1):
                ok(c.request('import_put', **{'import': import_id, 'index': index, 'intervals': plan[index]}))
            self.assertEqual(ok(c.request('import_check', **{'import': import_id}))['confirmed'], [0, 1, 2, 3])
            later = ok(c.request('apply', expected=64, operations=[assign(2048, 2050, 'Yw==')]))['version']
            self.assertEqual(later, 65)
            self.assertEqual(ok(c.request('import_publish', **{'import': import_id, 'expected': 65}))['version'], 66)
            view = ok(c.request('pin'))['view']
            self.assertEqual(ok(c.request('window', view=view, lo=0, hi=512)),
                             {'version': 66, 'intervals': expected_window(replacement(), 0, 512)})
        with Service(data) as third, third.client() as c:
            view = ok(c.request('pin'))['view']
            self.assertEqual(ok(c.request('window', view=view, lo=0, hi=512))['version'], 66)

    def test_kill_before_commit_keeps_window_and_republishable_list(self):
        data = tempfile.mkdtemp()
        plan = shards()
        with Service(data) as first, first.client() as c:
            version = 0
            for j in range(-512, 512, 16):
                batch = [assign(4 * k, 4 * k + 2, 'YQ==' if k % 2 == 0 else 'Yg==') for k in range(j, j + 16)]
                version = ok(c.request('apply', expected=version, operations=batch))['version']
        server = Service(data, direct=True, phase='import_before_commit')
        try:
            with server.client() as c:
                import_id = ok(c.request('import_begin', window={'lo': 0, 'hi': 512}, shards=4))['import']
                for index in range(4):
                    ok(c.request('import_put', **{'import': import_id, 'index': index, 'intervals': plan[index]}))
                from interval_span_map.service import send
                send(c.sock, {'op': 'import_publish', 'import': import_id, 'expected': 64})
                self.assertEqual(server.event()['phase'], 'import_before_commit')
                self.assertEqual(server.close(kill=True), -signal.SIGKILL)
        finally:
            server.close(kill=True)
        with Service(data) as restarted, restarted.client() as c:
            self.assertEqual(ok(c.request('status'))['version'], 64)
            self.assertEqual(ok(c.request('import_check', **{'import': import_id}))['confirmed'], [0, 1, 2, 3])
            view = ok(c.request('pin'))['view']
            self.assertEqual(ok(c.request('window', view=view, lo=0, hi=512))['version'], 64)
            self.assertEqual(ok(c.request('apply', expected=64, operations=[assign(2048, 2050, 'Yw==')]))['version'], 65)
            self.assertEqual(ok(c.request('import_publish', **{'import': import_id, 'expected': 65}))['version'], 66)
            newer = ok(c.request('pin'))['view']
            self.assertEqual(ok(c.request('window', view=newer, lo=0, hi=512)),
                             {'version': 66, 'intervals': expected_window(replacement(), 0, 512)})
        with Service(data) as third, third.client() as c:
            view = ok(c.request('pin'))['view']
            self.assertEqual(ok(c.request('window', view=view, lo=0, hi=512))['version'], 66)

    def test_kill_after_durable_publish_consumes_token(self):
        data = tempfile.mkdtemp()
        plan = shards()
        with Service(data) as first, first.client() as c:
            version = 0
            for j in range(-512, 512, 16):
                batch = [assign(4 * k, 4 * k + 2, 'YQ==' if k % 2 == 0 else 'Yg==') for k in range(j, j + 16)]
                version = ok(c.request('apply', expected=version, operations=batch))['version']
            import_id = ok(c.request('import_begin', window={'lo': 0, 'hi': 512}, shards=4))['import']
            for index in range(4):
                ok(c.request('import_put', **{'import': import_id, 'index': index, 'intervals': plan[index]}))
        # Commit lands, then the reply is withheld and the process is killed.
        server = Service(data, direct=True, phase='commit_after_publish')
        try:
            with server.client() as c:
                from interval_span_map.service import send
                send(c.sock, {'op': 'import_publish', 'import': import_id, 'expected': 64})
                self.assertEqual(server.event()['phase'], 'commit_after_publish')
                self.assertEqual(server.close(kill=True), -signal.SIGKILL)
        finally:
            server.close(kill=True)
        with Service(data) as restarted, restarted.client() as c:
            self.assertEqual(ok(c.request('status'))['version'], 65)
            self.assertEqual(c.request('import_check', **{'import': import_id})['error'], 'import_unknown')
            self.assertEqual(c.request('import_publish', **{'import': import_id, 'expected': 65})['error'],
                             'import_unknown')
            view = ok(c.request('pin'))['view']
            self.assertEqual(ok(c.request('window', view=view, lo=0, hi=512)),
                             {'version': 65, 'intervals': expected_window(replacement(), 0, 512)})
            self.assertEqual(ok(c.request('apply', expected=65, operations=[assign(2048, 2050, 'Yw==')]))['version'], 66)
        with Service(data) as third, third.client() as c:
            view = ok(c.request('pin'))['view']
            self.assertEqual(ok(c.request('window', view=view, lo=0, hi=512))['version'], 66)


if __name__ == '__main__':
    unittest.main()

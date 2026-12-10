"""Regression tests for scope-protected commits (``scoped_apply``).

Covers the conflict rule and its boundaries, the 32-batch base lookback,
write-footprint semantics (restore / same-batch undo / same-tag write),
protocol aliases and validation, serialization between competing
connections, old-directory opening, and SIGKILL/compaction-interruption
recovery with conflict-judgment continuity across restarts.
"""
import concurrent.futures
import signal
import tempfile
import threading
import time
import unittest
from pathlib import Path

from interval_span_map import Store
from interval_span_map.service import send
from interval_span_map.store import Conflict, Limits, RequestError, StaleBase
from tests.support import Service, assign, clear, ok


class ScopeSemanticsTests(unittest.TestCase):
    def test_conflict_adjacency_restore_undo_and_same_tag(self):
        with tempfile.TemporaryDirectory() as data, Store(data) as store:
            owner = object()
            # v1 writes [0, 10) with the empty label.
            self.assertEqual(store.apply(0, [assign(0, 10)])['version'], 1)
            # A non-empty assign that writes the very same label still counts.
            self.assertEqual(store.apply(1, [assign(0, 10, '')])['version'], 2)
            with self.assertRaises(Conflict):
                store.scoped_apply(1, [{'lo': 0, 'hi': 10}], [assign(900, 901)])
            # Clear then restore the original label: the write history remains.
            self.assertEqual(store.apply(2, [clear(0, 10)])['version'], 3)
            self.assertEqual(store.apply(3, [assign(0, 10, '')])['version'], 4)
            pin = store.pin(owner)['view']
            self.assertEqual(store.point(owner, pin, 5),
                             {'version': 4, 'tag': ''})
            store.release(owner, pin)
            with self.assertRaises(Conflict):
                store.scoped_apply(2, [{'lo': 0, 'hi': 10}], [assign(900, 901)])

            # Endpoint-only contact is allowed when the base is current.
            reply = store.scoped_apply(4, [{'lo': 10, 'hi': 20}], [assign(10, 20, 'YQ==')])
            self.assertEqual(reply['version'], 5)
            # Guard touching the newly written [10,20) interior conflicts.
            with self.assertRaises(Conflict):
                store.scoped_apply(4, [{'lo': 15, 'hi': 16}], [assign(901, 902)])
            # Endpoint contact with [10,20) on the other side is allowed.
            self.assertEqual(
                store.scoped_apply(5, [{'lo': 20, 'hi': 30}], [assign(20, 30, 'Yg==')])['version'], 6)

            # Same batch change-then-restore still records the touched span.
            self.assertEqual(store.apply(6, [assign(40, 50, 'Yg=='), clear(40, 50)])['version'], 7)
            with self.assertRaises(Conflict):
                store.scoped_apply(6, [{'lo': 40, 'hi': 50}], [assign(902, 903)])

            # Empty operations validate and advance, but their empty spans
            # never block a guard over the coordinates they merely named.
            self.assertEqual(store.apply(7, [assign(100, 100), clear(200, 200)])['version'], 8)
            reply = store.scoped_apply(8, [{'lo': 100, 'hi': 200}], [assign(300, 301)])
            self.assertEqual(reply['version'], 9)
            self.assertEqual(store.footprints[8], [])

    def test_lookback_exactly_32_and_33_batches(self):
        with tempfile.TemporaryDirectory() as data, Store(data) as store:
            # 32 ordinary batches after base 0, each writing a distant window.
            for i in range(32):
                self.assertEqual(store.apply(i, [assign(1000 + i * 10, 1004 + i * 10)])['version'], i + 1)
            self.assertEqual(store.head.version, 32)
            # Exactly 32 batches behind: usable; guard far from all footprints.
            reply = store.scoped_apply(0, [{'lo': 9000, 'hi': 9010}], [assign(9000, 9004)])
            self.assertEqual(reply['version'], 33)
            # One more ordinary batch makes base 0 exactly 33 behind.
            self.assertEqual(store.apply(33, [assign(5000, 5001)])['version'], 34)
            with self.assertRaises(StaleBase) as caught:
                store.scoped_apply(0, [], [assign(9002, 9003)])
            self.assertEqual(caught.exception.code, 'stale')
            # A base one batch behind always works via the contiguous record.
            reply = store.scoped_apply(33, [{'lo': 9100, 'hi': 9110}], [assign(9100, 9101)])
            self.assertEqual(reply['version'], 35)

    def test_future_and_invalid_parameters_are_rejected(self):
        with tempfile.TemporaryDirectory() as data, Store(data) as store:
            store.apply(0, [assign(0, 1)])
            for bad_base in (-1, 1.0, True, '1', 2):
                with self.assertRaises(RequestError):
                    store.scoped_apply(bad_base, [], [assign(2, 3)])
            for bad_guards in (
                [{'lo': 1, 'hi': 1}], [{'lo': 2, 'hi': 1}], [{'lo': 1}],
                'not-a-list', [{'lo': 1, 'hi': 2}] * 17, [1, 2],
            ):
                with self.assertRaises(RequestError):
                    store.scoped_apply(1, bad_guards, [assign(2, 3)])
            for bad_ops in ([], [{'op': 'nope', 'lo': 1, 'hi': 2}],
                            [{'op': 'assign', 'lo': 1, 'hi': 2, 'tag': 'AB=='}],
                            [assign(2, 1)]):
                with self.assertRaises(RequestError):
                    store.scoped_apply(1, [], bad_ops)
            # Nothing advanced and the usable base is untouched.
            self.assertEqual(store.status()['version'], 1)
            self.assertEqual(store.scoped_apply(1, [], [assign(4, 5)])['version'], 2)

    def test_rejections_keep_base_usable_and_history_intact(self):
        with tempfile.TemporaryDirectory() as data:
            with Store(data, limits=Limits(intervals=2)) as store:
                # One batch carrying two live intervals fills the tiny limit.
                store.apply(0, [assign(0, 1), assign(2, 3)])
                self.assertEqual(store.head.version, 1)
                # Conflict against the batch's footprint (base 0).
                with self.assertRaises(Conflict):
                    store.scoped_apply(0, [{'lo': 0, 'hi': 1}], [assign(9, 9)])
                # Invalid parameter does not mutate.
                with self.assertRaises(RequestError):
                    store.scoped_apply(1, [{'lo': 0, 'hi': 0}], [assign(9, 9)])
                # Capacity rejection happens while building the candidate, before
                # persistence; the graph and base remain unchanged.
                with self.assertRaises(Exception):
                    store.scoped_apply(1, [], [assign(10, 11), assign(12, 13), assign(14, 15)])
                self.assertEqual(store.head.version, 1)
                # A same-count overwrite is accepted and advances exactly one.
                reply = store.scoped_apply(1, [{'lo': 0, 'hi': 1}], [assign(0, 1, 'YQ==')])
                self.assertEqual(reply['version'], 2)
                self.assertEqual(store.footprints[2], [(0, 1)])
            with Store(data) as reopened:
                self.assertEqual(reopened.head.version, 2)
                self.assertEqual(reopened.footprints.get(2), [(0, 1)])

    def test_old_format_directory_opens_and_starts_at_open_version(self):
        with tempfile.TemporaryDirectory() as data:
            with Store(data) as store:
                for i in range(5):
                    store.apply(i, [assign(i * 4, i * 4 + 2, 'YQ==')])
                journal = Path(data) / 'HIST'
                self.assertTrue(journal.exists())
                journal.unlink()  # Simulate a directory written by the old format.
            with Store(data) as old_format:
                status = old_format.status()
                self.assertEqual(status['version'], 5)
                self.assertEqual(status['scope_history'], 0)
                # The open-time version is a valid base; earlier history is not backfilled.
                self.assertEqual(old_format.scoped_apply(5, [], [assign(900, 901)])['version'], 6)
                with self.assertRaises(StaleBase):
                    old_format.scoped_apply(4, [], [assign(902, 903)])
                # New commits now build continuous history again.
                self.assertEqual(old_format.scoped_apply(6, [], [assign(904, 905)])['version'], 7)
            with Store(data) as reopened:
                self.assertEqual(reopened.footprints.get(6), [(900, 901)])
                self.assertEqual(reopened.footprints.get(7), [(904, 905)])


class ProtocolTests(unittest.TestCase):
    def test_wire_op_aliases_fields_and_validation(self):
        with tempfile.TemporaryDirectory() as data, Service(data, direct=True) as server, \
                server.client() as c:
            self.assertEqual(ok(c.request('apply', expected=0, operations=[assign(0, 10)]))['version'], 1)
            # Canonical name with omitted guards.
            r = c.request('scoped_apply', base=1, operations=[assign(100, 101)])
            self.assertTrue(r.get('ok'), r)
            self.assertEqual(r['version'], 2)
            # Alias op + alias field names + windows as [lo, hi] pairs.
            r = c.request('apply_scoped', base_version=2, windows=[[200, 210]],
                          operations=[assign(200, 204, 'YQ==')])
            self.assertTrue(r.get('ok'), r)
            self.assertEqual(r['version'], 3)
            # Bare commit alias with expected/base and dict guards.
            r = c.request('commit', expected=3, guards=[{'lo': 300, 'hi': 310}],
                          operations=[assign(300, 302, 'Yg==')])
            self.assertTrue(r.get('ok'), r)
            self.assertEqual(r['version'], 4)
            # Unknown field and missing operations are invalid.
            self.assertEqual(c.request('scoped_apply', base=4, operations=[assign(1, 2)],
                                       surprise=1)['error'], 'invalid')
            self.assertEqual(c.request('scoped_apply', base=4)['error'], 'invalid')
            self.assertEqual(c.request('scoped_apply', base=4, guards=[{'lo': 1, 'hi': 1}],
                                       operations=[assign(1, 2)])['error'], 'invalid')
            # Conflict envelope uses the dedicated code and leaves version.
            reply = c.request('scoped_apply', base=1, guards=[{'lo': 100, 'hi': 101}],
                              operations=[assign(900, 901)])
            self.assertEqual(reply['error'], 'conflict', reply)
            self.assertEqual(ok(c.request('status'))['version'], 4)
            # Grow to 34 batches so base 0 is exactly 34 behind -> stale.
            version = 4
            for i in range(30):
                version = ok(c.request('apply', expected=version,
                                      operations=[assign(1000 + i, 1001 + i)]))['version']
            self.assertEqual(version, 34)
            reply = c.request('scoped_apply', base=0, guards=[], operations=[assign(900, 901)])
            self.assertEqual(reply['error'], 'stale', reply)
            self.assertIn('reread', reply['message'].lower())
            # Future base is an illegal request.
            self.assertEqual(c.request('scoped_apply', base=99, guards=[],
                                       operations=[assign(1, 2)])['error'], 'invalid')

    def test_competing_connections_one_conflicts(self):
        with tempfile.TemporaryDirectory() as data, Service(data, direct=True) as server:
            with server.client() as setup:
                ok(setup.request('apply', expected=0, operations=[assign(0, 100)]))
            gate = threading.Barrier(2, timeout=5)

            def contend():
                with server.client() as client:
                    gate.wait()
                    # Both contenders target the very same address with the
                    # same base; the later decision must see the first commit.
                    return client.request('scoped_apply', base=1,
                                         guards=[{'lo': 50, 'hi': 60}],
                                         operations=[assign(50, 60, 'YQ==')])

            with concurrent.futures.ThreadPoolExecutor(2) as pool:
                replies = list(pool.map(lambda _: contend(), range(2)))
            self.assertCountEqual([r.get('error') for r in replies], [None, 'conflict'], replies)
            with server.client() as c:
                self.assertEqual(ok(c.request('status'))['version'], 2)
                view = ok(c.request('pin'))['view']
                self.assertEqual(ok(c.request('window', view=view, lo=50, hi=60))
                                 ['intervals'], [[50, 60, 'YQ==']])
                # Base 1 predates the winner: its footprint now blocks the range.
                follow = c.request('scoped_apply', base=1,
                                   guards=[{'lo': 50, 'hi': 60}],
                                   operations=[assign(80, 81)])
                self.assertEqual(follow['error'], 'conflict', follow)


class RecoveryKillTests(unittest.TestCase):
    def _setup(self, data):
        with Service(data, direct=True) as first, first.client() as c:
            ok(c.request('apply', expected=0, operations=[assign(0, 100, 'YQ==')]))
        return data

    def _kill_at(self, data, phase, request):
        server = Service(data, direct=True, phase=phase)
        try:
            with server.client() as c:
                send(c.sock, request)
                self.assertEqual(server.event(10)['phase'], phase)
                self.assertEqual(server.close(kill=True), -signal.SIGKILL)
        finally:
            server.close(kill=True)

    def test_scoped_kill_before_and_after_durable(self):
        range_window = [{'lo': 500, 'hi': 600}]
        for boundary in ('commit_before_publish', 'commit_after_publish'):
            with self.subTest(boundary=boundary), tempfile.TemporaryDirectory() as tmp:
                data = self._setup(tmp)
                after_durable = boundary == 'commit_after_publish'
                request = {'op': 'scoped_apply', 'base': 1, 'guards': range_window,
                           'operations': [assign(500, 600, 'YQ==')]}
                self._kill_at(data, boundary, request)

                # First restart: recovered graph and conflict judgment.
                with Service(data, direct=True) as restarted, restarted.client() as c:
                    status = ok(c.request('status'))
                    self.assertEqual((status['version'], status['generation']),
                                     (2 if after_durable else 1, 1))
                    view = ok(c.request('pin'))['view']
                    window = ok(c.request('window', view=view, lo=490, hi=610))['intervals']
                    if after_durable:
                        self.assertEqual(window, [[500, 600, 'YQ==']])
                        probe = c.request('scoped_apply', base=1, guards=range_window,
                                          operations=[assign(9000, 9001)])
                        self.assertEqual(probe['error'], 'conflict', probe)
                        commit = ok(c.request('scoped_apply', base=2,
                                              guards=[{'lo': 8000, 'hi': 8010}],
                                              operations=[assign(8000, 8004, 'Yg==')]))
                        self.assertEqual(commit['version'], 3)
                        view = ok(c.request('pin'))['view']
                        self.assertEqual(ok(c.request('window', view=view, lo=8000, hi=8010))
                                         ['intervals'], [[8000, 8004, 'Yg==']])
                    else:
                        self.assertEqual(window, [])
                        # The pre-durable kill left nothing: retry the revision.
                        retry = ok(c.request('scoped_apply', base=1, guards=range_window,
                                             operations=[assign(500, 600, 'YQ==')]))
                        self.assertEqual(retry['version'], 2)
                        view = ok(c.request('pin'))['view']
                        self.assertEqual(ok(c.request('window', view=view, lo=490, hi=610))
                                         ['intervals'], [[500, 600, 'YQ==']])
                        # The retried batch's footprint now blocks the range.
                        follow = c.request('scoped_apply', base=1, guards=range_window,
                                           operations=[assign(9000, 9001)])
                        self.assertEqual(follow['error'], 'conflict', follow)

                # Second restart: everything (including conflict judgments) persists.
                with Service(data, direct=True) as again, again.client() as c:
                    status = ok(c.request('status'))
                    self.assertEqual(status['version'], 3 if after_durable else 2)
                    view = ok(c.request('pin'))['view']
                    self.assertEqual(ok(c.request('window', view=view, lo=490, hi=610))
                                     ['intervals'], [[500, 600, 'YQ==']])
                    probe = c.request('scoped_apply', base=1, guards=range_window,
                                      operations=[assign(9000, 9001)])
                    self.assertEqual(probe['error'], 'conflict', probe)
                    if after_durable:
                        self.assertEqual(ok(c.request('window', view=view, lo=8000, hi=8010))
                                         ['intervals'], [[8000, 8004, 'Yg==']])

    def test_compaction_kill_preserves_base_and_conflict(self):
        guard = [{'lo': 1000, 'hi': 2000}]
        for boundary in ('compact_before_publish', 'compact_after_publish'):
            with self.subTest(boundary=boundary), tempfile.TemporaryDirectory() as tmp:
                data = tmp
                with Service(data, direct=True) as first, first.client() as c:
                    ok(c.request('apply', expected=0, operations=[assign(0, 100, 'YQ==')]))
                    committed = ok(c.request('scoped_apply', base=1, guards=guard,
                                             operations=[assign(1000, 2000, 'YQ==')]))
                    self.assertEqual(committed['version'], 2)
                    probe = c.request('scoped_apply', base=1, guards=guard,
                                      operations=[assign(9000, 9001)])
                    self.assertEqual(probe['error'], 'conflict', probe)
                self._kill_at(data, boundary, {'op': 'compact'})
                after = boundary == 'compact_after_publish'
                with Service(data, direct=True) as restarted, restarted.client() as c:
                    status = ok(c.request('status'))
                    self.assertEqual((status['version'], status['generation']),
                                     (2, 2 if after else 1))
                    self.assertGreaterEqual(status['scope_history'], 2)
                    # Same base and same conflict result across the interrupted重整.
                    probe = c.request('scoped_apply', base=1, guards=guard,
                                      operations=[assign(9000, 9001)])
                    self.assertEqual(probe['error'], 'conflict', probe)
                    commit = ok(c.request('scoped_apply', base=2,
                                          guards=[{'lo': 8000, 'hi': 8010}],
                                          operations=[assign(8000, 8004, 'Yg==')]))
                    self.assertEqual(commit['version'], 3)
                    view = ok(c.request('pin'))['view']
                    self.assertEqual(ok(c.request('window', view=view, lo=1000, hi=2000))
                                     ['intervals'], [[1000, 2000, 'YQ==']])
                    self.assertEqual(ok(c.request('window', view=view, lo=8000, hi=8010))
                                     ['intervals'], [[8000, 8004, 'Yg==']])
                with Service(data, direct=True) as again, again.client() as c:
                    self.assertEqual(ok(c.request('status'))['version'], 3)
                    probe = c.request('scoped_apply', base=1, guards=guard,
                                      operations=[assign(9000, 9001)])
                    self.assertEqual(probe['error'], 'conflict', probe)
                    view = ok(c.request('pin'))['view']
                    self.assertEqual(ok(c.request('window', view=view, lo=8000, hi=8010))
                                     ['intervals'], [[8000, 8004, 'Yg==']])


if __name__ == '__main__':
    unittest.main()

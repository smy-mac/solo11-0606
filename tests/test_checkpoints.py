"""Regression tests for named checkpoints (save/open/delete, ownership,
durability semantics, reclamation and the same-name re-save split view)."""
import concurrent.futures
import os
import tempfile
import threading
import time
import unittest
from pathlib import Path

from interval_span_map.store import (Capacity, Conflict, Limits, NotFound,
                                     RequestError, Store)
from tests.support import Service, assign, clear, expected_window, ok


def until(predicate, seconds=5):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if predicate():
            return
        time.sleep(0.01)
    raise AssertionError('condition did not become true')


class CheckpointStoreTests(unittest.TestCase):
    def test_save_open_query_delete_and_resave(self):
        with tempfile.TemporaryDirectory() as data, Store(data) as store:
            history = [assign(0, 10, 'YQ=='), assign(2, 8, '')]
            version = store.apply(0, [history[0]])['version']
            version = store.apply(version, [history[1]])['version']
            self.assertEqual(version, 2)

            saved = store.checkpoint_save('base')
            self.assertEqual(saved['version'], 2)
            self.assertEqual(saved['name'], 'base')
            # Saving never advances the logical graph version.
            self.assertEqual(store.status()['version'], 2)

            with self.assertRaises(Conflict):
                store.checkpoint_save('base')
            for bad in ('', 'a/b', '../x', 'x' * 65, '.hidden', '-x', 'a b', 'a\x00b'):
                with self.subTest(name=bad):
                    with self.assertRaises(RequestError) as caught:
                        store.checkpoint_save(bad)
                    self.assertEqual(caught.exception.code, 'invalid')

            owner = object()
            opened = store.checkpoint_open(owner, 'base')
            self.assertEqual(opened['version'], 2)
            self.assertEqual(store.point(owner, opened['view'], 5),
                             {'version': 2, 'tag': ''})
            self.assertEqual(store.window(owner, opened['view'], -1, 11),
                             {'version': 2,
                              'intervals': expected_window(history, -1, 11)})
            # Clipping to a sub-range keeps the valid empty label.
            self.assertEqual(store.window(owner, opened['view'], 4, 6),
                             {'version': 2, 'intervals': [[4, 6, '']]})
            # Gaps read as None / no intervals.
            self.assertEqual(store.point(owner, opened['view'], 15),
                             {'version': 2, 'tag': None})

            other = object()
            with self.assertRaises(Exception):
                store.point(other, opened['view'], 0)
            store.release(owner, opened['view'])

            reopened = store.checkpoint_open(owner, 'base')
            self.assertEqual(store.window(owner, reopened['view'], 0, 10)['intervals'],
                             [[0, 2, 'YQ=='], [2, 8, ''], [8, 10, 'YQ==']])

            deleted = store.checkpoint_delete('base')
            self.assertEqual(deleted['version'], 2)
            self.assertEqual(store.status()['version'], 2)
            self.assertEqual(store.status()['checkpoints'], [])
            with self.assertRaises(NotFound):
                store.checkpoint_open(owner, 'base')
            with self.assertRaises(NotFound):
                store.checkpoint_delete('base')

            # The name can be saved again as the current version.
            resaved = store.checkpoint_save('base')
            self.assertEqual(resaved['version'], 2)
            fresh = store.checkpoint_open(owner, 'base')
            self.assertEqual(store.point(owner, fresh['view'], 5)['tag'], '')
            store.release(owner, fresh['view'])

    def test_checkpoint_view_expiry(self):
        with tempfile.TemporaryDirectory() as data, Store(data, Limits(view_seconds=0.2)) as store:
            store.apply(0, [assign(0, 4)])
            store.checkpoint_save('cp')
            owner = object()
            token = store.checkpoint_open(owner, 'cp')['view']
            self.assertEqual(store.point(owner, token, 0)['tag'], '')
            time.sleep(0.25)
            with self.assertRaises(Exception):
                store.point(owner, token, 0)

    def test_delete_preserves_open_handle_and_inflight_query_then_reclaims(self):
        with tempfile.TemporaryDirectory() as data, Store(data) as store:
            store.apply(0, [assign(0, 10, 'YQ=='), assign(20, 30, 'Yg==')])
            store.checkpoint_save('cp')
            owner = object()
            token = store.checkpoint_open(owner, 'cp')['view']

            entered = threading.Event()
            proceed = threading.Event()
            original_read_cp = store.read_cp

            def paused_read_cp(rec, ident):
                if threading.current_thread().name.startswith('reader'):
                    entered.set()
                    self.assertTrue(proceed.wait(3))
                return original_read_cp(rec, ident)

            store.read_cp = paused_read_cp
            with concurrent.futures.ThreadPoolExecutor(1, thread_name_prefix='reader') as pool:
                future = pool.submit(store.window, owner, token, -100, 100)
                self.assertTrue(entered.wait(3))

                # Delete is confirmed while a query is executing and the handle is open.
                self.assertEqual(store.checkpoint_delete('cp')['version'], 1)
                with self.assertRaises(NotFound):
                    store.checkpoint_open(owner, 'cp')
                # The old handle still reads the original snapshot via the parked directory.
                self.assertEqual(
                    store.window(owner, token, 0, 30),
                    {'version': 1, 'intervals': [[0, 10, 'YQ=='], [20, 30, 'Yg==']]})

                proceed.set()
                self.assertEqual(
                    future.result(3),
                    {'version': 1, 'intervals': [[0, 10, 'YQ=='], [20, 30, 'Yg==']]})

            # Releasing the last reference returns the exclusive space through
            # the release-triggered reaper (well inside the 5s contract).
            store.release(owner, token)
            cp_root = Path(data) / 'checkpoints'
            until(lambda: not list(cp_root.glob('.gone-*')), seconds=5)
            self.assertFalse((cp_root / 'cp').exists())
            # One 4096-byte snapshot page plus the sealed META (64 fixed bytes + name).
            self.assertEqual(store.metrics['checkpoint_reclaimed_bytes'],
                             4096 + 64 + len('cp'))

    def test_capacity_rejection_keeps_visible_checkpoint_state(self):
        with tempfile.TemporaryDirectory() as data:
            store = Store(data, Limits(files=6))
            try:
                self.assertEqual(store.apply(0, [assign(0, 1)])['version'], 1)
                first = store.checkpoint_save('a')
                self.assertEqual(first['version'], 1)
                with self.assertRaises(Capacity):
                    store.checkpoint_save('b')
                status = store.status()
                self.assertEqual(status['version'], 1)
                self.assertEqual(status['checkpoints'], ['a'])
                self.assertFalse(list((Path(data) / 'checkpoints').glob('.tmp-*')))
                owner = object()
                token = store.checkpoint_open(owner, 'a')['view']
                self.assertEqual(store.point(owner, token, 0),
                                 {'version': 1, 'tag': ''})
                store.release(owner, token)
            finally:
                store.close()

    def test_checkpoint_survives_reopen(self):
        with tempfile.TemporaryDirectory() as data:
            with Store(data) as store:
                store.apply(0, [assign(-8, 8, 'YQ=='), assign(2, 4, '')])
                store.checkpoint_save('keep')
            with Store(data) as reopened:
                owner = object()
                opened = reopened.checkpoint_open(owner, 'keep')
                self.assertEqual(opened['version'], 1)
                self.assertEqual(
                    reopened.window(owner, opened['view'], -10, 10),
                    {'version': 1,
                     'intervals': [[-8, 2, 'YQ=='], [2, 4, ''], [4, 8, 'YQ==']]})


class CheckpointProtocolTests(unittest.TestCase):
    def test_wire_errors_ownership_and_reopen_after_disconnect(self):
        with tempfile.TemporaryDirectory() as data, Service(data, direct=True) as server:
            with server.client() as client:
                ok(client.request('apply', expected=0,
                                  operations=[assign(0, 10, 'YQ=='), assign(2, 8, '')]))
                saved = ok(client.request('checkpoint_save', name='cp-1'))
                self.assertEqual(saved['version'], 1)
                self.assertEqual(ok(client.request('status'))['version'], 1)
                self.assertEqual(client.request('checkpoint_save', name='cp-1')['error'],
                                 'conflict')
                self.assertEqual(client.request('checkpoint_save', name='bad name!')['error'],
                                 'invalid')
                opened = ok(client.request('checkpoint_open', name='cp-1'))
                answer = ok(client.request('window', view=opened['view'], lo=-1, hi=11))
                self.assertEqual(answer['intervals'],
                                 [[0, 2, 'YQ=='], [2, 8, ''], [8, 10, 'YQ==']])
                self.assertEqual(client.request('checkpoint_open', name='missing')['error'],
                                 'not_found')
                self.assertEqual(client.request('checkpoint_delete', name='missing')['error'],
                                 'not_found')

            with server.client() as owner_client, server.client() as other_client:
                handle = ok(owner_client.request('checkpoint_open', name='cp-1'))['view']
                denied = other_client.request('point', view=handle, x=0)
                self.assertEqual(denied['error'], 'view_expired')
                ok(owner_client.request('release', view=handle))

            # Closing the last read connection does not remove the name.
            with server.client() as fresh:
                self.assertEqual(ok(fresh.request('checkpoint_open', name='cp-1'))['version'], 1)
                ok(fresh.request('checkpoint_delete', name='cp-1'))
                self.assertEqual(fresh.request('checkpoint_open', name='cp-1')['error'],
                                 'not_found')

    def test_two_clients_resave_split_views_and_five_second_reclaim(self):
        with tempfile.TemporaryDirectory() as data, Service(data, direct=True) as server:
            old_client = server.client()
            new_client = server.client()
            try:
                ok(old_client.request('apply', expected=0, operations=[assign(0, 10, 'YQ==')]))
                ok(old_client.request('checkpoint_save', name='same'))
                old_view = ok(old_client.request('checkpoint_open', name='same'))['view']
                self.assertEqual(
                    ok(old_client.request('window', view=old_view, lo=-1, hi=11)),
                    {'version': 1, 'intervals': [[0, 10, 'YQ==']]})

                ok(old_client.request('checkpoint_delete', name='same'))
                self.assertEqual(new_client.request('checkpoint_open', name='same')['error'],
                                 'not_found')
                ok(old_client.request('apply', expected=1,
                                      operations=[clear(0, 10), assign(20, 30, 'Yg==')]))
                self.assertEqual(ok(old_client.request('checkpoint_save', name='same'))['version'], 2)
                new_view = ok(new_client.request('checkpoint_open', name='same'))['view']

                self.assertEqual(
                    ok(old_client.request('window', view=old_view, lo=-1, hi=11)),
                    {'version': 1, 'intervals': [[0, 10, 'YQ==']]})
                self.assertEqual(
                    ok(new_client.request('window', view=new_view, lo=-1, hi=31)),
                    {'version': 2, 'intervals': [[20, 30, 'Yg==']]})

                cp_root = Path(data) / 'checkpoints'
                self.assertTrue(list(cp_root.glob('.gone-*')))
                started = time.monotonic()
                old_client.sock.close()
                until(lambda: not list(cp_root.glob('.gone-*')), seconds=5)
                elapsed = time.monotonic() - started
                self.assertLessEqual(elapsed, 5.0)

                with server.client() as later:
                    reopened = ok(later.request('checkpoint_open', name='same'))
                    self.assertEqual(reopened['version'], 2)
            finally:
                try:
                    new_client.sock.close()
                except OSError:
                    pass


if __name__ == '__main__':
    unittest.main()

import concurrent.futures
import hashlib
import json
import os
import random
import signal
import socket
import struct
import subprocess
import tempfile
import threading
import time
import unittest
from pathlib import Path

from interval_span_map import Store
from interval_span_map.service import MAX_FRAME, receive, send
from interval_span_map.store import FRAME, FRAME_SIZE, HIGH, LOW, seal, unseal
from interval_span_map.tree import PAGE, Node, decode, encode
from tests.support import LOGS, Service, assign, clear, command, expected_window, ok


def boundary(status):
    return tuple(status[k] for k in ('version', 'generation', 'page_end', 'wal_end'))


def digest(directory):
    return {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in Path(directory).iterdir()}


def until(test, seconds=3):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if test():
            return
        time.sleep(.01)
    raise AssertionError('condition did not become true')


class StorageTests(unittest.TestCase):
    def test_small_domain_array_and_physical_bridge(self):
        rng = random.Random(71953)
        with tempfile.TemporaryDirectory() as data, Store(data) as store:
            owner = object()
            slots = [None] * 160
            batches = [[assign(i, i+1) for i in range(k, k+16, 2)] for k in range(0, 160, 16)]
            batches += [[assign(1, 157)], [clear(50, 53)], [assign(50, 53)], [assign(19, 19, 'YQ==')]]
            for _ in range(120):
                left, right = sorted(rng.choices(range(161), k=2))
                batches.append([clear(left, right) if rng.randrange(3) == 0 else assign(left, right, rng.choice(['', 'YQ==', 'Yg==']))])
            for version, batch in enumerate(batches):
                self.assertEqual(store.apply(version, batch)['version'], version + 1)
                for op in batch:
                    slots[op['lo']:op['hi']] = [op.get('tag')] * (op['hi'] - op['lo'])
                pin = store.pin(owner)['view']
                expected = []
                for x, tag in enumerate(slots):
                    self.assertEqual(store.point(owner, pin, x), {'version': version + 1, 'tag': tag})
                    if tag is not None:
                        if expected and expected[-1][1:] == [x, tag]:
                            expected[-1][1] += 1
                        else:
                            expected.append([x, x+1, tag])
                self.assertEqual(store.window(owner, pin, 0, 160), {'version': version + 1, 'intervals': expected})
                if version == 10:
                    self.assertEqual(store.status()['tree_height'], 1)
                    h = store.head
                    with (Path(data) / '1.pages').open('rb') as f:
                        leaf = decode(os.pread(f.fileno(), PAGE, (h.root-1)*PAGE), 1, h.root)
                    self.assertEqual(leaf.entries, ((0, 157, b''), (158, 159, b'')))
                store.release(owner, pin)
            self.assertGreater(store.status()['splits'], 0)
            self.assertGreater(store.status()['merges'], 0)

    def test_extremes_and_narrow_navigation(self):
        with tempfile.TemporaryDirectory() as data:
            with Store(data) as store:
                history = []
                version = 0
                for j in range(0, 1024, 16):
                    batch = [assign(k*4, k*4+2, 'YQ==') for k in range(j, j+16)]
                    version = store.apply(version, batch)['version']
                    history += batch
                store.compact()
            with Store(data) as store:
                owner = object()
                token = store.pin(owner)['view']
                a = store.status()
                self.assertEqual(store.window(owner, token, 940, 944)['intervals'], [[940, 942, 'YQ==']])
                b = store.status()
                visits = b['page_reads'] + b['cache_hits'] - a['page_reads'] - a['cache_hits']
                self.assertGreater(visits, 0)
                self.assertLess(visits, 8)
                self.assertGreater(a['page_end'] // PAGE, 20)
                batch = [assign(LOW, -10), assign(4098, HIGH), clear(HIGH-8, HIGH-4), assign(LOW, LOW)]
                store.apply(version, batch)
                history += batch
                new = store.pin(owner)['view']
                self.assertEqual(store.window(owner, new, LOW, HIGH), {'version': version+1, 'intervals': expected_window(history, LOW, HIGH)})
                self.assertIsNone(store.point(owner, new, HIGH)['tag'])
                self.assertEqual(store.point(owner, new, LOW)['tag'], '')

    def test_inflight_read_survives_release_and_rewrite(self):
        with tempfile.TemporaryDirectory() as data, Store(data) as store:
            store.apply(0, [assign(0, 10)])
            owner = object()
            token = store.pin(owner)['view']
            entered, proceed = threading.Event(), threading.Event()
            read = store.read

            def paused(gen, ident):
                if threading.current_thread().name.startswith('reader'):
                    entered.set()
                    assert proceed.wait(3)
                return read(gen, ident)

            store.read = paused
            with concurrent.futures.ThreadPoolExecutor(1, thread_name_prefix='reader') as pool:
                result = pool.submit(store.window, owner, token, 0, 10)
                try:
                    self.assertTrue(entered.wait(3))
                    store.apply(1, [clear(0, 10)])
                    store.compact()
                    store.release(owner, token)
                    store.collect()
                    self.assertTrue((Path(data) / '1.pages').exists())
                finally:
                    proceed.set()
                self.assertEqual(result.result(3), {'version': 1, 'intervals': [[0, 10, '']]})
            store.collect()
            self.assertFalse((Path(data) / '1.pages').exists())

    def test_formal_cli_lock_validation_and_conflicting_writers(self):
        with tempfile.TemporaryDirectory() as data, Service(data) as server, server.client() as c:
            other = Service(data, startup=False)
            self.assertEqual(other.close(natural=True, seconds=5), 1)
            self.assertIn('busy', other.log['stderr'])
            self.assertEqual(boundary(ok(c.request('status')))[:2], (0, 1))
            payload = [dict(op='apply', expected=0, operations=[assign(-1, 4)]), {'op':'status'}]
            address, local = server.connection()
            args = (command('-m', 'interval_span_map', 'client', '--port', address) if local is None
                    else command('-m', 'tests.worker', 'client', local.fileno()))
            try:
                cli = subprocess.run(args, input=''.join(json.dumps(p)+'\n' for p in payload),
                                     capture_output=True, text=True, timeout=10,
                                     pass_fds=(local.fileno(),) if local else ())
            finally:
                if local:
                    local.close()
            LOGS.append(dict(command=cli.args, stdout=cli.stdout, stderr=cli.stderr, status=cli.returncode))
            self.assertEqual(cli.returncode, 0)
            self.assertEqual([json.loads(p)['version'] for p in cli.stdout.splitlines()], [1, 1])
            base = boundary(ok(c.request('status')))
            for invalid in (assign(False, 2), assign(1.0, 2), assign(2, 1), assign(0, HIGH+1), assign(0, 0, 'AB==')):
                errors = c.request('apply', expected=1, operations=[clear(-1, 4), invalid])
                self.assertEqual(errors['error'], 'invalid')
                self.assertEqual(boundary(ok(c.request('status'))), base)
            gate = threading.Barrier(2, timeout=5)

            def contender(x):
                with server.client() as contender_client:
                    gate.wait()
                    return contender_client.request('apply', expected=1, operations=[assign(x, x+1)])

            with concurrent.futures.ThreadPoolExecutor(2) as pool:
                replies = list(pool.map(contender, [6, 8]))
            self.assertCountEqual([r.get('error') for r in replies], [None, 'conflict'])
            self.assertEqual(ok(c.request('status'))['version'], 2)
            pin = ok(c.request('pin'))['view']
            with server.client() as other_client:
                self.assertEqual(other_client.request('point', x=0, view=pin)['error'], 'view_expired')
                other_client.sock.sendall(struct.pack('>I', MAX_FRAME + 1))
                self.assertEqual(json.loads(receive(other_client.sock, 2))['error'], 'capacity')

    def test_capacity_and_view_eof(self):
        with tempfile.TemporaryDirectory() as data, Service(data, direct=True, limit=2) as server, server.client() as c:
            initial = boundary(ok(c.request('status')))
            reply = c.request('apply', expected=0, operations=[assign(0, 1), assign(2, 3), assign(4, 5), clear(0, 5)])
            self.assertEqual(reply['error'], 'capacity')
            self.assertEqual(boundary(ok(c.request('status'))), initial)
            with server.client() as reader:
                views = [ok(reader.request('pin'))['view'] for _ in range(6)]
                self.assertEqual(len(set(views)), 6)
                self.assertEqual(c.request('pin')['error'], 'capacity')
            until(lambda: ok(c.request('status'))['pinned_views'] == 0)

    def test_shutdown_queue_partial_frame_and_pinned_reader(self):
        with tempfile.TemporaryDirectory() as data:
            server = Service(data, direct=True, phase='commit_before_publish', timing='{"queue":0.2,"shutdown":0.35}')
            try:
                with server.client() as writer, server.client() as queued, server.client() as partial, server.client() as reader:
                    view = ok(reader.request('pin'))['view']
                    send(writer.sock, {'op':'apply', 'expected':0, 'operations':[assign(0, 3)]})
                    self.assertEqual(server.event()['phase'], 'commit_before_publish')
                    # Send a queued write and abandon it, plus a second queued live writer.
                    send(queued.sock, {'op':'apply', 'expected':0, 'operations':[assign(4, 7)]})
                    queued.sock.close()
                    with server.client() as waiting:
                        self.assertEqual(waiting.request('compact')['error'], 'timeout')
                        send(waiting.sock, {'op':'compact'})
                        partial.sock.sendall(b'\x00\x00')
                        self.assertIsNone(ok(reader.request('point', view=view, x=0))['tag'])
                        start = time.monotonic()
                        self.assertEqual(server.close(seconds=3), 124)
                        self.assertLess(time.monotonic() - start, 3)
                        for socket_client in (waiting, partial, reader, writer):
                            socket_client.sock.settimeout(1)
                            saw_eof = False
                            try:
                                while True:
                                    chunk = socket_client.sock.recv(4096)
                                    if not chunk:
                                        saw_eof = True
                                        break
                            except ConnectionResetError:
                                saw_eof = True
                            # The service force-exited with 124, so every client
                            # connection must be gone. A shutdown error frame may
                            # already be buffered ahead of the FIN; drain it first.
                            self.assertTrue(saw_eof, 'client connection was not torn down')
            finally:
                server.close(kill=True)
            with Service(data) as recovered, recovered.client() as c:
                self.assertEqual(ok(c.request('status'))['version'], 0)
                self.assertEqual(ok(c.request('apply', expected=0, operations=[assign(0, 1)]))['version'], 1)

    def test_bounded_shutdown_with_active_read(self):
        with tempfile.TemporaryDirectory() as data:
            with Service(data) as server, server.client() as c:
                ok(c.request('apply', expected=0, operations=[assign(0, 5)]))
            server = Service(data, direct=True, phase='read_blocked',
                             timing='{"query":0.2,"shutdown":0.35}')
            try:
                with server.client() as reader, server.client() as writer:
                    view = ok(reader.request('pin'))['view']
                    send(reader.sock, {'op':'window', 'view':view, 'lo':0, 'hi':5})
                    self.assertEqual(server.event()['phase'], 'read_blocked')
                    self.assertEqual(ok(writer.request('apply', expected=1, operations=[clear(0, 5)]))['version'], 2)
                    self.assertEqual(ok(writer.request('compact'))['generation'], 2)
                    self.assertTrue((Path(data) / '1.pages').exists())
                    self.assertEqual(server.close(seconds=3), 124)
            finally:
                server.close(kill=True)
            with Service(data) as reopened, reopened.client() as c:
                self.assertFalse((Path(data) / '1.pages').exists())
                self.assertEqual(ok(c.request('status'))['version'], 2)

    def test_sigkill_at_each_persistence_boundary(self):
        phases = ('commit_wal_half', 'commit_page_half', 'commit_before_publish', 'commit_after_publish',
                  'compact_before_publish', 'compact_after_publish')
        for phase in phases:
            with self.subTest(phase=phase), tempfile.TemporaryDirectory() as data:
                with Service(data) as first, first.client() as c:
                    ok(c.request('apply', expected=0, operations=[assign(-8, 8, 'YQ==')]))
                    prior = ok(c.request('status'))
                    old_view = ok(c.request('pin'))['view']
                after = phase.endswith('after_publish')
                compact = phase.startswith('compact')
                server = Service(data, direct=True, phase=phase)
                try:
                    with server.client() as c:
                        request = {'op':'compact'} if compact else {'op':'apply', 'expected':1, 'operations':[clear(-2, 2)]}
                        send(c.sock, request)
                        self.assertEqual(server.event()['phase'], phase)
                        self.assertEqual(server.close(kill=True), -signal.SIGKILL)
                finally:
                    server.close(kill=True)
                if not after and not compact:
                    self.assertGreater((Path(data) / '1.wal').stat().st_size, prior['wal_end'])
                    self.assertEqual((Path(data) / '1.pages').stat().st_size % PAGE,
                                     PAGE // 2 if phase == 'commit_page_half' else 0)
                version = 2 if after and not compact else 1
                generation = 2 if after and compact else 1
                with Service(data) as restarted, restarted.client() as c:
                    status = ok(c.request('status'))
                    self.assertEqual((status['version'], status['generation']), (version, generation))
                    for suffix, key in (('pages','page_end'), ('wal','wal_end')):
                        self.assertEqual((Path(data) / f'{generation}.{suffix}').stat().st_size, status[key])
                        self.assertFalse((Path(data) / f'{3-generation}.{suffix}').exists())
                    if not compact and not after:
                        self.assertEqual(boundary(status), boundary(prior))
                    self.assertEqual(c.request('point', view=old_view, x=0)['error'], 'view_expired')
                    token = ok(c.request('pin'))['view']
                    expected = [[-8, -2, 'YQ=='], [2, 8, 'YQ==']] if version == 2 else [[-8, 8, 'YQ==']]
                    self.assertEqual(ok(c.request('window', view=token, lo=-10, hi=10)), {'version':version, 'intervals':expected})
                    self.assertEqual(ok(c.request('apply', expected=version, operations=[assign(11, 12)]))['version'], version+1)
                    next_token = ok(c.request('pin'))['view']
                    self.assertEqual(ok(c.request('point', view=next_token, x=11))['tag'], '')
                with Service(data) as again, again.client() as c:
                    token = ok(c.request('pin'))['view']
                    self.assertEqual(ok(c.request('window', view=token, lo=-10, hi=15)), {'version':version+1, 'intervals':expected + [[11, 12, '']]})

    def test_damaged_authority_preserves_every_file(self):
        for damage in ('wal', 'short_page', 'adjacency', 'missing_root'):
            with self.subTest(damage=damage), tempfile.TemporaryDirectory() as directory:
                data = Path(directory)
                with Service(data) as server, server.client() as c:
                    ok(c.request('apply', expected=0, operations=[assign(0, 1), assign(2, 3)]))
                    ok(c.request('compact'))
                wal_path, page_path = data / '2.wal', data / '2.pages'
                if damage == 'wal':
                    wal = bytearray(wal_path.read_bytes())
                    wal[-1] ^= 1
                    wal_path.write_bytes(wal)
                elif damage == 'short_page':
                    page_path.write_bytes(page_path.read_bytes()[:-1])
                elif damage == 'missing_root':
                    (data / 'ROOT').unlink()
                else:
                    page = encode(2, 1, Node(0, ((0, 1, b''), (1, 3, b''))))
                    page_path.write_bytes(page)
                    fields = unseal(wal_path.read_bytes()[:FRAME_SIZE], FRAME)
                    wal_path.write_bytes(seal(FRAME.pack(*fields[:-1], hashlib.sha256(page).digest())))
                # A valid-looking orphan must also survive failed validation.
                (data / '3.pages').write_bytes(b'orphan')
                before = digest(data)
                failed = Service(data, startup=False)
                self.assertEqual(failed.close(natural=True, seconds=5), 1)
                self.assertIn('corrupt', failed.log['stderr'])
                if damage == 'adjacency':
                    self.assertIn('unmerged neighbors', failed.log['stderr'])
                self.assertEqual(digest(data), before)


if __name__ == '__main__':
    unittest.main()

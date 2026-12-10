"""Idempotent per-link sequenced writes, retention windows and crash recovery."""
import concurrent.futures
import json
import signal
import tempfile
import threading
import unittest
from pathlib import Path

from interval_span_map import Store
from interval_span_map.service import parse, receive, send
from interval_span_map.store import (LINKS, SEQ_HEADER, SEQ_INDEX_NAME, SEQ_PENDING, Corrupt,
                                     canonical, decode_blob, operations)
from tests.support import Service, assign, clear, ok


def batch(link, seq, tag=''):
    return [assign(ord(link) * 100 + seq, ord(link) * 100 + seq + 1, tag)]


def key(entry):
    return entry['link'], entry['seq']


class EmbeddedSequenceTests(unittest.TestCase):
    def test_ten_batch_window_and_eviction_semantics(self):
        with tempfile.TemporaryDirectory() as d, Store(d) as store:
            version = 0
            plan = [('A', i) for i in range(1, 5)] + [('B', i) for i in range(1, 5)] + \
                   [('C', i) for i in range(1, 3)]
            originals = {}
            for link, seq in plan:
                reply = store.apply_seq(link, seq, version, batch(link, seq))
                self.assertEqual(reply, {'version': version + 1, 'generation': 1, 'replayed': False})
                originals[(link, seq)] = reply
                version += 1
            state = store.status()['sequence']
            self.assertEqual([key(r) for r in state['retained']],
                             [('A', 3), ('A', 4), ('B', 1), ('B', 2), ('B', 3), ('B', 4),
                              ('C', 1), ('C', 2)])
            self.assertEqual(state['evicted'], [('A', 1), ('A', 2)])
            self.assertEqual(state['next_seq'], {'A': 5, 'B': 5, 'C': 3})
            snapshot = json.dumps(state, sort_keys=True)
            # Evicted sequences are never re-accepted as new work.
            for seq in (1, 2):
                with self.assertRaises(Exception) as ctx:
                    store.apply_seq('A', seq, 0, batch('A', seq))
                self.assertEqual(ctx.exception.code, 'seq_evicted')
            # Retained replays return the original commit version even after the version advanced.
            for link, seq in plan:
                if (link, seq) in (('A', 1), ('A', 2)):
                    continue
                expected = store.seq_records[(LINKS.index(link), seq)].expected
                reply = store.apply_seq(link, seq, expected, batch(link, seq))
                self.assertEqual(reply['version'], originals[(link, seq)]['version'])
                self.assertTrue(reply['replayed'])
            # Replays never alter what is queryable.
            self.assertEqual(json.dumps(store.status()['sequence'], sort_keys=True), snapshot)
            # A retained sequence with different expected version or content conflicts.
            with self.assertRaises(Exception) as ctx:
                store.apply_seq('A', 4, 99, batch('A', 4))
            self.assertEqual(ctx.exception.code, 'seq_conflict')
            with self.assertRaises(Exception) as ctx:
                store.apply_seq('A', 4, 3, [assign(1, 2)])
            self.assertEqual(ctx.exception.code, 'seq_conflict')
            # A legal no-op batch still advances exactly one logical version.
            before = store.status()['version']
            reply = store.apply_seq('C', 3, before, [clear(9_000_000, 9_000_001)])
            self.assertEqual(reply['version'], before + 1)
            self.assertEqual(store.status()['version'], before + 1)

    def test_guaranteed_slots_survive_skew_and_global_pressure(self):
        with tempfile.TemporaryDirectory() as d, Store(d) as store:
            version = 0
            for link in LINKS:
                for seq in range(1, 5):
                    reply = store.apply_seq(link, seq, version, batch(link, seq))
                    version = reply['version']
            state = store.status()['sequence']
            # 12 successes -> exactly 8 retained; each link's two newest are guaranteed present.
            self.assertEqual(len(state['retained']), 8)
            for link in LINKS:
                kept = sorted(r['seq'] for r in state['retained'] if r['link'] == link)
                self.assertTrue({3, 4} <= set(kept), kept)
            self.assertEqual(len(state['evicted']), 4)
            # One link hammering replays cannot move retention or consume new sequence numbers.
            for _ in range(64):
                store.apply_seq('A', 3, store.seq_records[(0, 3)].expected, batch('A', 3))
            again = store.status()['sequence']
            self.assertEqual(again, state)
            # Global spare slots go to the most recently committed unprotected records first.
            reply = store.apply_seq('C', 5, version, batch('C', 5))
            version = reply['version']
            state = store.status()['sequence']
            self.assertEqual(len(state['retained']), 8)
            self.assertIn(('C', 5), [key(r) for r in state['retained']])
            # Every link always keeps its two most recent successes.
            for link in LINKS:
                kept = sorted(r['seq'] for r in state['retained'] if r['link'] == link)
                self.assertEqual(kept[-2:], [max(r['seq'] for r in state['retained']
                                                 if r['link'] == link) - 1,
                                             max(r['seq'] for r in state['retained']
                                                 if r['link'] == link)])

    def test_rejections_never_consume_sequence_numbers(self):
        with tempfile.TemporaryDirectory() as d, Store(d) as store:
            for bad in (('Z', 1, 0), ('A', 0, 0), ('A', -1, 0)):
                with self.assertRaises(Exception) as ctx:
                    store.apply_seq(bad[0], bad[1], bad[2], batch('A', 1))
                self.assertEqual(ctx.exception.code, 'invalid')
            # Gap and version conflict do not consume the slot.
            with self.assertRaises(Exception) as ctx:
                store.apply_seq('A', 2, 0, batch('A', 2))
            self.assertEqual(ctx.exception.code, 'invalid')
            with self.assertRaises(Exception) as ctx:
                store.apply_seq('A', 1, 7, batch('A', 1))
            self.assertEqual(ctx.exception.code, 'conflict')
            reply = store.apply_seq('A', 1, 0, batch('A', 1))
            self.assertEqual(reply['version'], 1)
            self.assertEqual(store.status()['sequence']['next_seq']['A'], 2)

    def test_capacity_reservation_precedes_pending_frame(self):
        from interval_span_map.store import Limits
        from interval_span_map.tree import Capacity as TreeCapacity
        with tempfile.TemporaryDirectory() as d:
            with Store(d, Limits(files=5)) as store:
                with self.assertRaises(TreeCapacity):
                    store.apply_seq('A', 1, 0, batch('A', 1))
                # No durable SEQ bytes, no version advance, and the sequence stays free.
                self.assertFalse((Path(d) / 'SEQ.idx').exists())
                status = store.status()
                self.assertEqual(status['version'], 0)
                self.assertEqual(status['sequence']['next_seq']['A'], 1)

    def test_plain_writes_compaction_and_collection_keep_retention(self):
        with tempfile.TemporaryDirectory() as d, Store(d) as store:
            version = 0
            plan = [('A', i) for i in range(1, 5)] + [('B', i) for i in range(1, 5)] + \
                   [('C', i) for i in range(1, 3)]
            for link, seq in plan:
                version = store.apply_seq(link, seq, version, batch(link, seq))['version']
            expected = store.status()['sequence']
            store.apply(version, [assign(7_000, 7_010)])
            store.compact()
            store.collect()
            self.assertEqual(store.status()['sequence'], expected)
            # Old generation files are actually gone; replay needs no pinned generation.
            self.assertFalse((Path(d) / '1.pages').exists())
            reply = store.apply_seq('B', 4, store.seq_records[(1, 4)].expected, batch('B', 4))
            self.assertEqual(reply['version'], 8)
            self.assertTrue(reply['replayed'])


class ProtocolSequenceTests(unittest.TestCase):
    def test_service_roundtrip_duplicate_batch_and_field_order(self):
        with tempfile.TemporaryDirectory() as d, Service(d) as server, server.client() as c:
            first = ok(c.request('apply_seq', link='A', seq=1, expected=0,
                                 operations=[assign(0, 4, 'YQ==')]))
            self.assertEqual(first, {'version': 1, 'generation': 1, 'replayed': False})
            # Reordered JSON object fields describe the same request.
            send(c.sock, {'operations': [{'tag': 'YQ==', 'hi': 4, 'lo': 0, 'op': 'assign'}],
                          'expected': 0, 'seq': 1, 'link': 'A', 'op': 'apply_seq'})
            reply = parse(receive(c.sock, 10))
            self.assertEqual(reply, {'ok': True, 'version': 1, 'generation': 1, 'replayed': True})

    def test_two_connections_duplicate_new_batch_commit_once(self):
        with tempfile.TemporaryDirectory() as d, Service(d) as server:
            payload = dict(link='A', seq=1, expected=0, operations=[assign(0, 5)])
            barrier = threading.Barrier(2, timeout=10)

            def race(_):
                with server.client() as c:
                    barrier.wait()
                    return c.request('apply_seq', **payload)

            with concurrent.futures.ThreadPoolExecutor(2) as pool:
                replies = list(pool.map(race, (1, 2)))
            self.assertTrue(all(r['ok'] for r in replies), replies)
            self.assertEqual({r['version'] for r in replies}, {1})
            self.assertEqual(sorted(r['replayed'] for r in replies), [False, True])
            with server.client() as c:
                self.assertEqual(ok(c.request('status'))['version'], 1)

    def test_sequenced_and_plain_writer_compete_for_one_version(self):
        with tempfile.TemporaryDirectory() as d, Service(d) as server, server.client() as seed:
            ok(seed.request('apply', expected=0, operations=[assign(0, 1)]))
            barrier = threading.Barrier(2, timeout=10)

            def race(kind):
                with server.client() as c:
                    barrier.wait()
                    if kind == 'plain':
                        return c.request('apply', expected=1, operations=[assign(9, 10)])
                    return c.request('apply_seq', link='B', seq=1, expected=1,
                                     operations=[assign(9, 10)])

            with concurrent.futures.ThreadPoolExecutor(2) as pool:
                replies = list(pool.map(race, ('plain', 'seq')))
            self.assertEqual(sorted(r.get('error') or 'ok' for r in replies), ['conflict', 'ok'])
            with server.client() as c:
                self.assertEqual(ok(c.request('status'))['version'], 2)

    def test_ten_batches_over_reconnect_and_restart(self):
        with tempfile.TemporaryDirectory() as d:
            version = 0
            plan = [('A', i) for i in range(1, 5)] + [('B', i) for i in range(1, 5)] + \
                   [('C', i) for i in range(1, 3)]
            originals = {}
            with Service(d) as server:
                for link, seq in plan:
                    with server.client() as c:  # fresh connection every batch
                        reply = ok(c.request('apply_seq', link=link, seq=seq, expected=version,
                                             operations=batch(link, seq)))
                        originals[(link, seq)] = reply
                        version = reply['version']
            with Service(d) as server:
                with server.client() as c:
                    state = ok(c.request('status'))['sequence']
                    self.assertEqual([tuple(x) for x in state['evicted']], [('A', 1), ('A', 2)])
                    for (link, seq), original in originals.items():
                        if (link, seq) in (('A', 1), ('A', 2)):
                            err = c.request('apply_seq', link=link, seq=seq, expected=0,
                                            operations=batch(link, seq))
                            self.assertEqual(err['error'], 'seq_evicted')
                        else:
                            reply = ok(c.request('apply_seq', link=link, seq=seq,
                                                 expected=original['version'] - 1,
                                                 operations=batch(link, seq)))
                            self.assertEqual(reply['version'], original['version'])
                            self.assertTrue(reply['replayed'])


class CrashBoundaryTests(unittest.TestCase):
    def _kill_at_phase(self, d, phase, request):
        server = Service(d, direct=True, phase=phase)
        try:
            with server.client() as c:
                send(c.sock, request)
                self.assertEqual(server.event()['phase'], phase)
                self.assertEqual(server.close(kill=True), -signal.SIGKILL)
        finally:
            server.close(kill=True)

    def test_kill_before_durable_effect_then_resend_applies_once(self):
        with tempfile.TemporaryDirectory() as d:
            with Service(d) as first, first.client() as c:
                ok(c.request('apply', expected=0, operations=[assign(0, 10, 'YQ==')]))
            request = {'op': 'apply_seq', 'link': 'A', 'seq': 1, 'expected': 1,
                       'operations': [assign(20, 21)]}
            self._kill_at_phase(d, 'seq_before_pending', request)
            with Service(d) as restarted, restarted.client() as c:
                self.assertEqual(ok(c.request('status'))['version'], 1)
                reply = ok(c.request('apply_seq', link='A', seq=1, expected=1,
                                     operations=[assign(20, 21)]))
                self.assertEqual(reply, {'version': 2, 'generation': 1, 'replayed': False})
                again = ok(c.request('apply_seq', link='A', seq=1, expected=1,
                                     operations=[assign(20, 21)]))
                self.assertEqual(again['version'], 2)
                self.assertTrue(again['replayed'])
                nxt = ok(c.request('apply_seq', link='A', seq=2, expected=2,
                                   operations=[assign(30, 31)]))
                self.assertEqual(nxt['version'], 3)
            with Service(d) as again, again.client() as c:
                self.assertEqual(ok(c.request('status'))['version'], 3)
                reply = ok(c.request('apply_seq', link='A', seq=1, expected=1,
                                     operations=[assign(20, 21)]))
                self.assertEqual(reply['version'], 2)

    def test_kill_after_commit_before_reply_then_overwrite_and_resend(self):
        with tempfile.TemporaryDirectory() as d:
            with Service(d) as first, first.client() as c:
                ok(c.request('apply', expected=0, operations=[assign(0, 10, 'YQ==')]))
            request = {'op': 'apply_seq', 'link': 'A', 'seq': 1, 'expected': 1,
                       'operations': [assign(20, 21)]}
            self._kill_at_phase(d, 'seq_after_publish', request)
            with Service(d) as restarted, restarted.client() as c:
                self.assertEqual(ok(c.request('status'))['version'], 2)
                ok(c.request('apply', expected=2, operations=[assign(20, 21, 'Yg==')]))
                reply = ok(c.request('apply_seq', link='A', seq=1, expected=1,
                                     operations=[assign(20, 21)]))
                self.assertEqual(reply, {'version': 2, 'generation': 1, 'replayed': True})
                view = ok(c.request('pin'))['view']
                self.assertEqual(ok(c.request('point', view=view, x=20))['tag'], 'Yg==')
                nxt = ok(c.request('apply_seq', link='A', seq=2, expected=3,
                                   operations=[assign(40, 41)]))
                self.assertEqual(nxt['version'], 4)
            with Service(d) as again, again.client() as c:
                self.assertEqual(ok(c.request('status'))['version'], 4)
                reply = ok(c.request('apply_seq', link='A', seq=2, expected=3,
                                     operations=[assign(40, 41)]))
                self.assertEqual(reply['version'], 4)
                self.assertTrue(reply['replayed'])

    def test_kill_during_eviction_frame_reconverges_on_reopen(self):
        plan = [('A', i) for i in range(1, 4)] + [('B', i) for i in range(1, 4)] + \
               [('C', i) for i in range(1, 3)]
        with tempfile.TemporaryDirectory() as d:
            version = 0
            with Service(d) as server:
                for link, seq in plan:
                    with server.client() as c:
                        version = ok(c.request('apply_seq', link=link, seq=seq, expected=version,
                                               operations=batch(link, seq)))['version']
            self.assertEqual(version, 8)
            self._kill_at_phase(d, 'seq_evict',
                                {'op': 'apply_seq', 'link': 'C', 'seq': 3, 'expected': 8,
                                 'operations': [assign(99, 100)]})
            with Service(d) as restarted, restarted.client() as c:
                status = ok(c.request('status'))
                self.assertEqual(status['version'], 9)
                self.assertEqual(len(status['sequence']['retained']), 8)
                self.assertIn(['A', 1], status['sequence']['evicted'])
                err = c.request('apply_seq', link='A', seq=1, expected=0, operations=[assign(66, 67)])
                self.assertEqual(err['error'], 'seq_evicted')
                reply = ok(c.request('apply_seq', link='C', seq=3, expected=8,
                                     operations=[assign(99, 100)]))
                self.assertEqual(reply['version'], 9)
                self.assertTrue(reply['replayed'])
            with Service(d) as again, again.client() as c:
                status = ok(c.request('status'))
                self.assertEqual(len(status['sequence']['retained']), 8)
                err = c.request('apply_seq', link='A', seq=1, expected=0, operations=[assign(66, 67)])
                self.assertEqual(err['error'], 'seq_evicted')

    def test_pending_abort_reconciliation_frees_the_sequence(self):
        from interval_span_map.store import SEQ_PENDING, SeqRecord, canonical, operations
        with tempfile.TemporaryDirectory() as d:
            with Store(d) as store:
                store.apply(0, [assign(0, 5)])  # logical version 1
                record = SeqRecord(0, 1, 1, canonical(operations([assign(9, 10)])), 2, 1)
                store.append_sequence(SEQ_PENDING, record)
                # The tree commit never happens; version stays 1 on close.
            with Store(d) as store:
                self.assertEqual(store.status()['version'], 1)
                reply = store.apply_seq('A', 1, 1, [assign(9, 10)])
                self.assertEqual(reply, {'version': 2, 'generation': 1, 'replayed': False})
            with Store(d) as store:
                self.assertEqual(store.status()['version'], 2)

    def test_compaction_kill_keeps_retention_and_eviction_judgement(self):
        plan = [('A', i) for i in range(1, 5)] + [('B', i) for i in range(1, 5)] + \
               [('C', i) for i in range(1, 3)]
        for phase in ('compact_before_publish', 'compact_after_publish'):
            with self.subTest(phase=phase), tempfile.TemporaryDirectory() as d:
                version = 0
                with Service(d) as server:
                    for link, seq in plan:
                        with server.client() as c:
                            version = ok(c.request('apply_seq', link=link, seq=seq,
                                                   expected=version,
                                                   operations=batch(link, seq)))['version']
                with Service(d) as server, server.client() as c:
                    before = ok(c.request('status'))['sequence']
                self._kill_at_phase(d, phase, {'op': 'compact'})
                with Service(d) as restarted, restarted.client() as c:
                    self.assertEqual(ok(c.request('status'))['sequence'], before)
                    err = c.request('apply_seq', link='A', seq=1, expected=0,
                                    operations=batch('A', 1))
                    self.assertEqual(err['error'], 'seq_evicted')
                    reply = ok(c.request('apply_seq', link='A', seq=4, expected=3,
                                         operations=batch('A', 4)))
                    self.assertEqual(reply['version'], 4)
                    current = ok(c.request('status'))['version']
                    nxt = ok(c.request('apply_seq', link='C', seq=3, expected=current,
                                       operations=batch('C', 3)))
                    self.assertEqual(nxt['version'], current + 1)


class SequenceLogFormatTests(unittest.TestCase):
    def test_log_rewrite_stays_bounded_and_survives_reopen(self):
        from interval_span_map.store import SEQ_REWRITE_FRAMES, decode_blob
        with tempfile.TemporaryDirectory() as d:
            with Store(d) as store:
                version = 0
                for i in range(1, 70):
                    link = LINKS[i % 3]
                    version = store.apply_seq(
                        link, store.seq_highwater.get(i % 3, 0) + 1,
                        version, [assign(i, i + 1)])['version']
                self.assertLess(store.seq_frames, SEQ_REWRITE_FRAMES + 10)
            with Store(d) as store:
                state = store.status()['sequence']
                self.assertEqual(len(state['retained']), 8)
                self.assertTrue(state['evicted'])
                # A retained record still replays from the compacted log.
                import base64
                top = state['retained'][0]
                idx = LINKS.index(top['link'])
                record = store.seq_records[(idx, top['seq'])]
                original = []
                for lo, hi, tag in decode_blob(record.blob):
                    if tag is None:
                        original.append(dict(op='clear', lo=lo, hi=hi))
                    else:
                        original.append(dict(op='assign', lo=lo, hi=hi,
                                             tag=base64.b64encode(tag).decode()))
                reply = store.apply_seq(top['link'], top['seq'], record.expected, original)
                self.assertTrue(reply['replayed'])
                self.assertEqual(reply['version'], top['version'])
                # An evicted key is judged before payload validation.
                with self.assertRaises(Exception) as ctx:
                    store.apply_seq(state['evicted'][0][0], state['evicted'][0][1], 0, [])
                self.assertEqual(ctx.exception.code, 'seq_evicted')
            with Store(d) as store:
                self.assertEqual(len(store.status()['sequence']['retained']), 8)

    def test_canonical_blob_roundtrip_and_corruption_rejected(self):
        ops = tuple(operations(batch('A', 1, 'YQ==')))
        blob = canonical(ops)
        self.assertEqual(decode_blob(blob), ops)
        with self.assertRaises(Corrupt):
            decode_blob(blob[:-1])
        with tempfile.TemporaryDirectory() as d:
            with Store(d) as store:
                store.apply_seq('A', 1, 0, batch('A', 1))
                data = (Path(d) / SEQ_INDEX_NAME).read_bytes()
                magic, kind, link, seq, *_ = SEQ_HEADER.unpack_from(data, 0)
                self.assertEqual((magic, kind, link, seq), (b'ISEQ', SEQ_PENDING, 0, 1))
                # Corrupt the frame type byte; the SEQ log must reject startup like the tree does.
                damaged = bytearray(data)
                damaged[4] = 99
                (Path(d) / SEQ_INDEX_NAME).write_bytes(bytes(damaged))
            with self.assertRaises(Corrupt):
                Store(d)


if __name__ == '__main__':
    unittest.main()

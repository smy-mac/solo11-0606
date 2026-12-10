"""Durable generations and in-process snapshots for the endpoint tree."""
import base64
import binascii
import collections
import contextlib
import fcntl
import hashlib
import os
import re
import stat
import struct
import threading
import time
import zlib
from dataclasses import dataclass
from pathlib import Path

from .tree import PAGE, MIN, Candidate, Capacity, Corrupt, decode, encode, scan
from .journal import (JOURNAL_NAME, MAX_GUARDS, SCOPE_LOOKBACK, append_record,
                      merge_windows, recover as recover_journal, windows_overlap)

LOW, HIGH = -(1 << 63), (1 << 63) - 1
MIB = 1024 ** 2
FRAME = struct.Struct('>4sI9Q32s')
ROOT = struct.Struct('>4s7Q')
FRAME_SIZE = FRAME.size + 4
ROOT_SIZE = ROOT.size + 4
NAME = re.compile(r'([1-9][0-9]{0,19})\.(pages|wal)')


class RequestError(Exception):
    code = 'invalid'


class Busy(RequestError):
    code = 'busy'


class Conflict(RequestError):
    code = 'conflict'


class StaleBase(RequestError):
    """Base version is too far behind or its write history is unavailable."""
    code = 'stale'


class Expired(RequestError):
    code = 'view_expired'


class Deadline(RequestError):
    code = 'timeout'


class Unknown(RequestError):
    code = 'result_unknown'


def coordinate(value):
    if type(value) is not int or not LOW <= value <= HIGH:
        raise RequestError('expected int64 coordinate')
    return value


def bounds(lo, hi):
    if coordinate(lo) > coordinate(hi):
        raise RequestError('reversed interval')
    return lo, hi


def operations(items):
    if not isinstance(items, list) or not 1 <= len(items) <= 16:
        raise RequestError('expected 1 to 16 operations')
    result = []
    for item in items:
        if not isinstance(item, dict) or item.get('op') not in ('assign', 'clear'):
            raise RequestError('expected assign or clear')
        assign = item['op'] == 'assign'
        if item.keys() != ({'op', 'lo', 'hi', 'tag'} if assign else {'op', 'lo', 'hi'}):
            raise RequestError('operation fields')
        lo, hi = bounds(item['lo'], item['hi'])
        tag = None
        if assign:
            text = item['tag']
            if not isinstance(text, str) or len(text) > 88:
                raise RequestError('expected bounded Base64')
            try:
                tag = base64.b64decode(text, validate=True)
            except (ValueError, binascii.Error) as exc:
                raise RequestError('invalid Base64') from exc
            if len(tag) > 64 or base64.b64encode(tag).decode('ascii') != text:
                raise RequestError('noncanonical Base64 or oversized tag')
        result.append((lo, hi, tag))
    return result


def base_version(value):
    if type(value) is not int or not 0 <= value < (1 << 64) - 1:
        raise RequestError('expected unsigned base version below exhaustion')
    return value


def guard_windows(items):
    """Validate the optional 0..16 explicit non-empty half-open windows."""
    if items is None:
        return []
    if not isinstance(items, list) or len(items) > MAX_GUARDS:
        raise RequestError('expected 0 to 16 guard windows')
    result = []
    for item in items:
        if isinstance(item, dict):
            if set(item) != {'lo', 'hi'}:
                raise RequestError('guard window fields')
            lo, hi = item['lo'], item['hi']
        elif isinstance(item, (list, tuple)) and len(item) == 2:
            lo, hi = item
        else:
            raise RequestError('expected guard window with lo and hi')
        lo, hi = bounds(lo, hi)
        if lo >= hi:
            raise RequestError('guard window must be non-empty')
        result.append((lo, hi))
    return result


def check_time(deadline):
    if callable(deadline):
        deadline()
        return
    if time.monotonic() >= deadline:
        raise Deadline('deadline elapsed')


def seal(data):
    return data + struct.pack('>I', zlib.crc32(data))


def unseal(data, layout):
    if len(data) != layout.size + 4 or seal(data[:-4])[-4:] != data[-4:]:
        raise Corrupt('metadata checksum or length')
    return layout.unpack(data[:-4])


@dataclass(frozen=True)
class Limits:
    intervals: int = 4096
    candidate_pages: int = 4096
    disk: int = 128 * MIB
    admission: int = 80 * MIB
    wal: int = 4 * MIB
    files: int = 64
    cache: int = 256
    views: int = 6
    view_seconds: float = 120

    def __post_init__(self):
        for name, field in self.__dataclass_fields__.items():
            if not 0 < getattr(self, name) <= field.default:
                raise ValueError(f'invalid limit: {name}')


@dataclass(frozen=True)
class Head:
    generation: int
    version: int
    root: int
    count: int
    pages: int
    wal: int
    checkpoint: int

    def encode(self):
        return seal(ROOT.pack(b'ISR1', *vars(self).values()))


def write(f, data):
    view = memoryview(data)
    while view:
        n = f.write(view)
        if not n:
            raise OSError('short write')
        view = view[n:]


class Store:
    def __init__(self, directory, limits=Limits(), *, _phase=None):
        self.limits = limits
        self.path = Path(directory)
        self.path.mkdir(parents=True, exist_ok=True)
        self.state = threading.Lock()
        self.writer = threading.Lock()
        self.cache_lock = threading.Lock()
        self.cache = collections.OrderedDict()
        self.metrics = collections.Counter()
        self.views = {}
        self.footprints = {}
        self.active = collections.Counter()
        self.retired = {}
        self.failed = False
        self.closed = False
        self.phase = _phase
        self.lockfd = self.dirfd = None
        try:
            self.dirfd = os.open(self.path, os.O_RDONLY | os.O_DIRECTORY)
            flags = os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK
            try:
                self.lockfd = os.open('LOCK', flags, dir_fd=self.dirfd)
            except FileNotFoundError:
                with os.scandir(self.path) as listing:
                    if any(entry.name != 'LOCK' for entry in listing):
                        raise Corrupt('missing lock in existing directory')
                self.lockfd = os.open('LOCK', flags | os.O_CREAT, 0o600, dir_fd=self.dirfd)
            if not stat.S_ISREG(os.fstat(self.lockfd).st_mode):
                raise Corrupt('invalid lock file')
            try:
                fcntl.flock(self.lockfd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise Busy('data directory locked') from exc
            self.open(time.monotonic() + 45)
        except BaseException:
            self.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def close(self):
        """Close after callers have stopped issuing operations and joined their readers."""
        if not self.closed:
            self.closed = True
            for fd in (self.lockfd, self.dirfd):
                if fd is not None:
                    os.close(fd)

    def sync_dir(self):
        os.fsync(self.dirfd)

    def inventory(self):
        found = {}
        total = 0
        with os.scandir(self.path) as listing:
            for entry in listing:
                try:
                    s = entry.stat(follow_symlinks=False)
                except FileNotFoundError:
                    # A concurrent status scan can race retired-file unlink or root rename.
                    continue
                if (not stat.S_ISREG(s.st_mode) or s.st_nlink != 1 or
                        entry.name not in ('LOCK', 'ROOT', 'ROOT.next', JOURNAL_NAME)
                        and not NAME.fullmatch(entry.name)):
                    raise Corrupt('unexpected directory entry: ' + entry.name)
                found[entry.name] = s.st_size
                total += s.st_size
                if len(found) > self.limits.files or total > self.limits.disk:
                    raise Capacity('managed directory limit')
        if found.get('LOCK') != 0 or any(found.get(n, 0) > ROOT_SIZE for n in ('ROOT', 'ROOT.next')):
            raise Corrupt('metadata size')
        if any(size > self.limits.wal for name, size in found.items() if name.endswith('.wal')):
            raise Corrupt('WAL size')
        return found, total

    def file(self, gen, suffix):
        return self.path / f'{gen}.{suffix}'

    def read(self, gen, ident):
        key = gen, ident
        with self.cache_lock:
            node = self.cache.get(key)
            if node is not None:
                self.cache.move_to_end(key)
                self.metrics['cache_hits'] += 1
                return node
        with self.file(gen, 'pages').open('rb', buffering=0) as f:
            data = os.pread(f.fileno(), PAGE, (ident - 1) * PAGE)
        node = decode(data, gen, ident)
        with self.cache_lock:
            self.metrics['page_reads'] += 1
            self.cache[key] = node
            if len(self.cache) > self.limits.cache:
                self.cache.popitem(last=False)
        return node

    def open(self, deadline):
        found, _ = self.inventory()
        if 'ROOT' not in found:
            if found.keys() != {'LOCK'}:
                raise Corrupt('missing authoritative root')
            head = Head(1, 0, 0, 0, 0, FRAME_SIZE, 0)
            self.persist(None, head, [], lambda: check_time(deadline))
            self.head = head
            self.height = 0
            return
        magic, *values = unseal((self.path / 'ROOT').read_bytes(), ROOT)
        h = Head(*values)
        pages, wal = (self.file(h.generation, suffix) for suffix in ('pages', 'wal'))
        if (magic != b'ISR1' or not h.generation or h.root > h.pages or
                not FRAME_SIZE <= h.wal <= self.limits.wal or h.wal % FRAME_SIZE or
                found.get(pages.name, -1) < h.pages * PAGE or found.get(wal.name, -1) < h.wal or
                h.count > self.limits.intervals or h.checkpoint > h.version):
            raise Corrupt('root bounds or committed file truncated')
        self.validate_log(h, pages, wal, deadline)
        self.height = self.validate_tree(h, deadline)
        # Every committed byte is checked before the first repair or unlink.
        for path, end in ((pages, h.pages * PAGE), (wal, h.wal)):
            if found[path.name] > end:
                with path.open('r+b') as f:
                    f.truncate(end)
                    os.fsync(f.fileno())
        for name in found.keys() - {'LOCK', 'ROOT', JOURNAL_NAME, pages.name, wal.name}:
            (self.path / name).unlink()
        self.sync_dir()
        self.head = h
        # Footprint history is independent of generations and survives
        # compaction; reconcile torn/orphan tails against the root version.
        self.footprints = recover_journal(self.path, h.version)

    def validate_log(self, h, pages, wal, deadline):
        root = end = count = 0
        version = h.checkpoint
        with pages.open('rb') as pf, wal.open('rb') as wf:
            for seq in range(h.wal // FRAME_SIZE):
                check_time(deadline)
                magic, length, gen, index, before, after, old, new, first, last, live, digest = unseal(wf.read(FRAME_SIZE), FRAME)
                if (magic != b'ISW1' or length != FRAME_SIZE or gen != h.generation or index != seq or
                        before != version or after != version + bool(seq) or old != root or
                        first != end or not first <= last <= h.pages or new > last or
                        live > self.limits.intervals or bool(live) != bool(new) or
                        last - first > self.limits.candidate_pages):
                    raise Corrupt('WAL chain')
                checksum = hashlib.sha256()
                for number in range(first + 1, last + 1):
                    check_time(deadline)
                    data = pf.read(PAGE)
                    decode(data, gen, number)
                    checksum.update(data)
                if checksum.digest() != digest:
                    raise Corrupt('WAL page digest')
                version, root, end, count = after, new, last, live
        if (version, root, end, count) != (h.version, h.root, h.pages, h.count):
            raise Corrupt('WAL does not match authority')

    def validate_tree(self, h, deadline):
        seen = set()
        previous = None
        count = 0

        def visit(ident, level=None, expected=None):
            nonlocal previous, count
            check_time(deadline)
            if ident in seen or not 0 < ident <= h.pages:
                raise Corrupt('duplicate or invalid child')
            seen.add(ident)
            node = self.read(h.generation, ident)
            if level is not None:
                if node.level != level or node.ref(ident) != expected or len(node.entries) < MIN:
                    raise Corrupt('child level, bounds or occupancy')
            elif node.level and len(node.entries) < 2:
                raise Corrupt('uncollapsed root')
            if node.level:
                for ref in node.entries:
                    visit(ref[2], node.level - 1, ref)
            else:
                for lo, hi, tag in node.entries:
                    if previous and (previous[0] > lo or previous == (lo, tag)):
                        raise Corrupt('overlap or unmerged neighbors')
                    previous = hi, tag
                    count += 1
                    if count > h.count:
                        raise Corrupt('tree count overflow')
            return node.level + 1

        height = visit(h.root) if h.root else 0
        if count != h.count:
            raise Corrupt('tree count mismatch')
        return height

    def persist(self, old, new, data, check, footprint=None):
        same = old is not None and old.generation == new.generation
        first = old.pages if same else 0
        base_wal = old.wal if same else 0
        found, size = self.inventory()
        ceiling = self.limits.admission if same else self.limits.disk
        if (size + len(data) * PAGE + FRAME_SIZE + ROOT_SIZE > min(ceiling, self.limits.disk) or
                len(found) + 1 + (0 if same else 2) > self.limits.files or new.wal > self.limits.wal):
            raise Capacity('commit reservation')
        digest = hashlib.sha256()
        for page in data:
            check()
            digest.update(page)
        frame = seal(FRAME.pack(b'ISW1', FRAME_SIZE, new.generation, base_wal // FRAME_SIZE,
                                old.version if same else new.version, new.version, old.root if same else 0,
                                new.root, first, new.pages, new.count, digest.digest()))
        check()
        stage = 'commit' if same else 'compact' if old else 'initialize'
        mode = 'ab' if same else 'xb'
        try:
            with self.file(new.generation, 'wal').open(mode, buffering=0) as f:
                self.write_phase(f, frame, stage + '_wal_half')
                os.fsync(f.fileno())
            with self.file(new.generation, 'pages').open(mode, buffering=0) as f:
                for i, page in enumerate(data):
                    if not i:
                        self.write_phase(f, page, stage + '_page_half')
                    else:
                        write(f, page)
                os.fsync(f.fileno())
            if not same:
                self.sync_dir()
            if self.phase:
                self.phase(stage + '_before_publish')
            with (self.path / 'ROOT.next').open('xb', buffering=0) as f:
                write(f, new.encode())
                os.fsync(f.fileno())
            os.replace(self.path / 'ROOT.next', self.path / 'ROOT')
            self.sync_dir()
            if footprint is not None:
                # The root is now the commit point; make the matching write
                # footprint durable before any post-publish barrier/reply so
                # a kill at either boundary recovers tree and history together.
                journal_version, journal_spans = footprint
                append_record(self.path, journal_version, journal_spans)
            if self.phase:
                self.phase(stage + '_after_publish')
        except BaseException as exc:
            with self.state:
                self.failed = True
            raise Unknown('durability uncertain; reopen required') from exc

    def write_phase(self, f, data, phase):
        if self.phase:
            mid = len(data) // 2
            write(f, data[:mid])
            self.phase(phase)
            data = data[mid:]
        write(f, data)

    def available(self):
        if self.failed or self.closed:
            raise Unknown('store unavailable; reopen required')

    def apply(self, expected, items, *, deadline=float('inf')):
        if type(expected) is not int or not 0 <= expected < (1 << 64) - 1:
            raise RequestError('expected unsigned version below exhaustion')
        ops = operations(items)
        with self.mutation_lock(deadline):
            self.available()
            old = self.head
            check = lambda: check_time(deadline)
            check()
            # The global optimistic check is intentionally unchanged.
            if expected != old.version:
                raise Conflict('version changed')
            return self._commit_apply(old, ops, check)

    def scoped_apply(self, base, guards, items, *, deadline=float('inf')):
        """Commit ``items`` only if no batch after ``base`` wrote the scope.

        The protection scope is the caller's guard windows union the
        non-empty spans of this batch's operations.  The decision and the
        commit run under the same writer lock, so competing connections are
        linearized: the later decision observes the earlier committed batch.
        """
        base = base_version(base)
        windows = guard_windows(guards)
        ops = operations(items)
        with self.mutation_lock(deadline):
            self.available()
            old = self.head
            check = lambda: check_time(deadline)
            check()
            current = old.version
            if base > current:
                raise RequestError('base version is in the future; reread')
            if base != current:
                if current - base > SCOPE_LOOKBACK:
                    raise StaleBase('base is more than 32 committed batches behind; reread')
                for version in range(base + 1, current + 1):
                    if version not in self.footprints:
                        raise StaleBase('base history is not continuously available; reread')
            scope = merge_windows(list(windows) +
                                  [(lo, hi) for lo, hi, _tag in ops if lo < hi])
            if scope:
                for version in range(base + 1, current + 1):
                    recorded = self.footprints.get(version)
                    if recorded and windows_overlap(scope, recorded):
                        raise Conflict('protected range was written after the base version')
            return self._commit_apply(old, ops, check)

    def compact(self, *, deadline=float('inf')):
        with self.mutation_lock(deadline):
            self.available()
            old = self.head
            check = lambda: check_time(deadline)
            check()
            if old.generation == (1 << 64) - 1:
                raise Capacity('generation exhausted')
            return self._commit_compaction(old, check)

    @contextlib.contextmanager
    def mutation_lock(self, deadline):
        check_time(deadline)
        while not self.writer.acquire(timeout=.05):
            check_time(deadline)
        try:
            yield
        finally:
            self.writer.release()

    def _commit_apply(self, old, items, check):
        """Build and durably publish one same-generation apply batch."""
        read = lambda ident: self.read(old.generation, ident)
        candidate = Candidate(read, old.pages, old.root, old.count,
                             self.limits.candidate_pages, check)
        for lo, hi, tag in items:
            candidate.replace(lo, hi, tag, self.limits.intervals)
            candidate.retain_reachable()
        # Encode one page at a time in persist; candidate nodes share unaffected entries.
        gen = old.generation
        pages = EncodedPages(gen, candidate.base, candidate.nodes)
        version = old.version + 1
        h = Head(gen, version, candidate.root, candidate.count,
                 candidate.base + len(pages), old.wal + FRAME_SIZE, old.checkpoint)
        height = candidate.read(h.root).level + 1 if h.root else 0
        # The footprint is persisted inside publish, after ROOT replacement
        # and before the post-publish barrier/reply.
        spans = merge_windows((lo, hi) for lo, hi, _tag in items if lo < hi)
        self.persist(old, h, pages, check, footprint=(version, spans))
        with self.state:
            self.head = h
            self.height = height
        self.footprints[version] = spans
        with self.cache_lock:
            self.metrics['splits'] += candidate.splits
            self.metrics['merges'] += candidate.merges
        return {'version': h.version, 'generation': h.generation}

    def _commit_compaction(self, old, check):
        """Rebuild the live tree into a compact new generation."""
        read = lambda ident: self.read(old.generation, ident)
        candidate = Candidate(read, 0, 0, old.count, self.limits.candidate_pages, check)
        entries = []
        for entry in scan(read, old.root, LOW):
            check()
            entries.append(entry)
        candidate.rebuild(entries)
        gen = old.generation + 1
        pages = EncodedPages(gen, candidate.base, candidate.nodes)
        h = Head(gen, old.version, candidate.root, candidate.count,
                 candidate.base + len(pages), FRAME_SIZE, old.version)
        height = candidate.read(h.root).level + 1 if h.root else 0
        self.persist(old, h, pages, check)
        with self.state:
            self.head = h
            self.height = height
            self.retired[old.generation] = old.pages * PAGE + old.wal
        with self.cache_lock:
            self.metrics['splits'] += candidate.splits
            self.metrics['merges'] += candidate.merges
            self.metrics['compaction_bytes'] += len(pages) * PAGE + FRAME_SIZE
        return {'version': h.version, 'generation': h.generation}

    def expire(self):
        now = time.monotonic()
        for token, (_, _, expires) in list(self.views.items()):
            if now >= expires:
                del self.views[token]

    def pin(self, owner):
        import secrets
        token = secrets.token_hex(16)
        with self.state:
            self.available()
            self.expire()
            if len(self.views) >= self.limits.views:
                raise Capacity('view limit')
            h = self.head
            self.views[token] = owner, h, time.monotonic() + self.limits.view_seconds
        return {'view': token, 'version': h.version, 'generation': h.generation}

    def view(self, owner, token):
        self.expire()
        if not isinstance(token, str) or token not in self.views or self.views[token][0] is not owner:
            raise Expired('unknown, expired or released view')
        return self.views[token][1]

    def release(self, owner, token):
        with self.state:
            self.view(owner, token)
            del self.views[token]
        return {}

    def disconnect(self, owner):
        with self.state:
            for token, (client, _, _) in list(self.views.items()):
                if client is owner:
                    del self.views[token]

    @contextlib.contextmanager
    def snapshot(self, owner, token):
        with self.state:
            self.available()
            h = self.view(owner, token)
            self.active[h.generation] += 1
        try:
            yield h
        finally:
            with self.state:
                self.active[h.generation] -= 1
                if not self.active[h.generation]:
                    del self.active[h.generation]

    def point(self, owner, token, x, *, deadline=float('inf')):
        coordinate(x)
        with self.snapshot(owner, token) as h:
            item = next(scan(lambda i: self.read(h.generation, i), h.root, x), None)
            tag = base64.b64encode(item[2]).decode() if item and item[0] <= x < item[1] else None
            check_time(deadline)
            return {'version': h.version, 'tag': tag}

    def window(self, owner, token, lo, hi, *, deadline=float('inf')):
        bounds(lo, hi)
        with self.snapshot(owner, token) as h:
            entries = []
            if lo < hi:
                for start, end, tag in scan(lambda i: self.read(h.generation, i), h.root, lo):
                    check_time(deadline)
                    if start >= hi:
                        break
                    if end > lo:
                        entries.append([max(start, lo), min(end, hi), base64.b64encode(tag).decode()])
            check_time(deadline)
            return {'version': h.version, 'intervals': entries}

    def collect(self):
        if not self.writer.acquire(blocking=False):
            return
        try:
            self.available()
            with self.state:
                self.expire()
                protected = {h.generation for _, h, _ in self.views.values()} | self.active.keys()
                removable = self.retired.keys() - protected
            for gen in removable:
                for suffix in ('pages', 'wal'):
                    self.file(gen, suffix).unlink()
                self.sync_dir()
                with self.state:
                    reclaimed = self.retired.pop(gen)
                with self.cache_lock:
                    self.metrics['reclaimed_bytes'] += reclaimed
                    for key in list(self.cache):
                        if key[0] == gen:
                            del self.cache[key]
        except OSError as exc:
            with self.state:
                self.failed = True
            raise Unknown('retired generation cleanup failed; reopen required') from exc
        finally:
            self.writer.release()

    def status(self):
        with self.state:
            self.available()
            self.expire()
            h = self.head
            result = dict(version=h.version, generation=h.generation, tree_height=self.height,
                          intervals=h.count, page_end=h.pages * PAGE, wal_end=h.wal,
                          pinned_views=len(self.views), active_reads=sum(self.active.values()),
                          pending_bytes=sum(self.retired.values()),
                          scope_history=len(self.footprints), scope_lookback=SCOPE_LOOKBACK)
        with self.cache_lock:
            for name in ('page_reads', 'cache_hits', 'splits', 'merges', 'compaction_bytes', 'reclaimed_bytes'):
                result[name] = self.metrics[name]
        result['managed_bytes'] = self.inventory()[1]
        return result


class EncodedPages:
    def __init__(self, gen, base, nodes):
        self.gen, self.base, self.nodes = gen, base, nodes

    def __len__(self):
        return len(self.nodes)

    def __iter__(self):
        for number, node in enumerate(self.nodes, self.base + 1):
            yield encode(self.gen, number, node)

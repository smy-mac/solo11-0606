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

LOW, HIGH = -(1 << 63), (1 << 63) - 1
MIB = 1024 ** 2
FRAME = struct.Struct('>4sI9Q32s')
ROOT = struct.Struct('>4s7Q')
GUARD_HEAD = struct.Struct('>4sQQQ')
FRAME_SIZE = FRAME.size + 4
ROOT_SIZE = ROOT.size + 4
GUARD_HEAD_SIZE = GUARD_HEAD.size + 4
GUARD_TOTAL = GUARD_HEAD_SIZE + PAGE + 4
GUARD_NAME = 'GUARD'
GUARD_NEXT = 'GUARD.next'
NAME = re.compile(r'([1-9][0-9]{0,19})\.(pages|wal)')


class RequestError(Exception):
    code = 'invalid'


class Busy(RequestError):
    code = 'busy'


class Conflict(RequestError):
    code = 'conflict'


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
class Guard:
    """Recovery parity for every raw page of one committed generation.

    ``parity`` is the XOR of the complete 4096-byte images of pages
    1..``pages`` of ``generation``.  A single flipped page is reconstructed
    as ``parity XOR XOR(every other page)``; the page's own CRC identifies
    the unique damaged page.
    """
    generation: int
    pages: int
    version: int
    parity: bytes

    def encode(self):
        head = seal(GUARD_HEAD.pack(b'ISG1', self.generation, self.pages, self.version))
        return head + self.parity + struct.pack('>I', zlib.crc32(self.parity))


def decode_guard(raw):
    if len(raw) != GUARD_TOTAL:
        raise Corrupt('guard size')
    head = raw[:GUARD_HEAD.size]
    stored_head_crc = struct.unpack('>I', raw[GUARD_HEAD.size:GUARD_HEAD_SIZE])[0]
    if zlib.crc32(head) != stored_head_crc:
        raise Corrupt('guard header checksum')
    magic, generation, pages, version = GUARD_HEAD.unpack(head)
    if magic != b'ISG1' or not generation or pages > (1 << 64) - 1:
        raise Corrupt('guard header')
    parity = raw[GUARD_HEAD_SIZE:GUARD_HEAD_SIZE + PAGE]
    if zlib.crc32(parity) != struct.unpack('>I', raw[-4:])[0]:
        raise Corrupt('guard parity checksum')
    return Guard(generation, pages, version, parity)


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
        self.active = collections.Counter()
        self.retired = {}
        self.failed = False
        self.closed = False
        self.phase = _phase
        self.guard = None
        self.hwm_bytes = 0
        self.hwm_breakdown = None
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

    def note_hwm(self):
        """Record the current logical-length sum if it sets a process HWM.

        Called at every managed-file length transition (WAL/page appends,
        guard/root publication, cleanup and reclamation), so the high-water
        mark covers in-flight data, temp names and old/new generation
        coexistence without relying on external sampling timing.
        """
        try:
            found, total = self.inventory()
        except (Capacity, Corrupt, OSError):
            return
        if total > self.hwm_bytes:
            self.hwm_bytes = total
            self.hwm_breakdown = {name: size for name, size in found.items()}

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
                        entry.name not in ('LOCK', 'ROOT', 'ROOT.next', GUARD_NAME, GUARD_NEXT)
                        and not NAME.fullmatch(entry.name)):
                    raise Corrupt('unexpected directory entry: ' + entry.name)
                found[entry.name] = s.st_size
                total += s.st_size
                if len(found) > self.limits.files or total > self.limits.disk:
                    raise Capacity('managed directory limit')
        if found.get('LOCK') != 0 or any(found.get(n, 0) > ROOT_SIZE for n in ('ROOT', 'ROOT.next')):
            raise Corrupt('metadata size')
        if found.get(GUARD_NAME, 0) not in (0, GUARD_TOTAL):
            raise Corrupt('guard size')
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

    def load_guard(self, found):
        if GUARD_NAME not in found:
            return None
        return decode_guard((self.path / GUARD_NAME).read_bytes())

    def open(self, deadline):
        found, _ = self.inventory()
        if 'ROOT' not in found:
            if found.keys() != {'LOCK'}:
                raise Corrupt('missing authoritative root')
            head = Head(1, 0, 0, 0, 0, FRAME_SIZE, 0)
            self.persist(None, head, [], lambda: check_time(deadline))
            self.head = head
            self.height = 0
            self.guard = None
            return
        magic, *values = unseal((self.path / 'ROOT').read_bytes(), ROOT)
        h = Head(*values)
        pages, wal = (self.file(h.generation, suffix) for suffix in ('pages', 'wal'))
        if (magic != b'ISR1' or not h.generation or h.root > h.pages or
                not FRAME_SIZE <= h.wal <= self.limits.wal or h.wal % FRAME_SIZE or
                found.get(pages.name, -1) < h.pages * PAGE or found.get(wal.name, -1) < h.wal or
                h.count > self.limits.intervals or h.checkpoint > h.version):
            raise Corrupt('root bounds or committed file truncated')
        guard = self.load_guard(found)
        self.guard = guard
        # A protected directory may carry exactly one flipped complete page.
        # Repair it from the XOR parity before the strict log/tree validation.
        if guard is not None and guard.generation == h.generation and guard.pages == h.pages:
            self.recover_damaged_pages(h, guard, deadline)
        self.validate_log(h, pages, wal, deadline)
        self.height = self.validate_tree(h, deadline)
        # Every committed byte is checked before the first repair or unlink.
        for path, end in ((pages, h.pages * PAGE), (wal, h.wal)):
            if found[path.name] > end:
                with path.open('r+b') as f:
                    f.truncate(end)
                    os.fsync(f.fileno())
        keep = {'LOCK', 'ROOT', GUARD_NAME, pages.name, wal.name}
        for name in found.keys() - keep:
            (self.path / name).unlink()
        self.sync_dir()
        self.head = h
        if guard is not None and (guard.generation != h.generation or guard.pages != h.pages):
            # The guard described a transaction that ROOT did not commit (a
            # crash between GUARD and ROOT publication).  ROOT is the sole
            # authority and every committed page just validated, so rebuild
            # the parity for the authoritative generation and persist it.
            parity = self.xor_page_range(h, 1, h.pages, deadline)
            rebuilt = Guard(h.generation, h.pages, h.version, parity)
            self.install_guard(rebuilt, lambda: check_time(deadline))
            self.guard = rebuilt
        self.note_hwm()

    def xor_page_range(self, h, first, last, deadline=None):
        """XOR the raw images of pages ``first..last`` (1-based) in gen h."""
        acc = 0
        with self.file(h.generation, 'pages').open('rb', buffering=0) as f:
            for ident in range(first, last + 1):
                if deadline is not None:
                    check_time(deadline)
                data = os.pread(f.fileno(), PAGE, (ident - 1) * PAGE)
                if len(data) != PAGE:
                    raise Corrupt('committed page truncated')
                acc ^= int.from_bytes(data, 'big')
        return acc.to_bytes(PAGE, 'big')

    def install_guard(self, guard, check, phase_name='guard_half'):
        """Atomically publish a guard record and persist its directory entry."""
        payload = guard.encode()
        check()
        with (self.path / GUARD_NEXT).open('xb', buffering=0) as f:
            self.write_phase(f, payload, phase_name)
            os.fsync(f.fileno())
        self.note_hwm()  # GUARD.next coexists with the previous GUARD
        os.replace(self.path / GUARD_NEXT, self.path / GUARD_NAME)
        self.sync_dir()
        self.note_hwm()

    def recover_damaged_pages(self, h, guard, deadline):
        """Find the unique CRC-bad committed page and restore it from parity."""
        path = self.file(h.generation, 'pages')
        bad = []
        with path.open('rb', buffering=0) as f:
            for ident in range(1, h.pages + 1):
                check_time(deadline)
                data = os.pread(f.fileno(), PAGE, (ident - 1) * PAGE)
                if len(data) != PAGE:
                    raise Corrupt('committed page truncated')
                if zlib.crc32(data[:-4]) != struct.unpack('>I', data[-4:])[0]:
                    bad.append(ident)
        if not bad:
            return 0
        if len(bad) != 1:
            raise Corrupt(f'{len(bad)} data pages damaged; single-page recovery refuses')
        ident = bad[0]
        if self.phase:
            self.phase('recovery_before_restore')
        # restored = parity XOR XOR(all pages except the damaged one); the
        # damaged page itself is never read into the reconstruction.
        acc = int.from_bytes(guard.parity, 'big')
        with path.open('rb', buffering=0) as f:
            for other in range(1, h.pages + 1):
                if other == ident:
                    continue
                check_time(deadline)
                data = os.pread(f.fileno(), PAGE, (other - 1) * PAGE)
                if len(data) != PAGE:
                    raise Corrupt('committed page truncated during recovery')
                acc ^= int.from_bytes(data, 'big')
        restored = acc.to_bytes(PAGE, 'big')
        node = decode(restored, h.generation, ident)
        if encode(h.generation, ident, node) != restored:
            raise Corrupt('reconstructed page failed canonical verification')
        with path.open('r+b', buffering=0) as f:
            f.seek((ident - 1) * PAGE)
            if self.phase:
                mid = PAGE // 2
                write(f, restored[:mid])
                self.phase('recovery_restore_half')
                write(f, restored[mid:])
            else:
                write(f, restored)
            os.fsync(f.fileno())
        if self.phase:
            self.phase('recovery_after_rewrite')
        with self.cache_lock:
            self.metrics['recovery_repairs'] += 1
        return 1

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

    def persist(self, old, new, data, check):
        same = old is not None and old.generation == new.generation
        first = old.pages if same else 0
        base_wal = old.wal if same else 0
        found, size = self.inventory()
        ceiling = self.limits.admission if same else self.limits.disk
        guarded = self.guard is not None
        guard_files = 1 if guarded else 0  # GUARD.next coexists with GUARD
        guard_bytes = GUARD_TOTAL if guarded else 0
        if (size + len(data) * PAGE + FRAME_SIZE + ROOT_SIZE + guard_bytes > min(ceiling, self.limits.disk) or
                len(found) + 1 + (0 if same else 2) + guard_files > self.limits.files or
                new.wal > self.limits.wal):
            raise Capacity('commit reservation')
        digest = hashlib.sha256()
        parity_acc = 0
        for page in data:
            check()
            digest.update(page)
            parity_acc ^= int.from_bytes(page, 'big')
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
            self.note_hwm()
            if not same:
                self.sync_dir()
            if self.phase:
                self.phase(stage + '_before_publish')
            if guarded:
                # The guard always describes the head this transaction is
                # about to publish: extend the XOR parity by the appended
                # pages for a same-generation write, or start fresh for a
                # compacted generation whose pages are all in ``data``.
                if same:
                    new_parity = (int.from_bytes(self.guard.parity, 'big')
                                  ^ parity_acc).to_bytes(PAGE, 'big')
                else:
                    new_parity = parity_acc.to_bytes(PAGE, 'big')
                new_guard = Guard(new.generation, new.pages, new.version, new_parity)
                self.install_guard(new_guard, check, stage + '_guard_half')
                self.guard = new_guard
            with (self.path / 'ROOT.next').open('xb', buffering=0) as f:
                write(f, new.encode())
                os.fsync(f.fileno())
            self.note_hwm()  # ROOT and the fully written ROOT.next coexist
            os.replace(self.path / 'ROOT.next', self.path / 'ROOT')
            self.sync_dir()
            self.note_hwm()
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
        return self.mutate(expected, operations(items), deadline)

    def compact(self, *, deadline=float('inf')):
        return self.mutate(None, None, deadline)

    def protect(self, *, deadline=float('inf')):
        """Enable single-page recovery for the current committed generation.

        The logical version and the visible interval state are untouched.
        The guard parity is built from every committed page; later writes
        and compactions refresh it inside their publish transaction, and the
        GUARD file makes the protection survive restart.
        """
        with self.mutation_lock(deadline):
            self.available()
            check = lambda: check_time(deadline)
            check()
            h = self.head
            found, total = self.inventory()
            if len(found) + 1 > self.limits.files or total + GUARD_TOTAL > self.limits.disk:
                raise Capacity('protection reservation')
            parity = self.xor_page_range(h, 1, h.pages, deadline)
            guard = Guard(h.generation, h.pages, h.version, parity)
            self.install_guard(guard, check)
            with self.state:
                self.guard = guard
                self.metrics['protection_enables'] += 1
            return {'version': h.version, 'generation': h.generation,
                    'protected': True, 'guard_pages': h.pages}

    @contextlib.contextmanager
    def mutation_lock(self, deadline):
        check_time(deadline)
        while not self.writer.acquire(timeout=.05):
            check_time(deadline)
        try:
            yield
        finally:
            self.writer.release()

    def mutate(self, expected, items, deadline):
        with self.mutation_lock(deadline):
            self.available()
            old = self.head
            check = lambda: check_time(deadline)
            check()
            if items is not None and expected != old.version:
                raise Conflict('version changed')
            same = items is not None
            if not same and old.generation == (1 << 64) - 1:
                raise Capacity('generation exhausted')
            read = lambda ident: self.read(old.generation, ident)
            candidate = Candidate(read, old.pages if same else 0, old.root if same else 0,
                                  old.count, self.limits.candidate_pages, check)
            if same:
                for lo, hi, tag in items:
                    candidate.replace(lo, hi, tag, self.limits.intervals)
                    candidate.retain_reachable()
            else:
                entries = []
                for entry in scan(read, old.root, LOW):
                    check()
                    entries.append(entry)
                candidate.rebuild(entries)
            # Encode one page at a time in persist; candidate nodes share unaffected entries.
            gen = old.generation + (not same)
            pages = EncodedPages(gen, candidate.base, candidate.nodes)
            h = Head(gen, old.version + same, candidate.root, candidate.count,
                     candidate.base + len(pages), (old.wal if same else 0) + FRAME_SIZE,
                     old.checkpoint if same else old.version)
            height = candidate.read(h.root).level + 1 if h.root else 0
            self.persist(old, h, pages, check)
            with self.state:
                self.head = h
                self.height = height
                if not same:
                    self.retired[old.generation] = old.pages * PAGE + old.wal
            with self.cache_lock:
                self.metrics['splits'] += candidate.splits
                self.metrics['merges'] += candidate.merges
                if not same:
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
                self.note_hwm()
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
            guard = self.guard
            result = dict(version=h.version, generation=h.generation, tree_height=self.height,
                          intervals=h.count, page_end=h.pages * PAGE, wal_end=h.wal,
                          pinned_views=len(self.views), active_reads=sum(self.active.values()),
                          pending_bytes=sum(self.retired.values()),
                          protected=guard is not None,
                          guard_generation=guard.generation if guard is not None else 0,
                          guard_pages=guard.pages if guard is not None else 0)
        with self.cache_lock:
            for name in ('page_reads', 'cache_hits', 'splits', 'merges', 'compaction_bytes',
                         'reclaimed_bytes', 'recovery_repairs', 'protection_enables'):
                result[name] = self.metrics[name]
        found, managed = self.inventory()
        result['managed_bytes'] = managed
        if managed > self.hwm_bytes:
            self.hwm_bytes = managed
            self.hwm_breakdown = dict(found)
        result['hwm_bytes'] = self.hwm_bytes
        result['hwm_breakdown'] = self.hwm_breakdown
        return result


class EncodedPages:
    def __init__(self, gen, base, nodes):
        self.gen, self.base, self.nodes = gen, base, nodes

    def __len__(self):
        return len(self.nodes)

    def __iter__(self):
        for number, node in enumerate(self.nodes, self.base + 1):
            yield encode(self.gen, number, node)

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
FRAME_SIZE = FRAME.size + 4
ROOT_SIZE = ROOT.size + 4
NAME = re.compile(r'([1-9][0-9]{0,19})\.(pages|wal)')
ROOM = re.compile(r'import-([0-9a-f]{32})\.room')
SIDE = re.compile(r'import-([0-9a-f]{32})\.room\.(done|cancel)')
META = struct.Struct('>4s16sqqQ')
RECORD = struct.Struct('>4s16sQI')
MARK = struct.Struct('>QQQ')
META_SIZE = META.size + 4
RECORD_SIZE = RECORD.size + 4
MAX_SHARDS = 32
MAX_CHUNK = 32
SLOT = MAX_CHUNK * 82
CHUNK_MAGIC = b'ISC1'
MARK_MAGIC = b'ISU1'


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


class ImportGone(RequestError):
    code = 'import_unknown'


def coordinate(value):
    if type(value) is not int or not LOW <= value <= HIGH:
        raise RequestError('expected int64 coordinate')
    return value


def bounds(lo, hi):
    if coordinate(lo) > coordinate(hi):
        raise RequestError('reversed interval')
    return lo, hi


def span(lo, hi):
    """Validate a non-empty half-open window."""
    lo, hi = bounds(lo, hi)
    if lo >= hi:
        raise RequestError('empty window')
    return lo, hi


def tag(value):
    if not isinstance(value, str) or len(value) > 88:
        raise RequestError('expected bounded Base64')
    try:
        raw = base64.b64decode(value, validate=True)
    except (ValueError, binascii.Error) as exc:
        raise RequestError('invalid Base64') from exc
    if len(raw) > 64 or base64.b64encode(raw).decode('ascii') != value:
        raise RequestError('noncanonical Base64 or oversized tag')
    return raw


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
        tag_value = None
        if assign:
            tag_value = tag(item['tag'])
        result.append((lo, hi, tag_value))
    return result


def chunks(value):
    """Validate one shard: numbered intervals inside the declared window."""
    if not isinstance(value, list) or not 1 <= len(value) <= MAX_CHUNK:
        raise RequestError('expected 1 to %d intervals per shard' % MAX_CHUNK)
    result = []
    for item in value:
        if not isinstance(item, dict) or item.get('op') not in ('assign', 'clear'):
            raise RequestError('expected assign or clear')
        assign = item['op'] == 'assign'
        if item.keys() != ({'op', 'lo', 'hi', 'tag'} if assign else {'op', 'lo', 'hi'}):
            raise RequestError('interval fields')
        lo, hi = bounds(item['lo'], item['hi'])
        if lo == hi:
            raise RequestError('empty interval')
        tag_value = tag(item['tag']) if assign else None
        result.append((lo, hi, tag_value))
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


@dataclass
class ImportSession:
    """Durable staging state for one resumable segmented import."""
    token: str
    lo: int
    hi: int
    total: int
    shards: dict
    pending: int = 0
    publishing: bool = False


def room_bytes(total):
    """Logical size of a staging room: metadata, per-shard index and fixed slots."""
    return META_SIZE + (RECORD_SIZE + SLOT) * total


def room_name(token):
    return f'import-{token}.room'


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
        self.imports_lock = threading.Lock()
        self.cache_lock = threading.Lock()
        self.cache = collections.OrderedDict()
        self.metrics = collections.Counter()
        self.views = {}
        self.active = collections.Counter()
        self.retired = {}
        self.imports = {}
        self.failed = False
        self.closed = False
        self.phase = _phase
        self.lockfd = self.dirfd = None
        self._master = False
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
            self._master = True
            self.open(time.monotonic() + 45)
        except BaseException:
            self._master = False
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
            if self._master:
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
                        entry.name not in ('LOCK', 'ROOT', 'ROOT.next') and not NAME.fullmatch(entry.name)
                        and not ROOM.fullmatch(entry.name)
                        and not SIDE.fullmatch(entry.name)):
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
        other = found.keys() - {'LOCK', 'ROOT', pages.name, wal.name}
        rooms = [name for name in other if ROOM.fullmatch(name)]
        for name in rooms:
            self.recover_import(name, h)
        for name in other - set(rooms):
            try:
                (self.path / name).unlink()
            except FileNotFoundError:
                pass
        self.sync_dir()
        self.head = h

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

    def clean_token(self, value):
        if not isinstance(value, str) or len(value) != 32 or any(c not in '0123456789abcdef' for c in value):
            raise RequestError('expected 32 lowercase hex token')
        return value

    def import_room(self, token):
        return self.path / room_name(token)

    def read_import_meta(self, token):
        try:
            with self.import_room(token).open('rb', buffering=0) as f:
                data = f.read(META_SIZE)
        except FileNotFoundError as exc:
            raise ImportGone('unknown or consumed import') from exc
        if len(data) != META_SIZE:
            raise Corrupt('import metadata length')
        return unseal(data, META)

    def shard_record(self, raw, crc, bit):
        return seal(RECORD.pack(MARK_MAGIC, raw, crc, bit))

    def import_offset(self, session, index):
        """Payload first; its seal is written last so a torn slot stays unconfirmed."""
        return META_SIZE + index * (SLOT + RECORD_SIZE)

    def open_import(self, name, head):
        """Reconcile one staging room against the durable authority."""
        token = ROOM.fullmatch(name).group(1)
        meta = self.read_import_meta(token)
        magic, raw_token, lo, hi, total = meta
        if magic != CHUNK_MAGIC or raw_token != bytes.fromhex(token) or total < 1 or lo >= hi:
            raise Corrupt('import metadata bounds')
        if (self.path / name).stat().st_size != room_bytes(total):
            raise Corrupt('import room size')
        room = self.import_room(token)
        done = self.path / (name + '.done')
        # A publish marker settles whether a window landed. Versions increase by
        # one per commit, so a marker at or below authority committed; above it
        # means the crash landed between intent and commit and the list may republish.
        if done.exists():
            data = done.read_bytes()
            if len(data) != MARK.size + 4:
                raise Corrupt('import publish marker length')
            gen, version, root = unseal(data, MARK)
            if version <= head.version:
                self.discard_import(token)
                return
            (self.path / (name + '.done')).unlink()
            self.sync_dir()
        elif (self.path / (name + '.cancel')).exists():
            self.discard_import(token)
            return
        session = ImportSession(token, lo, hi, total, {})
        bitmask = 0
        raw = bytes.fromhex(token)
        with room.open('r+b', buffering=0) as f:
            for index in range(total):
                offset = self.import_offset(session, index)
                f.seek(offset)
                piece = f.read(SLOT)
                f.seek(offset + SLOT)
                marker = f.read(RECORD_SIZE)
                try:
                    magic, raw_token, crc, bit = unseal(marker, RECORD)
                except Corrupt:
                    # A torn index was never confirmed; reset the whole slot.
                    f.seek(offset)
                    write(f, bytes(SLOT + RECORD_SIZE))
                    continue
                if raw_token != raw or magic != MARK_MAGIC:
                    raise Corrupt('import record index')
                if not bit & (1 << index):
                    # An in-flight upload may have left payload bytes behind.
                    f.seek(offset)
                    write(f, bytes(SLOT))
                    continue
                if not any(piece) or zlib.crc32(piece) != crc:
                    raise Corrupt('import staging data')
                session.shards[index] = piece
                bitmask |= 1 << index
                f.seek(offset + SLOT)
                write(f, self.shard_record(raw, crc, bitmask))
            os.fsync(f.fileno())
        session.pending = len(session.shards)
        with self.imports_lock:
            self.imports[token] = session

    def discard_import(self, token):
        for suffix in ('', '.done', '.cancel'):
            try:
                (self.path / (room_name(token) + suffix)).unlink()
            except FileNotFoundError:
                pass
        self.sync_dir()

    def recover_import(self, name, head):
        self.open_import(name, head)

    def import_begin(self, window, total, deadline=float('inf')):
        if not isinstance(window, dict) or window.keys() != {'lo', 'hi'}:
            raise RequestError('import window fields')
        lo, hi = span(window['lo'], window['hi'])
        if type(total) is not int or not 1 <= total <= MAX_SHARDS:
            raise RequestError('expected 1 to %d shards' % MAX_SHARDS)
        check_time(deadline)
        room_size = room_bytes(total)
        found, size = self.inventory()
        if (len(found) + 1 > self.limits.files or size + room_size > self.limits.disk):
            raise Capacity('import reservation')
        import secrets
        while True:
            token = secrets.token_hex(16)
            with self.imports_lock:
                if token in self.imports:
                    continue
            try:
                f = self.import_room(token).open('xb', buffering=0)
            except FileExistsError:
                continue
            break
        try:
            with f:
                write(f, seal(META.pack(CHUNK_MAGIC, bytes.fromhex(token), lo, hi, total)))
                for _ in range(total):
                    write(f, bytes(SLOT))
                    write(f, self.shard_record(bytes.fromhex(token), 0, 0))
                os.fsync(f.fileno())
            self.sync_dir()
            session = ImportSession(token, lo, hi, total, {})
            with self.imports_lock:
                self.imports[token] = session
            return {'import': token, 'lo': lo, 'hi': hi, 'shards': total, 'version': self.head.version}
        except BaseException:
            try:
                self.import_room(token).unlink()
                self.sync_dir()
            except OSError:
                pass
            raise

    def import_put(self, token, index, intervals, deadline=float('inf')):
        token = self.clean_token(token)
        if type(index) is not int or not 0 <= index < MAX_SHARDS:
            raise RequestError('shard index out of range')
        items = chunks(intervals)
        check_time(deadline)
        with self.imports_lock:
            session = self.imports.get(token)
        if session is None:
            raise ImportGone('unknown or consumed import')
        if index >= session.total:
            raise RequestError('shard index beyond declared count')
        for lo, hi, _ in items:
            if not session.lo <= lo < hi <= session.hi:
                raise RequestError('interval outside import window')
        piece = bytearray()
        for lo, hi, value in items:
            piece.append(2 if value is not None else 1)
            piece += struct.pack('>qq', lo, hi)
            if value is not None:
                piece += bytes([len(value)]) + value + bytes(64 - len(value))
        if len(piece) > SLOT:
            raise Capacity('shard payload exceeds slot capacity')
        piece += bytes(SLOT - len(piece))
        piece = bytes(piece)
        bit = 1 << index
        with self.imports_lock:
            if self.imports.get(token) is not session or session.publishing:
                raise ImportGone('import is being published or consumed')
            previous = session.shards.get(index)
            if previous is not None:
                if previous == piece:
                    return {'import': token, 'index': index, 'confirmed': sorted(session.shards)}
                raise Conflict('shard content changed')
            check_time(deadline)
            bitmask = sum(1 << number for number in session.shards) | bit
            with self.import_room(token).open('r+b', buffering=0) as f:
                offset = self.import_offset(session, index)
                # Payload first; the sealed index is written last and commits the shard.
                f.seek(offset)
                write(f, piece)
                self.write_phase(f, bytes(SLOT - len(piece)), 'import_stage_half')
                f.seek(offset + SLOT)
                write(f, self.shard_record(bytes.fromhex(token), zlib.crc32(piece), bitmask))
                os.fsync(f.fileno())
            session.shards[index] = piece
            session.pending += 1
        return {'import': token, 'index': index, 'confirmed': sorted(session.shards)}

    def import_state(self, token, deadline=float('inf')):
        token = self.clean_token(token)
        check_time(deadline)
        with self.imports_lock:
            session = self.imports.get(token)
            if session is None:
                raise ImportGone('unknown or consumed import')
            return {'import': token, 'confirmed': sorted(session.shards), 'shards': session.total,
                    'lo': session.lo, 'hi': session.hi, 'pending': session.pending}

    def import_cancel(self, token, deadline=float('inf')):
        token = self.clean_token(token)
        check_time(deadline)
        with self.imports_lock:
            session = self.imports.get(token)
            if session is None or session.publishing:
                raise ImportGone('unknown, consumed or publishing import')
            del self.imports[token]
        # Durable intent first: the marker survives a crash before the unlink.
        with (self.path / (room_name(token) + '.cancel')).open('xb', buffering=0) as f:
            os.fsync(f.fileno())
        self.sync_dir()
        self.discard_import(token)
        return {'import': token, 'cancelled': True}

    def import_publish(self, token, expected, deadline=float('inf')):
        token = self.clean_token(token)
        if type(expected) is not int or not 0 <= expected < (1 << 64) - 1:
            raise RequestError('expected unsigned version below exhaustion')
        check_time(deadline)
        with self.mutation_lock(deadline):
            self.available()
            old = self.head
            check = lambda: check_time(deadline)
            check()
            # Reading the version before the import lock keeps an incomplete
            # or stale attempt a plain conflict that leaves shards untouched.
            if expected != old.version:
                raise Conflict('version changed')
            with self.imports_lock:
                session = self.imports.get(token)
                if session is None or session.publishing:
                    raise ImportGone('unknown, consumed or publishing import')
                seen, identity = self.parse_import(session)
                if seen < session.total:
                    raise Conflict('incomplete import')
                # Freeze the staging shards; no concurrent put may change them now.
                session.publishing = True
            marker = None
            try:
                read = lambda ident: self.read(old.generation, ident)
                candidate = Candidate(read, old.pages, old.root, old.count,
                                      self.limits.candidate_pages, check)
                # The window becomes gaps, then the staged list covers it outright.
                candidate.replace(session.lo, session.hi, None, self.limits.intervals)
                candidate.retain_reachable()
                for lo, hi, value in identity:
                    candidate.replace(lo, hi, value, self.limits.intervals)
                    candidate.retain_reachable()
                gen = old.generation
                pages = EncodedPages(gen, candidate.base, candidate.nodes)
                h = Head(gen, old.version + 1, candidate.root, candidate.count,
                         candidate.base + len(pages), old.wal + FRAME_SIZE, old.checkpoint)
                height = candidate.read(h.root).level + 1 if h.root else 0
                # Publish intent: a durable marker, then a deliberate gap before commit.
                room = self.import_room(token)
                marker = room.with_name(room.name + '.done')
                with marker.open('xb', buffering=0) as f:
                    write(f, seal(MARK.pack(h.generation, h.version, h.root)))
                    os.fsync(f.fileno())
                self.sync_dir()
                # The marker leaves a crash window before the commit; the ROOT decides.
                if self.phase:
                    self.phase('import_before_commit')
                # Capacity refusals happen before any I/O and keep the staged list.
                self.persist(old, h, pages, check)
            except Capacity:
                marker.unlink(missing_ok=True)
                self.sync_dir()
                with self.imports_lock:
                    session.publishing = False
                raise
            except BaseException:
                # A commit that entered I/O is settled by the next open.
                raise
            with self.state:
                self.head = h
                self.height = height
            with self.cache_lock:
                self.metrics['splits'] += candidate.splits
                self.metrics['merges'] += candidate.merges
            with self.imports_lock:
                self.imports.pop(token, None)
            # The staged list is now committed; free its room and crash markers.
            self.discard_import(token)
            return {'version': h.version, 'generation': h.generation, 'import': token,
                    'shards': session.total, 'intervals': h.count}

    def parse_import(self, session):
        """Decode every staged shard and enforce cross-shard disjointness."""
        spans = []
        for index in sorted(session.shards):
            piece = session.shards[index]
            data = memoryview(piece)
            offset = 0
            while True:
                if offset >= len(data):
                    break
                kind = data[offset]
                if kind == 0:
                    if any(data[offset:]):
                        raise Corrupt('import payload padding')
                    break
                if kind == 1:
                    if offset + 17 > len(data):
                        raise Corrupt('import payload bounds')
                    lo, hi = struct.unpack_from('>qq', data, offset + 1)
                    value = None
                    offset += 17
                elif kind == 2:
                    if offset + 82 > len(data):
                        raise Corrupt('import payload tag')
                    lo, hi = struct.unpack_from('>qq', data, offset + 1)
                    packed = bytes(data[offset + 17:offset + 82])
                    count = packed[0]
                    if count > 64 or any(packed[1 + count:]):
                        raise Corrupt('import payload tag')
                    value = packed[1:1 + count]
                    offset += 82
                else:
                    raise Corrupt('import payload marker')
                if lo >= hi or not session.lo <= lo < hi <= session.hi:
                    raise Corrupt('import payload bounds')
                spans.append((lo, hi, value))
        spans.sort(key=lambda item: item[0])
        for one, two in zip(spans, spans[1:]):
            if one[1] > two[0]:
                raise Conflict('overlapping import intervals')
        return len(session.shards), spans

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
                          pending_bytes=sum(self.retired.values()))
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

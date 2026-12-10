"""Durable generations and in-process snapshots for the endpoint tree."""
import base64
import binascii
import collections
import contextlib
import fcntl
import hashlib
import os
import re
import secrets
import shutil
import stat
import struct
import threading
import time
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import NamedTuple

from .tree import PAGE, MIN, Candidate, Capacity, Corrupt, decode, encode, scan

LOW, HIGH = -(1 << 63), (1 << 63) - 1
MIB = 1024 ** 2
FRAME = struct.Struct('>4sI9Q32s')
ROOT = struct.Struct('>4s7Q')
CKPT_META = struct.Struct('>4s7Q')
FRAME_SIZE = FRAME.size + 4
ROOT_SIZE = ROOT.size + 4
CKPT_META_SIZE = CKPT_META.size + 4
CKPT_DIR = 'checkpoints'
CKPT_META_NAME = 'META'
CKPT_PAGES_NAME = 'pages'
CKPT_NAME = re.compile(r'[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z')
CKPT_GARBAGE = re.compile(r'\.(tmp|gone)-')
NAME = re.compile(r'([1-9][0-9]{0,19})\.(pages|wal)')


def checkpoint_name(value):
    if not isinstance(value, str) or not CKPT_NAME.fullmatch(value):
        raise RequestError('checkpoint name must be 1 to 64 chars from [A-Za-z0-9._-] and start alphanumeric')
    return value


class RequestError(Exception):
    code = 'invalid'


class Busy(RequestError):
    code = 'busy'


class Conflict(RequestError):
    code = 'conflict'


class NotFound(RequestError):
    code = 'not_found'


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


class ViewRef(NamedTuple):
    """Immutable snapshot locator handed to point/window callers.

    ``kind`` is ``'live'`` for a pinned logical generation or ``'cp'`` for a
    named checkpoint's private compact tree.  ``key`` is the active-read
    accounting key; ``cp`` is the owning CpRecord for checkpoint views.
    """
    version: int
    root: int
    count: int
    key: tuple
    kind: str
    generation: int = 0
    cp: object = None


@dataclass
class CpRecord:
    name: str
    cid: int
    directory: Path
    version: int
    root: int
    count: int
    pages: int
    bytes: int
    gone: bool = False

    @property
    def key(self):
        return ('C', self.cid)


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
        self.checkpoints = {}
        self.cp_graveyard = []
        self.cp_gc_lock = threading.Lock()
        self.next_ckgen = 1
        self.ckpt_root = self.path / CKPT_DIR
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
            deadline = time.monotonic() + 45
            self.open(deadline)
            self.open_checkpoints(deadline)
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
                if entry.is_dir(follow_symlinks=False):
                    if entry.name != CKPT_DIR:
                        raise Corrupt('unexpected directory entry: ' + entry.name)
                    count, bytes_ = self.scan_checkpoint_dir(Path(entry.path))
                    total += bytes_
                    found['<checkpoints>'] = count
                    continue
                if (not stat.S_ISREG(s.st_mode) or s.st_nlink != 1 or
                        entry.name not in ('LOCK', 'ROOT', 'ROOT.next') and not NAME.fullmatch(entry.name)):
                    raise Corrupt('unexpected directory entry: ' + entry.name)
                found[entry.name] = s.st_size
                total += s.st_size
        ckpt_files = found.pop('<checkpoints>', 0)
        if found.get('LOCK') != 0 or any(found.get(n, 0) > ROOT_SIZE for n in ('ROOT', 'ROOT.next')):
            raise Corrupt('metadata size')
        if any(size > self.limits.wal for name, size in found.items() if name.endswith('.wal')):
            raise Corrupt('WAL size')
        file_count = len(found) + ckpt_files
        if file_count > self.limits.files or total > self.limits.disk:
            raise Capacity('managed directory limit')
        return found, total, file_count

    def scan_checkpoint_dir(self, root):
        """Validate the checkpoint subtree layout and return (file count, bytes)."""
        count = total = 0
        with os.scandir(root) as listing:
            for entry in listing:
                try:
                    s = entry.stat(follow_symlinks=False)
                except FileNotFoundError:
                    continue
                name = entry.name
                if entry.is_dir(follow_symlinks=False):
                    if not (CKPT_NAME.fullmatch(name) or CKPT_GARBAGE.match(name)):
                        raise Corrupt('unexpected checkpoint directory: ' + name)
                    try:
                        child_listing = os.scandir(entry.path)
                    except FileNotFoundError:
                        # A delete/reclaim can park or remove this directory concurrently.
                        continue
                    with child_listing as files:
                        for child in files:
                            try:
                                cs = child.stat(follow_symlinks=False)
                            except FileNotFoundError:
                                continue
                            if (not stat.S_ISREG(cs.st_mode) or cs.st_nlink != 1 or
                                    child.name not in (CKPT_META_NAME, CKPT_PAGES_NAME)):
                                raise Corrupt('unexpected checkpoint entry: ' + child.name)
                            count += 1
                            total += cs.st_size
                elif stat.S_ISREG(s.st_mode):
                    raise Corrupt('unexpected checkpoint file: ' + name)
                else:
                    raise Corrupt('unexpected checkpoint entry: ' + name)
        return count, total

    def sync_ckpt_dir(self):
        fd = os.open(self.ckpt_root, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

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
        found, _, _ = self.inventory()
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
        for name in found.keys() - {'LOCK', 'ROOT', pages.name, wal.name}:
            (self.path / name).unlink()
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

    # ------------------------------------------------------------------
    # Named checkpoints: durable, independently addressable v64-style
    # snapshots stored under <directory>/checkpoints/<name>/.
    # ------------------------------------------------------------------

    def open_checkpoints(self, deadline):
        root = self.ckpt_root
        if not root.exists():
            return
        if not root.is_dir():
            raise Corrupt('checkpoints path is not a directory')
        try:
            entries = list(os.scandir(root))
        except FileNotFoundError:
            return
        live, garbage = [], []
        for entry in entries:
            check_time(deadline)
            name = entry.name
            if name.startswith('.tmp-') or name.startswith('.gone-'):
                garbage.append(Path(entry.path))
                continue
            if not entry.is_dir(follow_symlinks=False) or not CKPT_NAME.fullmatch(name):
                raise Corrupt('unexpected checkpoint entry: ' + name)
            live.append(self.load_checkpoint(name, Path(entry.path), deadline))
        # Every committed record is validated before any incomplete or
        # deleted staging is removed, so corruption preserves the scene.
        for path in garbage:
            shutil.rmtree(path)
        if garbage:
            self.sync_ckpt_dir()
        with self.state:
            for rec in live:
                if rec.name in self.checkpoints:
                    raise Corrupt('duplicate checkpoint name')
                self.checkpoints[rec.name] = rec
            self.next_ckgen = max((rec.cid for rec in live), default=0) + 1

    def load_checkpoint(self, name, directory, deadline):
        meta_path = directory / CKPT_META_NAME
        pages_path = directory / CKPT_PAGES_NAME
        try:
            raw = meta_path.read_bytes()
        except OSError as exc:
            raise Corrupt('checkpoint metadata missing') from exc
        if len(raw) < CKPT_META_SIZE or seal(raw[:-4])[-4:] != raw[-4:]:
            raise Corrupt('checkpoint metadata checksum or length')
        body = raw[:-4]
        magic, ckgen, version, root, count, pages, name_len, _flags = CKPT_META.unpack(
            body[:CKPT_META.size])
        name_bytes = body[CKPT_META.size:]
        if (magic != b'ISCM' or ckgen == 0 or name_len != len(name_bytes) or
                len(name_bytes) > 64 or name_bytes.decode('utf-8', 'strict') != name or
                not CKPT_NAME.fullmatch(name) or root > pages or
                pages * PAGE != pages_path.stat().st_size or count > self.limits.intervals):
            raise Corrupt('checkpoint metadata bounds or name')
        rec = CpRecord(name, ckgen, directory, version, root, count, pages,
                       pages * PAGE + len(raw))
        # Stream every page through checksum/header validation first.
        for number in range(1, pages + 1):
            check_time(deadline)
            self.read_cp(rec, number)
        seen = set()
        previous = None
        total = 0

        def visit(ident, level=None, expected=None):
            nonlocal previous, total
            check_time(deadline)
            if ident in seen or not 0 < ident <= pages:
                raise Corrupt('checkpoint duplicate or invalid child')
            seen.add(ident)
            node = self.read_cp(rec, ident)
            if level is not None:
                if node.level != level or node.ref(ident) != expected or len(node.entries) < MIN:
                    raise Corrupt('checkpoint child level, bounds or occupancy')
            elif node.level and len(node.entries) < 2:
                raise Corrupt('checkpoint uncollapsed root')
            if node.level:
                for ref in node.entries:
                    visit(ref[2], node.level - 1, ref)
            else:
                for lo, hi, tag in node.entries:
                    if previous and (previous[0] > lo or previous == (lo, tag)):
                        raise Corrupt('checkpoint overlap or unmerged neighbors')
                    previous = hi, tag
                    total += 1
                    if total > count:
                        raise Corrupt('checkpoint tree count overflow')

        if root:
            visit(root)
        if total != count or len(seen) != pages:
            raise Corrupt('checkpoint tree count or reachability mismatch')
        return rec

    def read_cp(self, rec, ident):
        key = ('cp', rec.cid, ident)
        with self.cache_lock:
            node = self.cache.get(key)
            if node is not None:
                self.cache.move_to_end(key)
                self.metrics['cache_hits'] += 1
                return node
        with (rec.directory / CKPT_PAGES_NAME).open('rb', buffering=0) as f:
            data = os.pread(f.fileno(), PAGE, (ident - 1) * PAGE)
        node = decode(data, rec.cid, ident)
        with self.cache_lock:
            self.metrics['page_reads'] += 1
            self.cache[key] = node
            if len(self.cache) > self.limits.cache:
                self.cache.popitem(last=False)
        return node

    def read_view(self, ref, ident):
        if ref.kind == 'live':
            return self.read(ref.generation, ident)
        return self.read_cp(ref.cp, ident)

    def checkpoint_save(self, name, *, deadline=float('inf')):
        name = checkpoint_name(name)
        with self.mutation_lock(deadline):
            check_time(deadline)
            self.available()
            with self.state:
                if name in self.checkpoints:
                    raise Conflict('checkpoint name already exists')
                head = self.head
            # Rebuild the complete committed tree into a compact private snapshot.
            entries = list(scan(lambda ident: self.read(head.generation, ident), head.root, LOW))
            check_time(deadline)
            candidate = Candidate(lambda ident: self.read(head.generation, ident), 0, 0,
                                  len(entries), self.limits.candidate_pages,
                                  lambda: check_time(deadline))
            candidate.rebuild(entries)
            page_count = len(candidate.nodes)
            page_bytes = page_count * PAGE
            name_bytes = name.encode('utf-8')
            meta_body = CKPT_META.pack(b'ISCM', 0, head.version, candidate.root,
                                       len(entries), page_count, len(name_bytes), 0) + name_bytes
            meta_bytes = seal(meta_body)
            _, total, file_count = self.inventory()
            added = page_bytes + len(meta_bytes)
            if total + added > self.limits.disk or file_count + 2 > self.limits.files:
                raise Capacity('checkpoint reservation')
            ckgen = self.next_ckgen
            token = secrets.token_hex(8)
            stage = self.ckpt_root / f'.tmp-{ckgen}-{token}'
            live_dir = self.ckpt_root / name
            self.ckpt_root.mkdir(parents=True, exist_ok=True)
            stage.mkdir(mode=0o700)
            try:
                with (stage / CKPT_PAGES_NAME).open('xb', buffering=0) as f:
                    for number, node in enumerate(candidate.nodes, 1):
                        check_time(deadline)
                        write(f, encode(ckgen, number, node))
                    os.fsync(f.fileno())
                # The manifest carries the real generation label used by page headers.
                meta_body = CKPT_META.pack(b'ISCM', ckgen, head.version, candidate.root,
                                           len(entries), page_count, len(name_bytes), 0) + name_bytes
                with (stage / CKPT_META_NAME).open('xb', buffering=0) as f:
                    write(f, seal(meta_body))
                    os.fsync(f.fileno())
                dfd = os.open(stage, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(dfd)
                finally:
                    os.close(dfd)
                if self.phase:
                    self.phase('checkpoint_save_stage')
                os.rename(stage, live_dir)
                self.sync_ckpt_dir()
                if self.phase:
                    self.phase('checkpoint_save_published')
            except BaseException:
                shutil.rmtree(stage, ignore_errors=True)
                raise
            rec = CpRecord(name, ckgen, live_dir, head.version, candidate.root,
                           len(entries), page_count, added)
            with self.state:
                if name in self.checkpoints:
                    shutil.rmtree(live_dir, ignore_errors=True)
                    raise Conflict('checkpoint name already exists')
                self.checkpoints[name] = rec
                self.next_ckgen = ckgen + 1
            with self.cache_lock:
                self.metrics['checkpoint_saves'] += 1
            return {'name': name, 'version': head.version, 'generation': head.generation,
                    'checkpoint_generation': ckgen, 'intervals': len(entries), 'bytes': added}

    def checkpoint_open(self, owner, name):
        name = checkpoint_name(name)
        with self.state:
            self.available()
            self.expire()
            rec = self.checkpoints.get(name)
            if rec is None:
                raise NotFound(f'checkpoint {name!r} not found')
            if len(self.views) >= self.limits.views:
                raise Capacity('view limit')
            token = secrets.token_hex(16)
            ref = ViewRef(rec.version, rec.root, rec.count, rec.key, 'cp', 0, rec)
            self.views[token] = (owner, ref, time.monotonic() + self.limits.view_seconds)
        with self.cache_lock:
            self.metrics['checkpoint_opens'] += 1
        return {'view': token, 'name': name, 'version': rec.version,
                'checkpoint_generation': rec.cid, 'intervals': rec.count}

    def checkpoint_delete(self, name):
        name = checkpoint_name(name)
        with self.state:
            self.available()
            rec = self.checkpoints.get(name)
            if rec is None:
                raise NotFound(f'checkpoint {name!r} not found')
            if self.phase:
                self.phase('checkpoint_delete_before_publish')
            token = secrets.token_hex(8)
            trash = self.ckpt_root / f'.gone-{rec.cid}-{token}'
            try:
                os.rename(rec.directory, trash)
                self.sync_ckpt_dir()
            except OSError as exc:
                self.failed = True
                raise Unknown('checkpoint deletion durability uncertain; reopen required') from exc
            rec.directory = trash
            rec.gone = True
            del self.checkpoints[name]
            self.cp_graveyard.append(rec)
            if self.phase:
                self.phase('checkpoint_delete_published')
        with self.cache_lock:
            self.metrics['checkpoint_deletes'] += 1
        self.reap_checkpoints()
        return {'deleted': name, 'version': rec.version}

    def checkpoint_references(self, rec):
        with self.state:
            views = sum(1 for _owner, ref, _expires in self.views.values()
                        if ref.kind == 'cp' and ref.cp is rec)
            active = self.active.get(rec.key, 0)
        return views + active

    def reap_checkpoints(self):
        """Remove deleted checkpoint directories once no handle or query uses them."""
        with self.cp_gc_lock:
            with self.state:
                victims = []
                for rec in self.cp_graveyard:
                    views = sum(1 for _owner, ref, _expires in self.views.values()
                                if ref.kind == 'cp' and ref.cp is rec)
                    if views + self.active.get(rec.key, 0) == 0:
                        victims.append(rec)
            for rec in victims:
                try:
                    shutil.rmtree(rec.directory)
                    self.sync_ckpt_dir()
                except FileNotFoundError:
                    pass
                except OSError as exc:
                    with self.state:
                        self.failed = True
                    raise Unknown('checkpoint reclamation failed; reopen required') from exc
                with self.state:
                    if rec in self.cp_graveyard:
                        self.cp_graveyard.remove(rec)
                    self.metrics['checkpoint_reclaimed_bytes'] += rec.bytes
                with self.cache_lock:
                    for key in list(self.cache):
                        if isinstance(key, tuple) and len(key) == 3 and key[:2] == ('cp', rec.cid):
                            del self.cache[key]

    def persist(self, old, new, data, check):
        same = old is not None and old.generation == new.generation
        first = old.pages if same else 0
        base_wal = old.wal if same else 0
        found, size, file_count = self.inventory()
        ceiling = self.limits.admission if same else self.limits.disk
        if (size + len(data) * PAGE + FRAME_SIZE + ROOT_SIZE > min(ceiling, self.limits.disk) or
                file_count + 1 + (0 if same else 2) > self.limits.files or new.wal > self.limits.wal):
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
        token = secrets.token_hex(16)
        with self.state:
            self.available()
            self.expire()
            if len(self.views) >= self.limits.views:
                raise Capacity('view limit')
            h = self.head
            ref = ViewRef(h.version, h.root, h.count, ('L', h.generation), 'live',
                          h.generation, None)
            self.views[token] = owner, ref, time.monotonic() + self.limits.view_seconds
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
        self.reap_checkpoints()
        return {}

    def disconnect(self, owner):
        with self.state:
            for token, (client, _, _) in list(self.views.items()):
                if client is owner:
                    del self.views[token]
        self.reap_checkpoints()

    @contextlib.contextmanager
    def snapshot(self, owner, token):
        with self.state:
            self.available()
            ref = self.view(owner, token)
            self.active[ref.key] += 1
        try:
            yield ref
        finally:
            with self.state:
                self.active[ref.key] -= 1
                if not self.active[ref.key]:
                    del self.active[ref.key]
            if ref.kind == 'cp':
                self.reap_checkpoints()

    def point(self, owner, token, x, *, deadline=float('inf')):
        coordinate(x)
        with self.snapshot(owner, token) as ref:
            item = next(scan(lambda i: self.read_view(ref, i), ref.root, x), None)
            tag = base64.b64encode(item[2]).decode() if item and item[0] <= x < item[1] else None
            check_time(deadline)
            return {'version': ref.version, 'tag': tag}

    def window(self, owner, token, lo, hi, *, deadline=float('inf')):
        bounds(lo, hi)
        with self.snapshot(owner, token) as ref:
            entries = []
            if lo < hi:
                for start, end, tag in scan(lambda i: self.read_view(ref, i), ref.root, lo):
                    check_time(deadline)
                    if start >= hi:
                        break
                    if end > lo:
                        entries.append([max(start, lo), min(end, hi), base64.b64encode(tag).decode()])
            check_time(deadline)
            return {'version': ref.version, 'intervals': entries}

    def collect(self):
        # Checkpoint garbage does not depend on the live-generation writer lock.
        self.reap_checkpoints()
        if not self.writer.acquire(blocking=False):
            return
        try:
            self.available()
            with self.state:
                self.expire()
                protected = {ref.generation for _owner, ref, _expires in self.views.values()
                             if ref.kind == 'live'}
                protected |= {key[1] for key in self.active
                              if isinstance(key, tuple) and key and key[0] == 'L'}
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
                        if isinstance(key, tuple) and key and key[0] == gen:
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
                          checkpoints=sorted(self.checkpoints),
                          checkpoint_count=len(self.checkpoints),
                          checkpoint_bytes=sum(rec.bytes for rec in self.checkpoints.values()),
                          checkpoint_graveyard_bytes=sum(rec.bytes for rec in self.cp_graveyard))
        with self.cache_lock:
            for name in ('page_reads', 'cache_hits', 'splits', 'merges', 'compaction_bytes',
                         'reclaimed_bytes', 'checkpoint_saves', 'checkpoint_opens',
                         'checkpoint_deletes', 'checkpoint_reclaimed_bytes'):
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

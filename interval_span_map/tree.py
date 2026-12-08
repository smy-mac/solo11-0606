"""Immutable endpoint pages. Page zero denotes the empty tree."""
import bisect
import struct
import zlib
from dataclasses import dataclass

PAGE = 4096
FANOUT = 48
MIN = FANOUT // 2
HEADER = struct.Struct('>4sQQBH')
LEAF = struct.Struct('>qqB64s')
BRANCH = struct.Struct('>qqQ')


class Corrupt(Exception):
    pass


class Capacity(Exception):
    pass


@dataclass(frozen=True)
class Node:
    level: int
    entries: tuple

    def ref(self, number):
        return self.entries[0][0], self.entries[-1][1], number


def encode(generation, number, node):
    data = bytearray(PAGE)
    HEADER.pack_into(data, 0, b'ISP1', generation, number, node.level, len(node.entries))
    layout = BRANCH if node.level else LEAF
    pos = HEADER.size
    for lo, hi, value in node.entries:
        if node.level:
            layout.pack_into(data, pos, lo, hi, value)
        else:
            layout.pack_into(data, pos, lo, hi, len(value), value)
        pos += layout.size
    struct.pack_into('>I', data, PAGE - 4, zlib.crc32(memoryview(data)[:-4]))
    return bytes(data)


def decode(data, generation, number):
    if len(data) != PAGE or zlib.crc32(data[:-4]) != int.from_bytes(data[-4:], 'big'):
        raise Corrupt('page checksum or length')
    magic, gen, ident, level, count = HEADER.unpack_from(data)
    if (magic, gen, ident) != (b'ISP1', generation, number) or level > 8 or not 1 <= count <= FANOUT:
        raise Corrupt('page header')
    layout = BRANCH if level else LEAF
    pos = HEADER.size
    entries = []
    for _ in range(count):
        lo, hi, *value = layout.unpack_from(data, pos)
        pos += layout.size
        if lo >= hi or (entries and entries[-1][1] > lo):
            raise Corrupt('page ordering')
        if level:
            if not 0 < value[0] < number:
                raise Corrupt('child page order')
            item = value[0]
        else:
            size, tag = value
            if size > 64 or any(tag[size:]):
                raise Corrupt('tag encoding')
            item = tag[:size]
        entries.append((lo, hi, item))
    if any(data[pos:-4]):
        raise Corrupt('page padding')
    return Node(level, tuple(entries))


def scan(read, root, start, strict=False):
    """Seek to the predecessor (or first item), then walk the ancestor path."""
    if not root:
        return
    seek = bisect.bisect_left if strict else bisect.bisect_right
    node = read(root)
    path = []
    while node.level:
        i = max(0, seek(node.entries, start, key=lambda item: item[0]) - 1)
        path.append((node, i + 1))
        node = read(node.entries[i][2])
    i = max(0, seek(node.entries, start, key=lambda item: item[0]) - 1)
    while True:
        yield from node.entries[i:]
        while path:
            parent, i = path.pop()
            if i < len(parent.entries):
                path.append((parent, i + 1))
                node = read(parent.entries[i][2])
                break
        else:
            return
        while node.level:
            path.append((node, 1))
            node = read(node.entries[0][2])
        i = 0


class Candidate:
    def __init__(self, read, base, root, count, limit, check):
        self.source = read
        self.base = base
        self.root = root
        self.count = count
        self.limit = limit
        self.check = check
        self.nodes = []
        self.splits = self.merges = 0

    def read(self, ident):
        return self.nodes[ident - self.base - 1] if ident > self.base else self.source(ident)

    def add(self, node):
        self.check()
        if len(self.nodes) >= self.limit:
            raise Capacity('candidate page limit')
        self.nodes.append(node)
        return node.ref(self.base + len(self.nodes))

    def pack(self, level, entries):
        if len(entries) <= FANOUT:
            return [self.add(Node(level, tuple(entries)))]
        self.splits += 1
        mid = len(entries) // 2
        return [self.add(Node(level, tuple(part))) for part in (entries[:mid], entries[mid:])]

    def edit(self, ident, key, replacement):
        node = self.read(ident)
        entries = list(node.entries)
        lo = bisect.bisect_left(entries, key, key=lambda item: item[0])
        if not node.level:
            if replacement is None:
                assert lo < len(entries) and entries[lo][0] == key
                del entries[lo]
            else:
                entries.insert(lo, replacement)
        else:
            i = lo if lo < len(entries) and entries[lo][0] == key else max(0, lo - 1)
            entries[i:i+1] = self.edit(entries[i][2], key, replacement)
            if replacement is None and len(entries) > 1 and i < len(entries):
                child = self.read(entries[i][2])
                if len(child.entries) < MIN:
                    left = max(0, i - 1)
                    one, two = (self.read(ref[2]) for ref in entries[left:left+2])
                    packed = self.pack(child.level, one.entries + two.entries)
                    self.merges += len(packed) == 1
                    entries[left:left+2] = packed
        return self.pack(node.level, entries) if entries else []

    def change(self, key, replacement):
        if not self.root:
            self.root = self.add(Node(0, (replacement,)))[2]
            return
        refs = self.edit(self.root, key, replacement)
        if len(refs) == 2:
            self.root = self.add(Node(self.read(refs[0][2]).level + 1, tuple(refs)))[2]
        else:
            self.root = refs[0][2] if refs else 0
            if self.root:
                node = self.read(self.root)
                if node.level and len(node.entries) == 1:
                    self.root = node.entries[0][2]

    def replace(self, lo, hi, tag, maximum):
        if lo == hi:
            return
        removed = []
        pieces = []
        if tag is not None:
            pieces.append((lo, hi, tag))
        for start, end, old in scan(self.read, self.root, lo, strict=True):
            self.check()
            if start > hi:
                break
            if end <= lo or start >= hi:
                if tag is not None and old == tag and (end == lo or start == hi):
                    removed.append(start)
                    pieces.append((start, end, old))
                continue
            removed.append(start)
            if start < lo:
                pieces.append((start, lo, old))
            if end > hi:
                pieces.append((hi, end, old))
        merged = []
        for start, end, value in sorted(pieces):
            if merged and merged[-1][1:] == (start, value):
                start = merged.pop()[0]
            merged.append((start, end, value))
        count = self.count - len(removed) + len(merged)
        if count > maximum:
            raise Capacity('live interval limit')
        for key in removed:
            if len(self.nodes) > self.limit // 2:
                self.retain_reachable()
            self.change(key, None)
        for entry in merged:
            self.change(entry[0], entry)
        self.count = count

    def retain_reachable(self):
        """Drop transient versions built while editing the batch's private tree."""
        pending = [self.root]
        reachable = set()
        while pending:
            self.check()
            ident = pending.pop()
            if ident <= self.base or ident in reachable:
                continue
            reachable.add(ident)
            node = self.read(ident)
            if node.level:
                pending.extend(ref[2] for ref in node.entries)
        remap = {}
        kept = []
        for ident in sorted(reachable):
            self.check()
            node = self.read(ident)
            if node.level:
                node = Node(node.level, tuple((lo, hi, remap.get(ref, ref)) for lo, hi, ref in node.entries))
            kept.append(node)
            remap[ident] = self.base + len(kept)
        self.root = remap.get(self.root, self.root)
        self.nodes = kept

    def rebuild(self, entries):
        level = 0
        while entries:
            groups = (len(entries) + FANOUT - 1) // FANOUT
            size, extra = divmod(len(entries), groups)
            if groups == 1:
                self.root = self.add(Node(level, tuple(entries)))[2]
                return
            refs = []
            offset = 0
            for i in range(groups):
                width = size + (i < extra)
                refs.append(self.add(Node(level, tuple(entries[offset:offset + width]))))
                offset += width
            entries = refs
            level += 1

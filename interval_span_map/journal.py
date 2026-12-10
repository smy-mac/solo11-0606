"""Durable journal of per-batch write footprints for scope-protected commits.

A scope-protected submission names a base logical version and up to 16
non-empty half-open guard windows.  The decision needs the non-empty
operation spans of every committed apply batch strictly after the base.
This module keeps that small history in a single append-only ``HIST`` file
in the data directory.

Each record is self-framed and CRC sealed.  A record stores the merged
union of one committed batch's non-empty operation spans together with the
logical version produced by that batch (apply batches advance the version
by one; compactions do not produce records).  Records are appended and
fsynced *after* the tree's ``ROOT`` has been atomically published and
before the commit reply is produced, so a kill at the post-publish barrier
leaves both the tree and its footprint recoverable.  A torn tail is
truncated during open recovery; the authoritative ``ROOT`` version is
still the final arbiter of committed state.

The journal never references generations and is untouched by compaction,
so usable bases and their conflict judgments survive reorganization,
disconnect and restart.
"""
import os
import struct
import zlib
from pathlib import Path

#: Logical versions are unsigned 64-bit and the tree reserves the top value.
VERSION_MAX = (1 << 64) - 1
#: A base may be at most this many committed apply batches behind current.
SCOPE_LOOKBACK = 32
#: Maximum number of explicit guard windows in one scope-protected request.
MAX_GUARDS = 16
#: A batch carries at most 16 operations, hence at most 16 merged spans.
MAX_SPANS = 16

JOURNAL_NAME = 'HIST'
J_MAGIC = b'ISJ1'
JHEAD = struct.Struct('>4sQB')
JSPAN = struct.Struct('>qq')
CRC = struct.Struct('>I')

LOW, HIGH = -(1 << 63), (1 << 63) - 1


def merge_windows(windows):
    """Return sorted, coalesced half-open ``[lo, hi)`` windows.

    Overlapping and exactly endpoint-adjacent windows are coalesced; the
    strict half-open overlap predicate makes coalescing adjacent windows
    equivalent for conflict tests (``[0,4)`` and ``[4,8)`` union to
    ``[0,8)`` which still only touches ``[8,12)`` at the endpoint).
    """
    ordered = sorted((int(lo), int(hi)) for lo, hi in windows if lo < hi)
    merged = []
    for lo, hi in ordered:
        if not merged or lo > merged[-1][1]:
            merged.append((lo, hi))
        elif hi > merged[-1][1]:
            merged[-1] = (merged[-1][0], hi)
    return merged


def windows_overlap(a, b):
    """True iff any half-open window in ``a`` shares interior with one in ``b``.

    Endpoint contact (``hi == lo``) is not an intersection.
    """
    for lo1, hi1 in a:
        for lo2, hi2 in b:
            if lo1 < hi2 and lo2 < hi1:
                return True
    return False


def encode_record(version, spans):
    """Encode one sealed journal record for ``version`` and merged ``spans``."""
    spans = merge_windows(spans)
    if type(version) is not int or not 0 <= version <= VERSION_MAX:
        raise ValueError('bad journal version')
    if len(spans) > MAX_SPANS:
        raise ValueError('too many journal spans')
    payload = bytearray(JHEAD.pack(J_MAGIC, version, len(spans)))
    for lo, hi in spans:
        if not LOW <= lo < hi <= HIGH:
            raise ValueError('journal span out of int64 range')
        payload += JSPAN.pack(lo, hi)
    payload += CRC.pack(zlib.crc32(memoryview(payload)) & 0xFFFFFFFF)
    return bytes(payload)


def _write_all(f, data):
    view = memoryview(data)
    while view:
        n = f.write(view)
        if not n:
            raise OSError('short journal write')
        view = view[n:]


def append_record(directory, version, spans):
    """Append and fsync one record.  Returns the encoded record."""
    path = Path(directory) / JOURNAL_NAME
    record = encode_record(version, spans)
    with path.open('ab', buffering=0) as f:
        _write_all(f, record)
        f.flush()
        os.fsync(f.fileno())
    return record


def recover(directory, head_version):
    """Load the journal, repairing a torn/orphan tail.

    Returns ``{version: merged_spans}`` for every intact record whose
    version is at most the authoritative root version.  A partially
    written tail, a damaged frame or structurally valid records beyond the
    root version are removed from the file.  History continuity is decided
    by the caller via explicit membership of every required version.
    """
    path = Path(directory) / JOURNAL_NAME
    if not path.exists():
        return {}
    data = path.read_bytes()
    records = {}
    offset = 0
    valid_end = 0
    truncate_at = None
    while offset < len(data):
        if len(data) - offset < JHEAD.size + CRC.size:
            break  # torn header or missing CRC trailer
        magic, version, count = JHEAD.unpack_from(data, offset)
        frame_len = JHEAD.size + JSPAN.size * count + CRC.size
        if magic != J_MAGIC or count > MAX_SPANS or frame_len > len(data) - offset:
            break  # corrupt or torn frame: the rest is untrusted
        payload_end = offset + frame_len - CRC.size
        payload = data[offset:payload_end]
        stored_crc = CRC.unpack_from(data, payload_end)[0]
        if (zlib.crc32(payload) & 0xFFFFFFFF) != stored_crc:
            break  # torn or damaged record
        spans = []
        pos = offset + JHEAD.size
        spans_valid = True
        for _ in range(count):
            lo, hi = JSPAN.unpack_from(data, pos)
            pos += JSPAN.size
            if not LOW <= lo < hi <= HIGH:
                spans_valid = False
                break
            spans.append((lo, hi))
        if not spans_valid:
            break
        if version > head_version:
            # Complete orphan from a publish whose ROOT replacement did
            # not survive; discard it and every following byte.
            truncate_at = offset
            break
        records[version] = merge_windows(spans)
        offset += frame_len
        valid_end = offset
    if truncate_at is None:
        truncate_at = valid_end
    if truncate_at < len(data):
        with path.open('r+b', buffering=0) as f:
            f.truncate(truncate_at)
            os.fsync(f.fileno())
    return records

"""The frozen mixed workload shared by the baseline and checkpoint acceptance.

Kept identical in semantics to the V2 baseline plan so the seed-71953 input
hash stays comparable across verification entries.
"""
import os
import random

from tests.support import assign, clear, expected_point, expected_window

SEED = 71953
REPETITIONS = 3
WARMUP = 1

DISK_SAMPLE_LIMIT = 2 * 1024 * 1024  # 2,097,152 bytes per measured round


def plan():
    tags = ('YQ==', 'Yg==')
    preload = [assign(4*j, 4*j+2, tags[j % 2]) for j in range(-512, 512)]
    rng = random.Random(SEED)
    waves = []
    for wave in range(10):
        j = -512 + wave * 3 * 32
        a = j * 4
        r = rng.randrange(8)
        lo, hi = a+32+r, a+48+r
        waves.append({'batches': [[assign(a, a+126, tags[j % 2])], [clear(lo, hi)],
                                  [assign(lo, hi, tags[j % 2]), assign(a+112, a+120, tags[1-j % 2])]],
                      'compact': wave in (4, 9),
                      'queries': [dict(op='point', x=lo), dict(op='point', x=a+116),
                                  dict(op='window', lo=a-6, hi=a+134),
                                  dict(op='window', lo=a-100, hi=a+226)]})
    return {'preload': preload, 'waves': waves,
            'barriers': ['preload', 'pin_old', ['writer', 'old_reader'], 'latest_reader', 'release_old']}


def model_answer(query, history, version):
    """Independent interval-model answer for one protocol query."""
    if query['op'] == 'point':
        return {'version': version, 'tag': expected_point(history, query['x'])}
    return {'version': version,
            'intervals': expected_window(history, query['lo'], query['hi'])}


def frozen_queries():
    """Boundary/gap/clipping probes over the 1024-segment v64 preload."""
    queries = [dict(op='point', x=x) for x in
               (-2048, -2047, -2046, -2045, -1, 0, 1, 2043, 2044, 2045, 2046, 2047, 4096)]
    queries += [dict(op='window', lo=-2048, hi=2047),
                dict(op='window', lo=-2048, hi=0),
                dict(op='window', lo=0, hi=2048),
                dict(op='window', lo=-100, hi=100),
                dict(op='window', lo=4096, hi=4100)]
    return queries


def directory_logical_bytes(path):
    """Sum of logical lengths (st_size) of every regular file in the directory tree."""
    total = 0
    for current, _dirs, files in os.walk(path):
        for name in files:
            try:
                total += os.stat(os.path.join(current, name), follow_symlinks=False).st_size
            except FileNotFoundError:
                pass
    return total

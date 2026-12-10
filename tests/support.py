import array
import base64
import json
import os
import random
import select
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from interval_span_map.service import Client
from tests.transport import LocalStream

LOGS = []

RECOVERY_SEED = 71953


def recovery_preset_ops(seed=RECOVERY_SEED):
    """The 1,024 preset intervals with the mandated random 64-byte labels.

    Coordinates and the 16-operation batch boundaries are the original
    ten-wave workload's; labels are drawn in ascending interval-start order
    from ``random.Random(71953).randbytes(64)`` and canonical Base64 encoded.
    """
    rng = random.Random(seed)
    ops = []
    for j in range(-512, 512):
        tag = base64.b64encode(rng.randbytes(64)).decode('ascii')
        ops.append(assign(4 * j, 4 * j + 2, tag))
    return ops


def command(*args):
    python = sys.executable or os.readlink('/proc/self/exe')
    return [python, '-B', *map(str, args)]


def ok(reply):
    assert reply.get('ok'), reply
    return {key: value for key, value in reply.items() if key != 'ok'}


def assign(lo, hi, tag=''):
    return dict(op='assign', lo=lo, hi=hi, tag=tag)


def clear(lo, hi):
    return dict(op='clear', lo=lo, hi=hi)


def expected_window(history, lo, hi):
    ends = sorted({lo, hi} | {edge for item in history for edge in (item['lo'], item['hi']) if lo < edge < hi})
    result = []
    for a, b in zip(ends, ends[1:]):
        tag = expected_point(history, a)
        if tag is not None:
            if result and result[-1][1:] == [a, tag]:
                result[-1][1] = b
            else:
                result.append([a, b, tag])
    return result


def expected_point(history, x):
    for item in reversed(history):
        if item['lo'] <= x < item['hi']:
            return item.get('tag')
    return None


class TestClient(Client):
    def __init__(self, address):
        if isinstance(address, int):
            super().__init__(address)
        else:
            self.sock = LocalStream(int(address['fd']))
            self.sock.settimeout(5)


def line(stream, seconds):
    assert select.select([stream], [], [], seconds)[0], 'subprocess did not respond'
    data = stream.readline()
    assert data, 'unexpected subprocess EOF'
    return json.loads(data)


class Service:
    """Direct wait4 ownership, with file-backed logs and explicit deadlines."""
    def __init__(self, directory, *, direct=False, limit=4096, phase='', timing='{}', startup=True):
        self.stdout = tempfile.TemporaryFile()
        self.stderr = tempfile.TemporaryFile()
        self.directory = Path(directory)
        self.phase = phase
        self.log = None
        self.ready = None
        self.rss = None
        self.code = None
        self.broker = None
        inherited = ()
        if os.getenv('ISM_TEST_SOCKETPAIR') == '1':
            self.broker, acceptor = socket.socketpair()
            self.broker.settimeout(5)
            inherited = (acceptor.fileno(),)
        if direct or inherited:
            broker_fd = str(inherited[0]) if inherited else ''
            self.args = command('-m', 'tests.worker', directory, limit, phase, timing, broker_fd, int(not direct))
        else:
            self.args = command('-m', 'interval_span_map', 'serve', '--dir', directory, '--port', 0)
        try:
            self.proc = subprocess.Popen(self.args, stdout=self.stdout, stderr=self.stderr, pass_fds=inherited)
        finally:
            if inherited:
                acceptor.close()
        self.offset = 0
        try:
            if startup:
                self.ready = self.event(46)
                assert self.ready.get('ready'), self.ready
                if direct:
                    assert self.ready['pid'] == self.proc.pid
        except BaseException:
            self.close(kill=True)
            raise

    def event(self, seconds=5):
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            data = os.pread(self.stdout.fileno(), 65536, self.offset)
            if b'\n' in data:
                event = data.split(b'\n', 1)[0]
                self.offset += len(event) + 1
                return json.loads(event)
            stderr = os.pread(self.stderr.fileno(), 65536, 0)
            if stderr:
                raise AssertionError(('service startup error', stderr.decode(errors='replace')))
            time.sleep(.005)
        raise AssertionError(('timed out waiting for service event', data,
                              os.pread(self.stderr.fileno(), 65536, 0)))

    def connection(self):
        if self.broker is None:
            return self.ready['port'], None
        local, remote = socket.socketpair()
        try:
            with remote:
                self.broker.sendmsg([b'c'], [(socket.SOL_SOCKET, socket.SCM_RIGHTS,
                                              array.array('i', [remote.fileno()]))])
            return {'fd': local.fileno()}, local
        except BaseException:
            local.close()
            raise

    def client(self):
        address, local = self.connection()
        if local is not None:
            local.detach()
        return TestClient(address)

    def close(self, *, kill=False, natural=False, seconds=12):
        if self.code is not None:
            return self.code
        if not natural:
            os.kill(self.proc.pid, signal.SIGKILL if kill else signal.SIGTERM)
        timeout = time.monotonic() + seconds
        while True:
            pid, status, usage = os.wait4(self.proc.pid, os.WNOHANG)
            if pid:
                break
            if time.monotonic() >= timeout:
                if self.ready and self.ready['pid'] != self.proc.pid:
                    try:
                        os.kill(self.ready['pid'], signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                os.kill(self.proc.pid, signal.SIGKILL)
                pid, status, usage = os.wait4(self.proc.pid, 0)
                timed_out = True
                break
            time.sleep(.005)
        self.code = self.proc.returncode = os.waitstatus_to_exitcode(status)
        self.rss = usage.ru_maxrss / (1024 if sys.platform == 'darwin' else 1)
        self.stdout.seek(0)
        self.stderr.seek(0)
        self.log = dict(command=self.args, pid=pid, status=self.code, stdout=self.stdout.read().decode(errors='replace'),
                        stderr=self.stderr.read().decode(errors='replace'))
        LOGS.append(self.log)
        self.stdout.close()
        self.stderr.close()
        if self.broker:
            self.broker.close()
        assert not locals().get('timed_out'), self.log
        return self.code

    def __enter__(self):
        return self

    def __exit__(self, exc, *_):
        code = self.close()
        if exc is None:
            assert code == 0, self.log

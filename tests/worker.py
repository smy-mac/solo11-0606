"""Private fault barrier, available only when the test harness starts the worker."""
import array
import json
import os
import signal
import socket
from functools import partial
import sys

from interval_span_map import service
from interval_span_map.service import Timing, listen_loopback, supervise, worker
from tests.support import TestClient
from tests.transport import LocalStream
from interval_span_map.store import Limits, Store


class SocketPairAcceptor:
    """Test-only acceptor for already-connected, inherited local descriptors."""
    def __init__(self, fd):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM, 0, fileno=fd)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def close(self):
        self.sock.close()

    def listen(self, _):
        pass

    def getsockname(self):
        return 'inherited socketpairs'

    def settimeout(self, timeout):
        self.sock.settimeout(timeout)

    def accept(self):
        handles = array.array('i')
        data, ancillary, _, _ = self.sock.recvmsg(1, socket.CMSG_SPACE(handles.itemsize))
        if not data:
            raise TimeoutError
        for level, kind, value in ancillary:
            if (level, kind) == (socket.SOL_SOCKET, socket.SCM_RIGHTS):
                handles.frombytes(value[:handles.itemsize])
        assert len(handles) == 1
        os.set_inheritable(handles[0], False)
        return LocalStream(handles[0]), None


def main():
    if sys.argv[1] == 'client':
        fd = int(sys.argv[2])
        service.Client = lambda _: TestClient({'fd': fd})
        sys.argv[1:] = ['client', '--port', '1']
        return service.main()
    directory, limit, stop_at, timing, fd, supervised = sys.argv[1:]

    def phase(name):
        if stop_at == name:
            print(json.dumps({'phase': name}), flush=True)
            while True:
                signal.pause()

    if stop_at == 'read_blocked':
        class PausedReadStore(Store):
            def window(self, owner, token, lo, hi, **kwargs):
                with self.snapshot(owner, token):
                    phase('read_blocked')
                return super().window(owner, token, lo, hi, **kwargs)

        service.Store = PausedReadStore

    run = partial(worker, limits=Limits(intervals=int(limit)),
                  phase=phase if stop_at else None, timing=Timing(**json.loads(timing)),
                  _listen=(lambda _: SocketPairAcceptor(int(fd))) if fd else listen_loopback)
    return supervise(directory, 0, _worker=run) if supervised == '1' else run(directory, 0)


if __name__ == '__main__':
    raise SystemExit(main())

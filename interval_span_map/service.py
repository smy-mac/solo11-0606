"""Bounded loopback protocol, worker lifecycle and CLI."""
import argparse
import collections
import json
import os
import select
import signal
import socket
import struct
import sys
import threading
import time
from dataclasses import dataclass, field

from .store import (Busy, Capacity, Corrupt, Deadline, ImportGone, Limits, RequestError, Store, Unknown,
                    check_time)

MAX_FRAME = 1024 ** 2
LENGTH = struct.Struct('>I')
FIELDS = {
    'apply': ('expected', 'operations'), 'compact': (), 'status': (), 'pin': (),
    'point': ('view', 'x'), 'window': ('view', 'lo', 'hi'), 'release': ('view',),
    'import_begin': ('window', 'shards'), 'import_put': ('import', 'index', 'intervals'),
    'import_check': ('import',), 'import_cancel': ('import',),
    'import_publish': ('import', 'expected'),
}


def json_bytes(value):
    return json.dumps(value, separators=(',', ':'), ensure_ascii=True, allow_nan=False).encode('ascii')


def parse(data):
    def pairs(items):
        result = dict(items)
        if len(result) != len(items):
            raise ValueError('duplicate JSON field')
        return result

    def invalid_constant(_):
        raise ValueError('expected finite JSON')

    try:
        return json.loads(data.decode('utf-8'), object_pairs_hook=pairs, parse_constant=invalid_constant)
    except (ValueError, RecursionError) as exc:
        raise RequestError('invalid UTF-8 JSON') from exc


def read_exact(sock, size, deadline, stopping=None):
    data = bytearray(size)
    remaining = memoryview(data)
    while remaining:
        check_time(deadline)
        if stopping is not None and stopping.is_set():
            raise EOFError
        available = max(.001, deadline - time.monotonic())
        sock.settimeout(min(.1, available) if stopping is not None else available)
        try:
            received = sock.recv_into(remaining)
        except TimeoutError:
            if stopping is None:
                raise
            continue
        if not received:
            raise EOFError
        remaining = remaining[received:]
    return data


def receive(sock, idle=120, frame=5, stopping=None):
    first = read_exact(sock, 1, time.monotonic() + idle, stopping)
    deadline = time.monotonic() + frame
    size, = LENGTH.unpack(first + read_exact(sock, 3, deadline, stopping))
    if not 0 < size <= MAX_FRAME:
        raise Capacity('frame length')
    return read_exact(sock, size, deadline, stopping)


def send(sock, value, timeout=5):
    data = json_bytes(value)
    if len(data) > MAX_FRAME:
        raise Capacity('response frame length')
    sock.settimeout(timeout)
    sock.sendall(LENGTH.pack(len(data)) + data)


def error(exc):
    if isinstance(exc, RequestError):
        code = exc.code
    elif isinstance(exc, Capacity):
        code = 'capacity'
    elif isinstance(exc, Corrupt):
        code = 'corrupt'
    else:
        code = 'io_error'
    return {'ok': False, 'error': code, 'message': str(exc)}


def success(value):
    return {'ok': True, **value}


@dataclass(frozen=True)
class Timing:
    idle: float = 120
    frame: float = 5
    queue: float = 5
    query: float = 5
    mutation: float = 30
    shutdown: float = 10


@dataclass
class Job:
    name: str
    args: tuple
    expires: float
    lane: str = 'commit'
    done: threading.Event = field(default_factory=threading.Event)
    cancelled: threading.Event = field(default_factory=threading.Event)
    started: float = 0
    reply: dict = field(default_factory=dict)


class Server:
    def __init__(self, store, timing, stopping):
        self.store, self.timing, self.stopping = store, timing, stopping
        self.condition = threading.Condition()
        self.pending = collections.deque()
        self.executing = None
        self.clients = {}
        self.workers = []
        self.query_deadlines = {}
        self.query_lock = threading.Lock()

    def run(self, listener):
        listener.settimeout(.05)
        self.workers = [threading.Thread(target=target, daemon=True)
                        for target in (self.mutations, self.staging, self.maintenance)]
        for worker in self.workers:
            worker.start()
        try:
            while not self.stopping.is_set() and not self.store.failed:
                self.check_queries()
                try:
                    sock, _ = listener.accept()
                except TimeoutError:
                    continue
                self.clients = {t: s for t, s in self.clients.items() if t.is_alive()}
                if len(self.clients) >= 8:
                    # Refuse immediately without making the acceptor wait for a client.
                    with sock:
                        sock.setblocking(False)
                        try:
                            data = json_bytes(error(Busy('connection limit')))
                            sock.send(LENGTH.pack(len(data)) + data)
                        except OSError:
                            pass
                    continue
                t = threading.Thread(target=self.connection, args=(sock,), daemon=True)
                self.clients[t] = sock
                t.start()
        finally:
            listener.close()
            self.shutdown()

    def check_queries(self):
        now = time.monotonic()
        with self.query_lock:
            expired = [sock for sock, deadline in self.query_deadlines.items() if now >= deadline]
            for sock in expired:
                self.query_deadlines.pop(sock, None)
        for sock in expired:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def shutdown(self):
        self.stopping.set()
        deadline = time.monotonic() + self.timing.shutdown
        with self.condition:
            for job in self.pending:
                job.cancelled.set()
                job.reply = error(Busy('server stopping'))
                job.done.set()
            self.pending.clear()
            if self.executing:
                self.executing.cancelled.set()
            self.condition.notify_all()
        for sock in self.clients.values():
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        threads = self.workers + list(self.clients)
        for thread in threads:
            thread.join(max(0, deadline - time.monotonic()))
        if any(thread.is_alive() for thread in threads):
            print('shutdown deadline exceeded', file=sys.stderr, flush=True)
            os._exit(124)

    def maintenance(self):
        while not self.stopping.wait(.05):
            try:
                self.store.collect()
            except Unknown as exc:
                print(str(exc), file=sys.stderr, flush=True)
                self.stopping.set()

    def connection(self, sock):
        owner = object()
        with sock:
            try:
                while not self.stopping.is_set():
                    try:
                        body = receive(sock, self.timing.idle, self.timing.frame, self.stopping)
                    except Capacity as exc:
                        send(sock, error(exc), self.timing.frame)
                        break
                    try:
                        reply = self.dispatch(sock, owner, parse(body))
                    except (RequestError, Capacity, Corrupt, OSError) as exc:
                        reply = error(exc)
                    send(sock, reply, self.timing.frame)
                    if reply.get('error') == 'result_unknown' and self.store.failed:
                        self.stopping.set()
                        break
            except (EOFError, OSError, Deadline):
                pass
            finally:
                self.store.disconnect(owner)

    def dispatch(self, sock, owner, request):
        if not isinstance(request, dict) or not isinstance(request.get('op'), str):
            raise RequestError('expected request object with op')
        name = request['op']
        fields = FIELDS.get(name)
        if fields is None or request.keys() != {'op', *fields}:
            raise RequestError('unknown operation or incorrect fields')
        args = tuple(request[key] for key in fields)
        if name == 'import_put':
            return self.enqueue(sock, name, args, serialized=True)
        if name in ('import_publish',):
            return self.enqueue(sock, name, args, serialized=True)
        if name in ('apply', 'compact', 'import_begin', 'import_cancel'):
            return self.enqueue(sock, name, args)
        if name in ('point', 'window'):
            deadline = time.monotonic() + self.timing.query
            with self.query_lock:
                self.query_deadlines[sock] = deadline
            try:
                return success(getattr(self.store, name)(owner, *args, deadline=deadline))
            finally:
                with self.query_lock:
                    self.query_deadlines.pop(sock, None)
        if name in ('import_check',):
            return success(self.store.import_state(*args))
        if name in ('pin', 'release'):
            return success(getattr(self.store, name)(owner, *args))
        return success(self.store.status())

    def enqueue(self, sock, name, args, serialized=False):
        job = Job(name, args, time.monotonic() + self.timing.queue)
        with self.condition:
            if self.stopping.is_set() or len(self.pending) >= 2:
                raise Busy('mutation queue full or stopping')
            # Staged uploads run on their own worker and never hold the commit lane.
            job.lane = 'stage' if serialized else 'commit'
            self.pending.append(job)
            # Two lane workers share this condition; wake both to avoid stranding jobs.
            self.condition.notify_all()
        try:
            while not job.done.wait(.025):
                with self.condition:
                    started = job.started
                    if not started and time.monotonic() >= job.expires:
                        raise Deadline('mutation queue timeout')
                if started and time.monotonic() >= started + self.timing.mutation:
                    self.stopping.set()
                    raise Unknown('mutation deadline; inspect committed state')
                if self.stopping.is_set():
                    raise EOFError
                if select.select([sock], [], [], 0)[0]:
                    if not sock.recv(1, socket.MSG_PEEK):
                        raise EOFError
                    # Pipelining could hide EOF and would admit a second in-flight request.
                    raise EOFError
            return job.reply
        finally:
            with self.condition:
                job.cancelled.set()
                if job in self.pending:
                    self.pending.remove(job)

    def mutations(self):
        while True:
            with self.condition:
                self.condition.wait_for(lambda: self.pending or self.stopping.is_set())
                if self.stopping.is_set():
                    return
                job = next((item for item in self.pending if item.lane == 'commit'), None)
                if job is None:
                    self.condition.wait(timeout=.05)
                    continue
                self.pending.remove(job)
                if job.cancelled.is_set() or time.monotonic() >= job.expires:
                    job.reply = error(Deadline('mutation queue timeout'))
                    job.done.set()
                    continue
                job.started = time.monotonic()
                self.executing = job
            try:
                job.reply = success(self.execute(job, self.timing.mutation))
            except (RequestError, Capacity, Corrupt, OSError) as exc:
                job.reply = error(exc)
                if self.store.failed:
                    print(str(exc), file=sys.stderr, flush=True)
            finally:
                with self.condition:
                    self.executing = None
                    job.done.set()


    def execute(self, job, duration):
        return getattr(self.store, job.name)(*job.args, deadline=MutationDeadline(job, duration))

    def staging(self):
        while True:
            with self.condition:
                self.condition.wait_for(lambda: any(item.lane == 'stage' for item in self.pending)
                                        or self.stopping.is_set())
                if self.stopping.is_set():
                    return
                job = next((item for item in self.pending if item.lane == 'stage'), None)
                if job is None:
                    continue
                self.pending.remove(job)
                if job.cancelled.is_set() or time.monotonic() >= job.expires:
                    job.reply = error(Deadline('mutation queue timeout'))
                    job.done.set()
                    continue
                job.started = time.monotonic()
            try:
                job.reply = success(self.execute(job, self.timing.queue + self.timing.mutation))
            except (RequestError, Capacity, Corrupt, OSError) as exc:
                job.reply = error(exc)
            finally:
                with self.condition:
                    job.done.set()


class MutationDeadline:
    def __init__(self, job, duration):
        self.job = job
        self.end = job.started + duration

    def __call__(self):
        if self.job.cancelled.is_set() or self.end <= time.monotonic():
            raise Deadline('mutation cancelled before publication')


def listen_loopback(port):
    listener = socket.socket()
    try:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(('127.0.0.1', port))
        return listener
    except BaseException:
        listener.close()
        raise


def worker(directory, port, *, limits=Limits(), timing=Timing(), phase=None, notify=None, _listen=listen_loopback):
    stopping = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stopping.set())
    try:
        with Store(directory, limits, _phase=phase) as store:
            if stopping.is_set():
                return 1
            with _listen(port) as listener:
                listener.listen(8)
                address = listener.getsockname()
                endpoint = {'port': address[1]} if isinstance(address, tuple) else {'test_socket': address}
                print(json_bytes({'ready': True, 'pid': os.getpid(), **endpoint}).decode(), flush=True)
                if notify is not None:
                    os.write(notify, b'R')
                    os.close(notify)
                Server(store, timing, stopping).run(listener)
            return int(store.failed)
    except (RequestError, Corrupt, Capacity, OSError) as exc:
        print(json_bytes(error(exc)).decode(), file=sys.stderr, flush=True)
        return 1


def supervise(directory, port, *, _worker=worker):
    stopping = False

    def stop(*_):
        nonlocal stopping
        stopping = True

    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, stop)
    read_fd, write_fd = os.pipe()
    pid = os.fork()
    if not pid:
        os.close(read_fd)
        try:
            code = _worker(directory, port, notify=write_fd)
        except BaseException:
            import traceback
            traceback.print_exc()
            code = 1
        os._exit(code)
    os.close(write_fd)
    deadline = time.monotonic() + 45
    signalled = False
    try:
        while True:
            done, status = os.waitpid(pid, os.WNOHANG)
            if done:
                code = os.waitstatus_to_exitcode(status)
                return code if code >= 0 else 128 - code
            if read_fd is not None and select.select([read_fd], [], [], 0)[0]:
                if os.read(read_fd, 1) == b'R' and not signalled:
                    deadline = float('inf')
                os.close(read_fd)
                read_fd = None
            if stopping and not signalled:
                os.kill(pid, signal.SIGTERM)
                deadline = min(deadline, time.monotonic() + 10)
                signalled = True
            if time.monotonic() >= deadline:
                os.kill(pid, signal.SIGKILL)
                os.waitpid(pid, 0)
                print('startup or shutdown deadline exceeded', file=sys.stderr, flush=True)
                return 124
            time.sleep(.02)
    finally:
        if read_fd is not None:
            os.close(read_fd)


class Client:
    def __init__(self, port):
        self.sock = socket.create_connection(('127.0.0.1', port), timeout=5)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.sock.close()

    def request(self, op, **fields):
        send(self.sock, {'op': op, **fields})
        return parse(receive(self.sock, 36))


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest='command', required=True)
    for name in ('serve', 'client'):
        cmd = sub.add_parser(name)
        cmd.add_argument('--port', type=int, required=True)
        if name == 'serve':
            cmd.add_argument('--dir', required=True)
    args = parser.parse_args()
    if not 0 <= args.port <= 65535 or args.command == 'client' and not args.port:
        parser.error('port out of range')
    if args.command == 'serve':
        return supervise(args.dir, args.port)
    try:
        with Client(args.port) as client:
            while line := sys.stdin.buffer.readline(MAX_FRAME + 2):
                if len(line.rstrip(b'\r\n')) > MAX_FRAME:
                    print(json_bytes(error(Capacity('input line too long'))).decode(), flush=True)
                    return 1
                send(client.sock, parse(line))
                print(receive(client.sock, 36).decode(), flush=True)
    except (RequestError, Capacity) as exc:
        print(json_bytes(error(exc)).decode(), file=sys.stderr)
        return 1
    except (EOFError, OSError) as exc:
        print(json_bytes(error(Unknown(str(exc) or 'connection closed'))).decode(), file=sys.stderr)
        return 1
    return 0

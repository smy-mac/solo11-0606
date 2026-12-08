"""Local IPC adapter for socketpair-only test environments."""
import os
import select
import socket
import time


class LocalStream:
    def __init__(self, fd):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM, 0, fileno=fd)
        self.sock.setblocking(False)
        self.timeout = 5

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def close(self):
        self.sock.close()

    def fileno(self):
        return self.sock.fileno()

    def settimeout(self, seconds):
        self.timeout = seconds

    def setblocking(self, enabled):
        self.timeout = None if enabled else 0

    def shutdown(self, how):
        self.sock.shutdown(how)

    def recv(self, size, _flags=0):
        if not select.select([self], [], [], self.timeout)[0]:
            raise TimeoutError
        return os.read(self.fileno(), size)

    def recv_into(self, output):
        part = self.recv(len(output))
        output[:len(part)] = part
        return len(part)

    def send(self, data):
        return os.write(self.fileno(), data)

    def sendall(self, data):
        deadline = time.monotonic() + self.timeout
        remaining = memoryview(data)
        while remaining:
            if not select.select([], [self], [], max(0, deadline - time.monotonic()))[1]:
                raise TimeoutError
            remaining = remaining[self.send(remaining):]

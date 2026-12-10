"""Client process for the checkpoint hybrid load.

Roles (one JSON line in, one JSON line out):
- cp_open    : open a named checkpoint on this connection, remember the handle
- cp_reopen  : close this connection, open a fresh TCP connection and reopen
               the same name (new connection ownership and view token)
- cp_read    : run the wave queries with the remembered checkpoint handle
- cp_release : release the remembered checkpoint handle
- latest_read: transient live pin -> queries -> release (current graph)
- write      : run one wave's batches and optional compact; after every
               acknowledged mutation sample the managed directory's logical size
"""
import json
import sys
import time

from tests.support import TestClient, ok
from tests.workload_spec import directory_logical_bytes


class CheckpointDriver:
    def __init__(self, address):
        self.address = address
        self.client = TestClient(address)
        self.name = None
        self.view = None

    def _reconnect(self):
        try:
            self.client.sock.close()
        except OSError:
            pass
        self.client = TestClient(self.address)

    def handle(self, call):
        role = call['role']
        if role == 'cp_open':
            self.name = call['name']
            reply = ok(self.client.request('checkpoint_open', name=self.name))
            self.view = reply['view']
            return {'view': self.view, 'version': reply['version'],
                    'checkpoint_generation': reply.get('checkpoint_generation')}
        if role == 'cp_reopen':
            old_view = self.view
            self._reconnect()
            reply = ok(self.client.request('checkpoint_open', name=self.name))
            self.view = reply['view']
            return {'view': self.view, 'old_view': old_view,
                    'version': reply['version'],
                    'new_connection': True}
        if role == 'cp_release':
            if self.view is not None:
                ok(self.client.request('release', view=self.view))
            self.view = None
            return {}
        if role == 'cp_read':
            replies, samples = [], []
            for query in call['queries']:
                before = time.monotonic_ns()
                replies.append(ok(self.client.request(**query, view=self.view)))
                samples.append(time.monotonic_ns() - before)
            return {'replies': replies, 'query_ns': samples}
        if role == 'latest_read':
            pin = ok(self.client.request('pin'))
            try:
                replies, samples = [], []
                for query in call['queries']:
                    before = time.monotonic_ns()
                    replies.append(ok(self.client.request(**query, view=pin['view'])))
                    samples.append(time.monotonic_ns() - before)
            finally:
                ok(self.client.request('release', view=pin['view']))
            return {'replies': replies, 'query_ns': samples}
        if role == 'write':
            version = call['version']
            data_dir = call['data_dir']
            commits, samples = [], []
            for batch in call['batches']:
                reply = ok(self.client.request('apply', expected=version, operations=batch))
                version += 1
                commits.append(reply)
                samples.append({'point': 'apply', 'version': reply['version'],
                                'bytes': directory_logical_bytes(data_dir)})
            if call.get('compact'):
                reply = ok(self.client.request('compact'))
                commits.append(reply)
                samples.append({'point': 'compact', 'version': reply['version'],
                                'bytes': directory_logical_bytes(data_dir)})
            return {'commits': commits, 'samples': samples}
        raise ValueError('unknown role: ' + role)


def main():
    driver = CheckpointDriver(json.loads(sys.argv[1]))
    for raw in sys.stdin:
        call = json.loads(raw)
        started = time.monotonic_ns()
        reply = driver.handle(call)
        print(json.dumps({'result': reply,
                          'elapsed_ns': time.monotonic_ns() - started}), flush=True)


if __name__ == '__main__':
    main()

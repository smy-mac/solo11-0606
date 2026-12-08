"""Independent client process for one role in the fixed workload."""
import json
import sys
import time

from tests.support import TestClient, ok


def main():
    with TestClient(json.loads(sys.argv[1])) as client:
        for raw in sys.stdin:
            call = json.loads(raw)
            start = time.monotonic_ns()
            if call['role'] == 'pin':
                reply = ok(client.request('pin'))
            elif call['role'] == 'release':
                reply = ok(client.request('release', view=call['view']))
            elif call['role'] == 'write':
                version = call['version']
                result = []
                for batch in call['batches']:
                    result.append(ok(client.request('apply', expected=version, operations=batch)))
                    version += 1
                if call['compact']:
                    result.append(ok(client.request('compact')))
                reply = result
            else:
                transient = call.get('view') is None
                pin = ok(client.request('pin')) if transient else {'view': call['view']}
                replies, samples = [], []
                for query in call['queries']:
                    before = time.monotonic_ns()
                    replies.append(ok(client.request(**query, view=pin['view'])))
                    samples.append(time.monotonic_ns() - before)
                if transient:
                    ok(client.request('release', view=pin['view']))
                reply = {'replies': replies, 'query_ns': samples}
            print(json.dumps({'result': reply, 'elapsed_ns': time.monotonic_ns() - start}), flush=True)


if __name__ == '__main__':
    main()

"""Run after `wrangler dev --local --config bench/wrangler.toml --port 8787`."""
import hashlib
import http.client
import os
import statistics
import time

conn = http.client.HTTPConnection('127.0.0.1', 8787, timeout=30)
MiB = 1024**2
samples = {}
for n in range(22):
    # A new object version forces a miss without relying on eviction timing.
    data = os.urandom(12 * MiB)
    digest = 'sha256:' + hashlib.sha256(data).hexdigest()
    conn.request('PUT', '/', data)
    res = conn.getresponse()
    assert res.status == 204, res.read()[:200]
    res.read()
    for mode, start, length in [('eager', 0, len(data)), ('lazy', 5 * MiB + 37, MiB)]:
        headers = {'Docker-Content-Digest': digest}
        if mode == 'lazy':
            headers['Range'] = f'bytes={start}-{start + length - 1}'
        for expected in ['BYPASS', 'MISS', 'HIT']:
            if expected == 'HIT':
                time.sleep(0.15)  # allow background cache.put to finish outside timed interval
            t = time.perf_counter()
            conn.request('GET', '/direct' if expected == 'BYPASS' else '/cache', headers=headers)
            res = conn.getresponse()
            body = res.read()
            elapsed = (time.perf_counter() - t) * 1000
            assert res.status == (206 if mode == 'lazy' else 200), (res.status, body[:150])
            assert res.getheader('X-Blob-Cache') == expected, (n, mode, expected, res.headers.items())
            assert body == data[start:start + length]
            if mode == 'lazy':
                assert res.getheader('Content-Range') == f'bytes {start}-{start + length - 1}/{len(data)}'
            if n >= 2:
                samples.setdefault((mode, expected), []).append(elapsed)
for key, values in samples.items():
    print(*key, 'n', len(values), 'median ms', round(statistics.median(values), 2),
          'p95 ms', round(sorted(values)[18], 2))

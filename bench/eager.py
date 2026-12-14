"""Full-body benchmark for the local bench Worker. Check 'Blob segments' in Wrangler logs."""
import hashlib
import http.client
import json
import os
import sys
import time

MiB = 1024**2
conn = http.client.HTTPConnection('127.0.0.1', 8787, timeout=180)


def post(path, body=None, headers=None):
    conn.request('POST', path, body, headers or {})
    res = conn.getresponse()
    data = res.read()
    assert res.status in (200, 204), (res.status, data[:500])
    return json.loads(data) if data else None


def seed(mib):
    upload = post('/init')
    parts = []
    digest = hashlib.sha256()
    for offset in range(0, mib, 32):
        block = os.urandom(min(32, mib - offset) * MiB)
        digest.update(block)
        parts.append(post('/part', block, {'Upload-Id': upload, 'Part': str(len(parts) + 1)}))
    post('/complete', json.dumps(parts), {'Upload-Id': upload})
    conn.close()
    return digest.hexdigest()


def pull(mib, digest, path, label):
    check = hashlib.sha256()
    size = 0
    start = time.perf_counter()
    conn.request('GET', path, headers={'Docker-Content-Digest': 'sha256:' + digest})
    res = conn.getresponse()
    assert res.status == 200, (res.status, res.read(512))
    assert res.getheader('X-Blob-Cache') == ('BYPASS' if path == '/direct' else 'SEGMENTED')
    while block := res.read(MiB):
        size += len(block)
        check.update(block)
    elapsed = time.perf_counter() - start
    assert size == mib * MiB and check.hexdigest() == digest
    print(mib, label, size, 'SHA256 OK', round(elapsed, 3), 's', round(mib / elapsed, 1), 'MiB/s', flush=True)


for mib in map(int, sys.argv[1:] or [65, 1024, 2048]):
    digest = seed(mib)
    print('seeded', mib, digest, flush=True)
    for path, label in [('/direct', 'off'), ('/segmented', 'cold'), ('/segmented', 'warm1'),
                        ('/segmented', 'warm2'), ('/direct', 'off2')]:
        pull(mib, digest, path, label)
        time.sleep(0.5)

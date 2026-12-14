"""Replay recorded SOCI ranges on synthetic layers. Run with the local bench Worker."""
from collections import Counter
from hashlib import sha256
from http.client import HTTPConnection
from os import urandom
from statistics import median
from time import perf_counter, sleep

# From soci-shared-reader-fix-20261209/evidence/{fixed,fixed-extended}-results.json.
# Adjacent pairs are preserved. This combines several fixture runs, not a startup trace.
spans = [
    (62122885, 63175889), (63175890, 64228838), (51593859, 52646715), (52646716, 53699646),
    (20006165, 21059109), (21059110, 22112068), (41064342, 42117295), (42117296, 43170149),
    (35799896, 36852803), (36852804, 37905563), (30535325, 31588294), (31588295, 32641087),
    (9476781, 10529678), (10529679, 11582718), (46328995, 47381997), (47381998, 48434815),
    (56858216, 57910969), (57910970, 58963866), (4212018, 5264961), (5264962, 6317822),
]
MiB = 1024**2
conn = HTTPConnection('127.0.0.1', 8787, timeout=240)


def seed(size):
    # Different random block per MiB without holding a GiB in the client.
    digest = sha256()
    expected = {span: bytearray() for span in spans}
    conn.putrequest('PUT', '/')
    conn.putheader('Content-Length', str(size))
    conn.endheaders()
    for offset in range(0, size, MiB):
        block = urandom(MiB)
        digest.update(block)
        conn.send(block)
        for (a, b), buf in expected.items():
            if a < offset + MiB and b >= offset:
                buf.extend(block[max(0, a-offset):b-offset+1])
    res = conn.getresponse()
    assert res.status == 204, (res.status, res.read()[:200])
    res.read()
    conn.close()  # Do not reuse the upload connection for large streaming responses.
    return digest.hexdigest(), expected


def download(path, span=None):
    headers = {'Docker-Content-Digest': 'sha256:' + digest}
    if span:
        a, b = span
        headers['Range'] = f'bytes={a}-{b}'
    start = perf_counter()
    conn.request('GET', path, headers=headers)
    res = conn.getresponse()
    assert res.status == (206 if span else 200), (res.status, res.read()[:200])
    if span:
        data = res.read()
        elapsed = perf_counter() - start
        assert res.getheader('Content-Range') == f'bytes {a}-{b}/{size}'
        assert data == expected[span]
    else:
        check = sha256()
        while block := res.read(MiB):
            check.update(block)
        elapsed = perf_counter() - start
        assert check.hexdigest() == digest
    return elapsed * 1000, res.getheader('X-Blob-Cache')


for mib in [32, 256, 1024]:
    size = mib * MiB
    eager = [[], [], []]
    passes = [[], [], []]
    counts = [Counter(), Counter(), Counter()]
    runs = 1 if mib == 1024 else 5
    for run in range(runs):
        digest, expected = seed(size)
        print('seeded', mib, flush=True)
        for i, path in enumerate(['/direct', '/cache', '/cache']):
            if i == 2:
                sleep(0.4)
            ms, outcome = download(path)
            assert outcome == (['BYPASS', 'MISS', 'HIT'][i] if mib <= 32 else 'BYPASS'), outcome
            eager[i].append(ms)
            print('full', mib, outcome, round(ms, 2), flush=True)
        if mib > 32:
            for i, path in enumerate(['/direct', '/cache', '/cache']):
                if i == 2:
                    sleep(0.4)
                total = 0
                for span in spans:
                    ms, outcome = download(path, span)
                    assert outcome == ['BYPASS', 'MISS', 'HIT'][i], (span, outcome)
                    counts[i][outcome] += 1
                    total += ms
                passes[i].append(total)
        print('complete', mib, run + 1, flush=True)
    print(mib, 'full median ms', [round(median(v), 2) for v in eager], flush=True)
    if mib > 32:
        print(mib, '20 spans median ms', [round(median(v), 2) for v in passes], counts, flush=True)

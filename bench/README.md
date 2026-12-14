# Blob cache benchmark

The registry serves single byte ranges from R2 without enabling the cache. Caching defaults to off. Set the Worker variable `BLOB_CACHE` to the string `true` for small full downloads and exact ranges, or `segmented` to also test multi-GiB full downloads. The `X-Blob-Cache` header on R2 downloads reports `HIT`, `MISS`, `BYPASS`, or `SEGMENTED`. The last mode reports final hit counts in the Worker logs because the headers are sent before all cache lookups finish.

After authentication, the Worker checks the repository entry in R2 and resolves any UUID pointer. It keys cached bytes by object version, digest and byte interval, so deletion or replacement takes effect even while cached bytes remain. A hit still incurs metadata reads. Full downloads up to 32 MiB use a single cache entry. In `segmented` mode, larger full downloads up to 4 GiB stream sequential 32 MiB cache entries as one HTTP 200. Each cold segment adds one ranged R2 GET and one cache write, in addition to its cache lookup. This mode requires sufficient [Workers Cache API call quota](https://developers.cloudflare.com/workers/platform/limits/#cache-api-limits): a cold 2 GiB pull needs 128 cache calls, more than the Free plan allows. Ranges up to 4 MiB cache exactly the requested bytes. Equivalent suffix and absolute ranges share an entry. Different intervals, even overlapping ones, do not. Larger ranges and layers over the configured cap stream directly from R2. Entries expire after a day or on earlier eviction.

## Run locally

From the repo root in two terminals:

```sh
node_modules/.bin/wrangler dev --local --config bench/wrangler.toml --port 8787
python3 bench/measure.py
```

For full multi-GiB tests run `python3 bench/eager.py 1024 2048` instead of `measure.py`. It creates multipart R2 fixtures, verifies the complete SHA-256 while streaming each HTTP 200, and times a direct download, a cold fill, two warm downloads, and another direct download. Verify that the Worker logs show 0 hits on the cold fill and every segment hitting on both warm pulls. Use fresh data and allow several GiB of disk space.

Keep the fixture Worker local: it accepts unauthenticated writes to a disposable simulated bucket. The harness calls the registry's blob-read code without registry authentication. It uses a fresh 12 MiB object per round, verifies response bytes, status, range and cache outcome, and times the full HTTP transfer over loopback. It waits for cache fills outside the timed interval. Two warmups precede 20 measured rounds.

## Full eager downloads, 2026-12-14

`c6id.xlarge` in us-east-1, Wrangler 4.45.4, Node 22, simulated R2 and Cache API, loopback HTTP. Times in seconds, one pull per cell including client hashing. Each row used one synthetic layer uploaded in 32 MiB parts. All downloads returned the full body and passed SHA-256 verification.

| Layer | Direct | Cold fill | Warm 1 | Warm 2 | Direct again | Warm hits per pull |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 GiB | 15.644 | 20.064 | 2.568 | 2.264 | 15.898 | 32/32 |
| 2 GiB | 33.410 | 39.688 | 4.307 | 5.207 | 32.967 | 64/64 |

Both fills started at zero hits. These numbers compare Miniflare's local multipart R2 and cache implementations, not real R2 or edge speeds. Production cold pulls would also pay for sequential cross-network reads per segment. The 65 MiB smoke test covered the short final segment.

## Exact ranges vs aligned chunks, 2026-12-14

A one-off A/B harness ran both implementations against the same local Wrangler bucket on a `c6id.large` in us-east-1. It replayed the 20 requests in `large.py`, alternating which strategy went first between rounds. All responses matched the fixture bytes. Each cell is total milliseconds for 20 sequential downloads, not per-request latency.

| Layer | Off | Aligned cold | Exact cold | Aligned warm | Exact warm |
| --- | ---: | ---: | ---: | ---: | ---: |
| 256 MiB (median of 5) | 147 | 316 | 228 | 120 | 110 |
| 1 GiB (one retry) | 156 | 295 | 217 | 124 | 109 |

The initial 1 GiB run timed out after upload. The retry used the existing blob and verified bytes against its local fixture file. Counting R2 binding calls and requested lengths, cold aligned reads used 13 GETs for 52 MiB, exact reads used 20 GETs for 20.08 MiB, and both warm passes used zero data GETs. Each pass still did 20 HEADs. This measures local overhead only; seven additional GETs could matter on real R2.

## Historical baseline: aligned chunks, 2026-12-14

Devhost `c6id.large`, us-east-1, Node 22, Wrangler 4.45.4. Each cell is median / p95 in milliseconds.

| Download | Cache off | Cold miss | Warm hit |
| --- | ---: | ---: | ---: |
| Full 12 MiB | 53.70 / 58.59 | 75.41 / 79.56 | 42.45 / 46.82 |
| 1 MiB starting at 5 MiB + 37 bytes | 8.53 / 9.19 | 19.25 / 21.57 | 6.13 / 6.71 |

Wrangler ran workerd with Miniflare's R2 and Cache API implementations. Both stored SQLite metadata and blob files under `.wrangler/state/v3` on the same host. No latency was injected. These results measure local implementation overhead, not Cloudflare edge latency, cross-region R2 reads, concurrent pulls or end-to-end SOCI startup. Repeat against a deployed, authenticated test Worker before enabling caching in production.

## Larger layers and SOCI range replay (aligned-chunk baseline)

Run `python3 bench/large.py` with the same local Worker to exercise the current exact-range implementation. The following table records the earlier aligned-chunk implementation. This writes several GiB of synthetic data. The client checks full SHA-256 digests while streaming and compares each range against the original bytes. Each round runs direct first, cache enabled second and repeat last, so OS page-cache effects can favor later reads. The 20 ranges come from two SOCI fixture result files in the host repo, not a production vLLM trace. They are 1,052,754–1,053,040 bytes each, within the first 62 MiB of each large blob.

| Workload | Cache off | Enabled, first pass | Enabled, repeat |
| --- | ---: | ---: | ---: |
| 32 MiB full | 128 ms | 197 ms (miss) | 93 ms (hit) |
| 256 MiB full | 933 ms | 974 ms (bypass) | 957 ms (bypass) |
| 256 MiB, 20 sequential ranges | 153 ms | 325 ms | 118 ms |
| 1 GiB, 20 sequential ranges | 146 ms | 442 ms | 119 ms |

32 and 256 MiB are medians of five rounds. The 1 GiB replay is one completed round. The first 1 GiB full GET timed out waiting for headers after 120 s. With a new connection after uploading and a longer timeout, full GETs took 61.2, 3.81 and 3.76 s, all bypasses. Do not interpret that spread as cache performance. The smaller tests ran before the upload connection change.

For both large sizes the first range pass had 10 misses and 10 hits; the repeat had 20 hits. The requests cover 20.08 MiB but touch 13 aligned chunks (52 MiB cold, 2.59× requested). Cache hits still require R2 metadata reads.

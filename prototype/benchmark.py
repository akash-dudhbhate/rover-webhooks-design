"""Small load simulation for the ingestion prototype (stdlib only).

Measures, on this machine, single process:
1. Ingestion throughput: N unique events + 20% duplicate retries,
   each with real HMAC signing + verification + dedupe + log append.
2. Bloom filter false-positive rate at capacity.
3. Dedupe exact-lookup avoidance (Bloom fast-path effectiveness).

Run: python3 benchmark.py
Numbers are machine-dependent; they prove the logic runs and give
order-of-magnitude cost, not production capacity claims.
"""
import time

from ingestion import BloomFilter, IngestionService, sign

SECRET = b"bench-secret"
NOW = 1_800_000_000.0


def bench_ingestion(n_unique=20_000, dup_ratio=0.2):
    """Simulate unique + duplicate webhook ingestion."""
    svc = IngestionService(secrets={"s": SECRET}, rate=1e9, burst=1e9)
    body = b'{"type":"security.event","severity":"high","host":"web-01"}'
    ts = int(NOW)
    sig = sign(SECRET, ts, body)
    n_dup = int(n_unique * dup_ratio)
    start = time.perf_counter()
    for i in range(n_unique):
        svc.accept("s", f"evt-{i}", body, sig, ts, now=NOW)
    for i in range(n_dup):                       # sender retries
        svc.accept("s", f"evt-{i}", body, sig, ts, now=NOW)
    elapsed = time.perf_counter() - start
    total = n_unique + n_dup
    print(f"ingestion: {total} requests ({n_unique} unique + {n_dup} retries) "
          f"in {elapsed:.2f}s = {total/elapsed:,.0f} req/s single-process")
    print(f"  stored in log: {len(svc.log)} (expect {n_unique}), "
          f"exact dedupe lookups: {svc.dedupe.exact_lookups} "
          f"(only retries + Bloom false positives)")
    assert len(svc.log) == n_unique, "duplicates must be stored once"


def bench_bloom(capacity=100_000):
    """Measure Bloom false-positive rate at capacity."""
    bf = BloomFilter(capacity=capacity, fp_rate=0.01)
    for i in range(capacity):
        bf.add(f"in-{i}")
    fp = sum(f"out-{i}" in bf for i in range(capacity))
    print(f"bloom: capacity={capacity}, bits={bf.m}, k={bf.k}, "
          f"memory={bf.m/8/1024:.0f} KiB, measured FP rate={fp/capacity:.2%} "
          f"(target 1%)")


if __name__ == "__main__":
    bench_ingestion()
    bench_bloom()
    print("OK: duplicates stored once, logic verified under load simulation")

#!/usr/bin/env python3
"""FluxDB vs sqlite3 benchmark.

Workloads (run in order, state carries over within each engine):
    sequential-write   put records key-00000000 .. key-(N-1)
    random-overwrite   put N seeded-random existing keys, new values
    point-read-hit     get N seeded-random existing keys (latency sampled)
    point-read-miss    get N seeded-random missing keys  (latency sampled)
    range-scan         repeated window scans totalling >= N records;
                       ops/sec counts records scanned, not scan calls

Metrics: ops/sec per workload, p50/p95 per-op latency (ms) for the two
point-read workloads, bytes on disk after the run, and space
amplification (disk bytes / live payload bytes, where live payload is
N * (key bytes + value bytes)).

Methodology
-----------
* Deterministic: keys, values and random key choices derive from --seed.
* FluxDB is opened with sync=--sync/--no-sync. With sync on, the engine
  fsyncs the active log on every acknowledged put (per CONTRACT.md).
* SQLite (stdlib) runs in WAL mode with synchronous=FULL when --sync is
  given, synchronous=OFF otherwise, one table kv(k TEXT PRIMARY KEY,
  v BLOB). Writes are batched into transactions of SQLITE_BATCH puts
  (a single transaction per workload at the default size) and committed
  at the end of each write workload; reads run outside transactions.
  This is the idiomatic way to use SQLite, but note the asymmetry it
  creates under --sync: FluxDB fsyncs per put, SQLite fsyncs per commit.
* The final flush()/commit of a write workload is inside the timed
  region; opening/closing the databases is not.
* Space is measured after a final FluxDB flush() (memtable sealed, no
  compaction, so overwritten versions still occupy disk) and after a
  SQLite WAL checkpoint (TRUNCATE). It therefore includes FluxDB's
  per-record framing/index overhead and SQLite's page/B-tree overhead.
* Both engines run in the same process, back to back, on a warm page
  cache. FluxDB runs its full sequence first, then SQLite.

Usage:
    python3 benchmark/bench.py [--records N] [--value-size BYTES]
                               [--sync | --no-sync] [--seed S]
                               [--out results.json]

Defaults (10000 records, 100-byte values, no-sync) are sized to finish
well under the 60 s budget even with a pure-Python engine (the SQLite
side alone takes a few seconds at this size on a slow VM). --sync is
fsync-bound and can be much slower, especially for FluxDB.

If the FluxDB engine (Slice A) has not landed, this script exits 1 with
an explanatory message; the SQLite side and the reporting helpers can
still be exercised via tests/test_bench_smoke.py, which injects a fake
engine through run_benchmark(flux_factory=...).
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import random
import sqlite3
import sys
import tempfile
import time

sys.path.insert(
    0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
)

try:
    from fluxdb import FluxDB
except Exception:  # pragma: no cover - engine missing entirely
    FluxDB = None

SQLITE_BATCH = 1000
DEFAULT_RECORDS = 10000
DEFAULT_VALUE_SIZE = 100
DEFAULT_SEED = 1234

CAVEATS = [
    "Python vs C: FluxDB is a pure-Python (stdlib-only) engine; SQLite is "
    "mature, heavily optimised C. Raw speed gaps mostly measure the "
    "language/runtime, not the storage design.",
    "fsync modes: with --sync, FluxDB fsyncs its log on every put while "
    "SQLite (WAL, synchronous=FULL) fsyncs once per batched commit, so "
    "sync-mode write numbers are not like-for-like durability points. "
    "With --no-sync neither engine fsyncs on the write path "
    "(SQLite synchronous=OFF) and a crash can lose acknowledged writes "
    "in both.",
    "Warm page cache: both engines run back-to-back in one process with "
    "the OS page cache warm; nothing here measures cold-cache or "
    "real-device read latency, and FluxDB runs its full sequence first.",
    "Toy scale: the default dataset (tens of thousands of small records) "
    "fits in RAM and in a handful of segments/pages. Behaviour at "
    "gigabyte scale, under memory pressure, or with concurrent readers "
    "is not measured and would differ.",
    "Design trade-offs, not just speed: FluxDB is a log-structured "
    "design that trades space amplification (stale versions until "
    "compaction) and read amplification (probing several segments, "
    "mitigated by bloom filters and the learned index) for low write "
    "amplification on overwrites; SQLite's B-tree updates pages in "
    "place, trading write amplification (page rewrites, WAL traffic) "
    "for compact space and single-tree reads. Compare the space "
    "amplification figures and the read/write mix, not ops/sec alone.",
    "Space is measured after a final flush/checkpoint but before any "
    "compaction or VACUUM, so it includes overwritten versions and "
    "free pages; a compacted/VACUUMed database would be smaller.",
    "Single process, single writer, no concurrency, no compression in "
    "either engine; values are incompressible-ish patterned bytes.",
]


# --------------------------------------------------------------------------
# Data generation (deterministic)
# --------------------------------------------------------------------------

def make_key(i: int) -> str:
    return f"key-{i:08d}"


def make_miss_key(i: int) -> str:
    return f"miss-{i:08d}"


def make_value(i: int, size: int, version: int = 0) -> bytes:
    """Deterministic value of exactly ``size`` bytes for record ``i``."""
    seed = f"{i:08d}v{version}:".encode()
    if size <= len(seed):
        return seed[:size]
    repeats = (size // len(seed)) + 1
    return (seed * repeats)[:size]


def percentile(samples, q: float):
    """Nearest-rank percentile; None for an empty sample list."""
    if not samples:
        return None
    ordered = sorted(samples)
    rank = max(1, int(round(q / 100.0 * len(ordered))))
    return ordered[min(rank, len(ordered)) - 1]


# --------------------------------------------------------------------------
# Engine adapters: put / get / scan_count / finish_writes / close / disk_bytes
# --------------------------------------------------------------------------

class FluxAdapter:
    def __init__(self, path: str, sync: bool, factory=None):
        factory = factory if factory is not None else FluxDB
        if factory is None:
            raise RuntimeError(
                "FluxDB engine is not available (fluxdb.engine has not "
                "landed yet); cannot run the FluxDB side of the benchmark"
            )
        self.path = path
        try:
            self.db = factory(path, sync=sync)
        except TypeError:
            # Tolerate factories/fakes that only accept a path.
            self.db = factory(path)

    def put(self, key: str, value: bytes) -> None:
        self.db.put(key, value)

    def get(self, key: str):
        return self.db.get(key)

    def scan_count(self, start: str, end: str) -> int:
        return sum(1 for _ in self.db.scan(start=start, end=end))

    def finish_writes(self) -> None:
        self.db.flush()

    def disk_bytes(self) -> int:
        total = 0
        for root, _dirs, files in os.walk(self.path):
            for name in files:
                total += os.path.getsize(os.path.join(root, name))
        return total

    def close(self) -> None:
        close = getattr(self.db, "close", None)
        if callable(close):
            close()


class SqliteAdapter:
    def __init__(self, path: str, sync: bool):
        self.path = path
        self.conn = sqlite3.connect(path)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute(
            "PRAGMA synchronous=FULL" if sync else "PRAGMA synchronous=OFF"
        )
        self.conn.execute(
            "CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v BLOB)"
        )
        self.conn.commit()
        self._pending = 0
        self._in_txn = False

    def put(self, key: str, value: bytes) -> None:
        if not self._in_txn:
            self.conn.execute("BEGIN")
            self._in_txn = True
        self.conn.execute(
            "INSERT OR REPLACE INTO kv (k, v) VALUES (?, ?)", (key, value)
        )
        self._pending += 1
        if self._pending >= SQLITE_BATCH:
            self.conn.execute("COMMIT")
            self._in_txn = False
            self._pending = 0

    def get(self, key: str):
        row = self.conn.execute(
            "SELECT v FROM kv WHERE k = ?", (key,)
        ).fetchone()
        return None if row is None else row[0]

    def scan_count(self, start: str, end: str) -> int:
        return sum(
            1
            for _ in self.conn.execute(
                "SELECT k, v FROM kv WHERE k >= ? AND k < ? ORDER BY k",
                (start, end),
            )
        )

    def finish_writes(self) -> None:
        if self._in_txn:
            self.conn.execute("COMMIT")
            self._in_txn = False
            self._pending = 0

    def disk_bytes(self) -> int:
        self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        total = 0
        for suffix in ("", "-wal", "-shm"):
            candidate = self.path + suffix
            if os.path.exists(candidate):
                total += os.path.getsize(candidate)
        return total

    def close(self) -> None:
        self.conn.close()


# --------------------------------------------------------------------------
# Workloads
# --------------------------------------------------------------------------

def _timed(ops: int, fn, sample_latency: bool = False):
    """Run fn() once; return (ops_per_sec, p50_ms, p95_ms).

    When sample_latency is set, fn must return a list of per-op latencies
    in milliseconds; otherwise latencies are reported as None.
    """
    start = time.perf_counter()
    latencies = fn()
    elapsed = time.perf_counter() - start
    ops_s = ops / elapsed if elapsed > 0 else float("inf")
    if sample_latency and latencies:
        return ops_s, percentile(latencies, 50), percentile(latencies, 95)
    return ops_s, None, None


def run_workloads(adapter, records: int, value_size: int, seed: int):
    """Run all five workloads against one adapter.

    Returns a list of {name, ops_s, p50_ms, p95_ms} in workload order.
    The same seeded key sequences are used for every engine.
    """
    rng = random.Random(seed)
    overwrite_idx = [rng.randrange(records) for _ in range(records)]
    hit_idx = [rng.randrange(records) for _ in range(records)]
    miss_idx = [rng.randrange(records) for _ in range(records)]
    results = []

    def sequential_write():
        for i in range(records):
            adapter.put(make_key(i), make_value(i, value_size, version=0))
        adapter.finish_writes()

    results.append(("sequential-write", *_timed(records, sequential_write)))

    def random_overwrite():
        for i in overwrite_idx:
            adapter.put(make_key(i), make_value(i, value_size, version=1))
        adapter.finish_writes()

    results.append(("random-overwrite", *_timed(records, random_overwrite)))

    def point_read(keys):
        def run():
            latencies = []
            for key in keys:
                t0 = time.perf_counter()
                adapter.get(key)
                latencies.append((time.perf_counter() - t0) * 1000.0)
            return latencies

        return run

    hit_keys = [make_key(i) for i in hit_idx]
    results.append(
        ("point-read-hit",
         *_timed(records, point_read(hit_keys), sample_latency=True))
    )

    miss_keys = [make_miss_key(i) for i in miss_idx]
    results.append(
        ("point-read-miss",
         *_timed(records, point_read(miss_keys), sample_latency=True))
    )

    window = max(1, records // 10)
    repeats = max(1, records // window)
    scanned = [0]

    def range_scan():
        total = 0
        for r in range(repeats):
            lo = (r * window) % records
            hi = min(records, lo + window)
            total += adapter.scan_count(make_key(lo), make_key(hi))
        scanned[0] = total

    ops_s, _, _ = _timed(1, range_scan)
    # ops/sec counts records scanned, so rescale from the unit timing.
    results.append(("range-scan", ops_s * scanned[0], None, None))

    return [
        {"name": name, "ops_s": ops_s, "p50_ms": p50, "p95_ms": p95}
        for name, ops_s, p50, p95 in results
    ]


def run_benchmark(records: int = DEFAULT_RECORDS,
                  value_size: int = DEFAULT_VALUE_SIZE,
                  sync: bool = False,
                  seed: int = DEFAULT_SEED,
                  flux_factory=None,
                  workdir: str | None = None) -> dict:
    """Run FluxDB and SQLite through the workloads; return results dict.

    ``flux_factory`` injects an alternative FluxDB constructor (tests use
    a fake engine); by default the real ``fluxdb.FluxDB`` is used and a
    RuntimeError is raised if the engine has not landed.
    """
    if records < 1:
        raise ValueError("records must be >= 1")
    if value_size < 0:
        raise ValueError("value_size must be >= 0")

    own_dir = workdir is None
    root = workdir or tempfile.mkdtemp(prefix="fluxdb-bench-")
    flux = sqlite = None
    try:
        flux = FluxAdapter(os.path.join(root, "fluxdb"), sync,
                           factory=flux_factory)
        sqlite = SqliteAdapter(os.path.join(root, "sqlite.db"), sync)

        # Interleave per workload would require splitting run_workloads;
        # instead each engine runs the full sequence (FluxDB first).
        # The warm-cache caveat in the output covers the ordering effect.
        flux_runs = run_workloads(flux, records, value_size, seed)
        sqlite_runs = run_workloads(sqlite, records, value_size, seed)

        flux.finish_writes()
        flux_bytes = flux.disk_bytes()
        sqlite_bytes = sqlite.disk_bytes()
    finally:
        for adapter in (flux, sqlite):
            if adapter is not None:
                adapter.close()
        if own_dir:
            import shutil

            shutil.rmtree(root, ignore_errors=True)

    live_payload = records * (len(make_key(0)) + value_size)
    workloads = []
    for f_run, s_run in zip(flux_runs, sqlite_runs):
        assert f_run["name"] == s_run["name"]
        workloads.append({
            "name": f_run["name"],
            "fluxdb_ops_s": f_run["ops_s"],
            "sqlite_ops_s": s_run["ops_s"],
            "fluxdb_p50_ms": f_run["p50_ms"],
            "sqlite_p50_ms": s_run["p50_ms"],
            "fluxdb_p95_ms": f_run["p95_ms"],
            "sqlite_p95_ms": s_run["p95_ms"],
        })

    return {
        "generated_ms": int(time.time() * 1000),
        "records": records,
        "value_size": value_size,
        "sync": bool(sync),
        "python": platform.python_version(),
        "workloads": workloads,
        "space": {
            "fluxdb_bytes": flux_bytes,
            "sqlite_bytes": sqlite_bytes,
            "live_payload_bytes": live_payload,
            "fluxdb_amp": flux_bytes / live_payload if live_payload else 0.0,
            "sqlite_amp": sqlite_bytes / live_payload if live_payload else 0.0,
        },
        "caveats": list(CAVEATS),
    }


def _fmt(value, spec=".0f"):
    return "—" if value is None else format(value, spec)


def format_markdown(results: dict) -> str:
    lines = [
        f"FluxDB vs SQLite — {results['records']} records, "
        f"{results['value_size']}-byte values, "
        f"sync={'on' if results['sync'] else 'off'}, "
        f"Python {results['python']}",
        "",
        "| Workload | FluxDB ops/s | SQLite ops/s | FluxDB p50 ms | "
        "SQLite p50 ms | FluxDB p95 ms | SQLite p95 ms |",
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    for w in results["workloads"]:
        lines.append(
            f"| {w['name']} | {_fmt(w['fluxdb_ops_s'])} | "
            f"{_fmt(w['sqlite_ops_s'])} | {_fmt(w['fluxdb_p50_ms'], '.3f')} | "
            f"{_fmt(w['sqlite_p50_ms'], '.3f')} | "
            f"{_fmt(w['fluxdb_p95_ms'], '.3f')} | "
            f"{_fmt(w['sqlite_p95_ms'], '.3f')} |"
        )
    space = results["space"]
    lines += [
        "",
        "| Space | FluxDB | SQLite |",
        "|---|---:|---:|",
        f"| bytes on disk | {space['fluxdb_bytes']} | "
        f"{space['sqlite_bytes']} |",
        f"| live payload bytes | {space['live_payload_bytes']} | "
        f"{space['live_payload_bytes']} |",
        f"| space amplification | {space['fluxdb_amp']:.2f}x | "
        f"{space['sqlite_amp']:.2f}x |",
        "",
        "Caveats:",
    ]
    lines += [f"- {caveat}" for caveat in results["caveats"]]
    return "\n".join(lines)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        prog="bench.py",
        description="Benchmark FluxDB against sqlite3 (see module "
        "docstring for methodology and caveats).",
    )
    parser.add_argument("--records", type=int, default=DEFAULT_RECORDS,
                        help=f"records per workload (default {DEFAULT_RECORDS})")
    parser.add_argument("--value-size", type=int, default=DEFAULT_VALUE_SIZE,
                        help=f"value size in bytes (default {DEFAULT_VALUE_SIZE})")
    sync_group = parser.add_mutually_exclusive_group()
    sync_group.add_argument("--sync", dest="sync", action="store_true",
                            help="fsync on the write path (FluxDB per put; "
                            "SQLite synchronous=FULL per commit)")
    sync_group.add_argument("--no-sync", dest="sync", action="store_false",
                            help="no fsync on the write path (default)")
    parser.set_defaults(sync=False)
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED,
                        help=f"deterministic seed (default {DEFAULT_SEED})")
    parser.add_argument("--out", default=None, metavar="PATH",
                        help="also write results JSON to PATH")
    args = parser.parse_args(argv)

    try:
        results = run_benchmark(records=args.records,
                                value_size=args.value_size,
                                sync=args.sync,
                                seed=args.seed)
    except RuntimeError as exc:
        print(f"bench: error: {exc}", file=sys.stderr)
        return 1

    print(format_markdown(results))
    if args.out:
        with open(args.out, "w", encoding="utf-8") as fh:
            json.dump(results, fh, indent=2)
            fh.write("\n")
        print(f"\nwrote {args.out}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())

# FluxDB

**A log-structured storage engine with time-decayed ("flux") compaction
and a learned index per segment.** Crazy Concepts *"Future Stack"* — a
production-style design as a small, honest, working example: what if
compaction knew which data is hot, and the index learned the key
distribution instead of storing a tree?

![Visualiser: hot-key workload](docs/screenshots/visualiser-hot-key.png)

**Live visualiser:** https://geltraxgt.github.io/fluxdb/ — watch writes
land in the active log, segments seal, temperatures decay, and flux
compaction merge hot overlapping segments. (The page simulates the
policy faithfully; the real engine is the Python package.)

![Visualiser animation](docs/screenshots/visualiser.gif)

## The two ideas

1. **Flux compaction.** Every sealed segment has a temperature
   `exp(-age/τ) + min(heat, 1)`: it cools as it ages and warms when
   reads probe it. Compaction scores adjacent segment pairs by
   `overlap_ratio × mean(temperature)` and merges only when the score
   clears 0.25 — hot, overlapping segments (where stale versions hurt
   reads) merge early; cold, disjoint archive segments are left alone
   instead of being rewritten on a fixed schedule. The bet: bounded
   space amplification on cold data in exchange for much less write
   amplification than leveled compaction.
2. **Learned index.** Each segment stores a piecewise-linear model
   mapping key coordinate → file offset with a *guaranteed* error bound
   (≤16 records by default). Point reads predict an offset, then
   bounded-scan. Bloom filters (10 bits/key, k=7, ~0.8% false
   positives) gate segment probes so misses skip most segments.
   Correctness never depends on the model — worst case, it scans more.

Plus the production basics, done properly at toy scale: CRC-framed
append-only WAL with torn-tail truncation, atomic manifest replacement,
immutable sorted segments, tombstones with safe-drop rules, crash
recovery tested by simulated torn/garbage/chopped writes.

Full design: **[SPEC.md](SPEC.md)** (RFC-style: file-format diagrams,
durability guarantees, failure modes, compaction policy, bloom math).
Binding build contract: [CONTRACT.md](CONTRACT.md).

## Quickstart

```python
from fluxdb import FluxDB

with FluxDB("mydb") as db:          # sync=True by default: fsync per put
    db.put("user:1", "Ada")
    db.put(b"user:2", b"Grace")
    print(db.get("user:1"))         # b'Ada'
    db.delete("user:2")
    db.flush()                      # seal memtable into a sorted segment
    print(db.compact())             # flux policy decides; report dict
    for k, v in db.scan("user:", "user;"):
        print(k, v)
    print(db.stats()["segments"])   # temperatures, heat, index pieces...
```

CLI:

```bash
bin/fluxdb put  --db mydb user:1 Ada
bin/fluxdb get  --db mydb user:1
bin/fluxdb scan --db mydb
bin/fluxdb stats --db mydb
bin/fluxdb compact --db mydb
```

## Benchmark vs SQLite

`python3 benchmark/bench.py` (10,000 records, 100-byte values, sync off,
Python 3.12, single run on a contended VM — indicative, rerun locally;
raw data in [benchmark/results.json](benchmark/results.json)):

| Workload | FluxDB ops/s | SQLite ops/s | FluxDB p50 ms | SQLite p50 ms | FluxDB p95 ms | SQLite p95 ms |
|---|---:|---:|---:|---:|---:|---:|
| sequential-write | 12,401 | 133,157 | — | — | — | — |
| random-overwrite | 12,620 | 18,003 | — | — | — | — |
| point-read-hit | 7,479 | 16,927 | 0.072 | 0.012 | 0.150 | 0.022 |
| point-read-miss | 4,503 | 19,152 | 0.055 | 0.008 | 0.118 | 0.012 |
| range-scan | 7,012 | 316,675 | — | — | — | — |

Space after final flush/checkpoint, before compaction/VACUUM:
FluxDB 2,766,473 B (**2.47×** amplification), SQLite 2,396,160 B
(**2.14×**), live payload 1,120,000 B.

### How to read these numbers (methodology + caveats)

- **Python vs C.** FluxDB is pure stdlib Python; SQLite is decades of
  optimised C. Most of the raw gap measures the runtime, not the
  design. Normalised for that, the interesting rows are the *ratios
  between workloads*: SQLite drops 7.4× from sequential-write to
  random-overwrite (B-tree page rewrites); FluxDB is flat (append is
  append) and lands within 1.4× of SQLite on overwrites despite the
  language handicap. That is the LSM write-amplification argument,
  visible even here.
- **Where FluxDB pays:** range scans (merge across segments in Python)
  and space amplification before compaction (stale versions retained).
  Flux compaction's job is to spend merge work only where temperature
  × overlap says it pays.
- **fsync modes:** `--sync` fsyncs FluxDB's log per put; SQLite (WAL,
  `synchronous=FULL`) fsyncs per batched commit — not like-for-like
  durability points. `--no-sync` (above) fsyncs in neither.
- Warm page cache, toy scale (fits in RAM), single writer, no
  compression, values are patterned bytes. Nothing here measures
  cold-cache, gigabyte-scale, or concurrent behaviour.

## Architecture

```
put ─▶ active.log (CRC frames, fsync) ─▶ memtable ─flush─▶ seg-*.flux
                                                              │ sorted frames
get ─▶ memtable ─▶ segments newest→oldest                     │ bloom filter
                   bloom gate → learned-index predict         │ learned pieces
                   → bounded scan                             │ temperature/heat
compact ─▶ score adjacent pairs: overlap × mean(temp) ─▶ merge best ≥ 0.25
MANIFEST.json ─ atomic replace (tmp + fsync + rename + dir fsync)
```

Recovery scans the WAL and truncates at the first torn/CRC-bad frame;
acknowledged sync puts survive. Segment files unreferenced by the
manifest are ignored and cleaned up.

## Tests

```bash
python3 -m unittest discover -s tests -v   # 112 tests
```

CRUD/scan bounds, recovery after simulated crash (torn, garbage,
chopped, CRC-corrupt tails; crash after flush), compaction correctness
(newest wins, tombstone keep/drop/no-resurrection, policy selection),
bloom no-false-negatives + measured FP rate, learned-index bound and
correct reads on skewed keys, seeded random workload vs a dict model,
CLI and benchmark smoke, visualiser contract. CI: Python 3.10 + 3.12.

## Honest limits

- **Toy scale, Python speed.** ~10⁴ ops/s, not 10⁶. The design is the
  point; the implementation is a readable reference, not a contender.
- Single process, single writer, no locking, no transactions, no
  compression, no range tombstones/TTLs/merge operators.
- Learned index is one-level piecewise-linear over an 8-byte key
  coordinate; keys sharing an 8-byte prefix lean on the bounded scan.
- Flux policy merges adjacent pairs only, one merge per `compact()`
  call; temperature parameters (τ, 0.25 threshold) are principled
  guesses, not tuned on production traces.
- Footer is JSON + base64 bloom: inspectable, ~33% filter overhead.
- `close()` doesn't flush; the WAL replays on open (by design).

## What it could become

- A Rust/Go port where the benchmark stops being about the language.
- Tiered temperatures: cold segments get denser bloom + compression,
  hot segments stay uncompressed — temperature-driven physical design.
- Learned index v2: recursive model index (RMI) with per-piece
  residual correction; key-coordinate learned from the actual CDF.
- Compaction as a background governor with a write-amplification
  budget, driven by measured read heat per key range.
- Range tombstones, TTLs, snapshot reads, multi-reader MVCC.

Crazy Concepts "Future Stack" · MIT licence · GeltraxGT

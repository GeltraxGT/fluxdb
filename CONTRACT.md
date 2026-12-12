# FluxDB — Binding Contract

Crazy Concepts "Future Stack". GeltraxGT only. Python stdlib only.
This contract binds all slices; changes need coordinator approval recorded here.

## Idea in one paragraph

FluxDB is a log-structured storage engine with two twists:
1. **Time-decayed ("flux") compaction** — every sealed segment has a
   temperature that decays with age and rises with read heat. Compaction
   preferentially merges hot, overlapping segments (where stale versions
   hurt reads) and leaves cold segments alone longer, trading a bounded
   amount of space amplification for less write amplification on cold data.
2. **Learned index per segment** — a piecewise-linear model maps key
   position to file offset with a guaranteed error bound; point reads
   predict an offset, then bounded-scan within the error window.
   Bloom filters gate segment probes so misses stay cheap.

Honest scale: production-style design, toy-scale Python implementation.

## Public API (Slice A owns)

```python
from fluxdb import FluxDB

db = FluxDB(path, *, sync=True, flush_records=1000, flush_bytes=1<<20,
            bloom_bits_per_key=10, decay_tau_s=3600.0)
db.put(key, value)          # key/value: str | bytes; stored as bytes
db.get(key) -> bytes | None
db.delete(key)              # tombstone
db.scan(start=None, end=None) -> Iterator[tuple[bytes, bytes]]
                            # [start, end), sorted, newest version wins,
                            # tombstones suppressed
db.flush()                  # seal memtable into a sorted segment
db.compact(force=False) -> dict   # flux compaction; returns report
db.stats() -> dict          # see below
db.close()                  # context manager supported
```

`stats()` keys (all JSON-serialisable): `path`, `segments` (list of
`{id, records, bytes, min_key, max_key, created_ms, temperature, heat,
bloom_bits, index_pieces}`; keys hex-encoded), `segment_count`,
`memtable_records`, `live_records_estimate`, `total_bytes_on_disk`,
`puts`, `gets`, `deletes`, `scans`, `bloom_probes`, `bloom_skips`,
`compactions`, `bytes_compacted`.

## On-disk format (binding; SPEC.md documents it)

Directory layout:

```
<path>/
  MANIFEST.json        # atomic replace: write tmp, fsync, rename, fsync dir
  active.log           # append-only WAL / active segment (unsorted frames)
  seg-000001.flux      # sealed, sorted, immutable segments
  seg-000002.flux
```

### Frame (active.log and segment data section)

All integers little-endian.

```
offset size field
0      4    payload_len  (bytes after this header, excluding crc)
4      4    crc32        (zlib.crc32 of payload)
8      ..   payload:
            1    type: 1=put, 2=delete
            8    timestamp_ms (u64)
            2    key_len (u16)
            4    value_len (u32; 0 for delete)
            ..   key bytes, then value bytes
```

Recovery: scan frames sequentially; first short/CRC-bad frame is a torn
tail — truncate the file there, keep everything before it. Never raise
on a torn tail; raise on a corrupt manifest or sealed segment header.

### Sealed segment file

```
header:  magic b"FLUXSEG1" (8) | segment_id u64 | created_ms u64 |
         record_count u64 | data_len u64
data:    frames sorted by key ascending; one frame per key (newest wins
         at seal time; tombstones kept unless dropping is safe, below)
footer:  JSON bytes, then footer_len u32, then magic b"FLUXEND1" (8)
footer JSON: {id, created_ms, records, min_key(hex), max_key(hex),
  bloom: {bits, hashes, data_b64}, learned: [{first_key(hex), last_key(hex),
  slope, intercept, max_error_records}], offsets_sample: [...]}
```

Learned index: piecewise-linear over (key_rank -> frame offset). Keys are
mapped to a numeric coordinate via their first 8 bytes big-endian padded
(`coord(key)`); pieces split so prediction error <= `max_error_records`
records. Point read: predict offset, seek to the frame at/before
`predicted - error_window`, scan forward until key found or passed.
Correctness must not depend on model quality: worst case scans more.

Bloom filter: double hashing from sha256(key) halves; `hashes` chosen
from bits-per-key (`k = round(bpk * ln2)`, clamped 1..16). No false
negatives ever; false positives allowed and measured in tests.

### Manifest

```json
{"version": 1, "next_segment_id": 3,
 "segments": [{"id": 1, "file": "seg-000001.flux", "created_ms": ...,
               "heat": 0.0}],
 "created_ms": ...}
```

Heat persists in the manifest (updated on flush/compact/close, not per read).

## Semantics & durability

- `put` appends frame to `active.log` (+fsync iff `sync=True`), then
  updates memtable. Acknowledged-with-sync puts survive process crash
  (simulated by torn-tail truncation in tests).
- `flush()` writes sorted segment, fsyncs it, updates manifest
  atomically, then truncates `active.log`. Crash between steps must
  recover to a consistent state (segment in manifest wins; replaying
  already-flushed frames is idempotent because newest-wins by order —
  implementation must order replay vs segments correctly and test it).
- `delete` writes a tombstone frame. Tombstones may be dropped during
  compaction only when the merge includes every segment that could hold
  an older version of the key (i.e. merging all segments, or the merged
  set is the oldest suffix). Otherwise keep them.
- `compact(force=False)`: flux policy. Temperature of a segment:
  `temp = exp(-age_s / decay_tau_s) + min(heat, 1.0)`. Candidate merge
  sets are adjacent (by age) segment pairs/groups; score =
  `overlap_ratio * mean(temp)` where overlap_ratio is the fraction of
  the smaller segment's key range overlapped by the other. Merge the
  best set if score >= 0.25 or `force=True` (force merges all).
  Report dict: `{merged_ids, new_segment_id, records_in, records_out,
  bytes_in, bytes_out, dropped_tombstones, reason}`.
  The policy function must be pure/testable given segment metadata + now.
- Reads check memtable, then segments newest-to-oldest, bloom-gated.
  A get that probes a segment increments its heat (in memory).
- Single process, single writer. No locking beyond a best-effort
  advisory file lock if trivial; document the limit either way.

## Slice ownership

- **A (engine):** `fluxdb/engine.py`, `fluxdb/bloom.py`,
  `fluxdb/learned.py`, `fluxdb/__init__.py` exports,
  `tests/test_engine.py`, `tests/test_bloom.py`, `tests/test_recovery.py`,
  `tests/test_compaction.py`.
- **B (visualiser):** `web/index.html`, `web/flux.css`, `web/flux.js`,
  `tests/test_web_contract.py`. Vanilla JS, no external resources.
  Animated segment/compaction visualiser: writes land in active log,
  flush seals segments, temperature colours decay, flux compaction
  merges hot overlapping segments, point-read probe shows bloom skip +
  learned-index prediction. Controls: play/pause/step/speed, workload
  presets (uniform, hot-key, cold-archive). Loading state first, never
  blank; keyboard accessible; `prefers-reduced-motion` respected;
  honest label "simulation of the engine's policy — real engine is the
  Python package". If `../benchmark/results.json` is fetchable, show the
  benchmark chart from it; otherwise show a clearly labelled placeholder.
- **C (spec/bench/CLI):** `SPEC.md` (RFC-style: abstract, terminology,
  file-format diagrams, durability guarantees, compaction policy,
  learned index, bloom sizing, failure modes, future work),
  `benchmark/bench.py`, `fluxdb/cli.py`, `bin/fluxdb`,
  `tests/test_cli.py`, `tests/test_bench_smoke.py`.
  CLI: `fluxdb put|get|del|scan|stats|compact --db PATH ...`,
  exit codes 0 ok / 2 not-found-or-usage / 1 error.
  Bench vs sqlite3 (stdlib): workloads sequential-write, random-overwrite,
  point-read-hit, point-read-miss, range-scan; metrics ops/sec, p50/p95
  read latency, bytes on disk / space amplification; JSON + markdown
  table output; methodology + caveats in output (Python vs C, fsync
  modes for both, page cache warm). Bench must run in <60s at default size.

## Verification bar

- unittest, Python 3.10 + 3.12 CI green before any merge.
- Tests must cover: CRUD + overwrite + delete + scan ordering/bounds;
  recovery after simulated crash (torn tail, garbage tail, crash after
  flush); compaction correctness (newest wins, tombstone rules, flux
  policy selection); bloom no-false-negatives + measured FP rate within
  a stated bound; learned-index prediction correctness (reads correct
  regardless of model).
- Integration: real benchmark run committed as `benchmark/results.json`
  + table in README; screenshots/GIF of visualiser; README with design,
  quickstart, benchmark + caveats, honest limits, "What it could become",
  Crazy Concepts "Future Stack" framing. Pages live 200.
- No backdating, no farming: real PRs/issues around real slices only.

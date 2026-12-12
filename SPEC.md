# FluxDB Specification

```
Crazy Concepts "Future Stack"          FluxDB Working Group
Request for Comments: FLUX-0001        Category: Experimental
                                       Status: Implemented (toy scale)
```

## Abstract

FluxDB is a log-structured merge-tree (LSM) key-value storage engine
written in pure Python (standard library only), built around two ideas:

1. **Time-decayed ("flux") compaction.** Every sealed segment carries a
   *temperature* that decays exponentially with age and rises with read
   heat. Compaction preferentially merges hot, key-range-overlapping
   segments — where stale versions hurt reads — and leaves cold segments
   alone longer, trading a bounded amount of space amplification for
   less write amplification on cold data.
2. **A learned index per segment.** A piecewise-linear model maps a
   key's numeric coordinate to a file offset with a guaranteed error
   bound. A point read predicts an offset, then scans a bounded window.
   Bloom filters gate segment probes so that misses stay cheap.

This document specifies the on-disk format, the durability guarantees,
the compaction policy, the learned index, bloom-filter sizing, the read
and write paths, complexity, failure modes, and honest limits. It is
the prose companion to `CONTRACT.md`, which is binding where the two
disagree.

Honest scale statement: this is a production-*style* design with a
toy-scale Python implementation. It exists to make the design
inspectable end to end, not to compete with LevelDB, RocksDB, or
SQLite on speed. See §11 (Honest Limits) and `benchmark/bench.py` for
measured numbers and their caveats.

## 1. Terminology

The key words **MUST**, **MUST NOT**, **SHOULD**, and **MAY** are to be
interpreted as in RFC 2119.

- **Record** — one key/value pair, or a **tombstone** marking a key
  deleted. Keys and values are byte strings; the API accepts `str`
  (encoded UTF-8) or `bytes`.
- **Frame** — the on-disk encoding of one record (§4.1). The same frame
  format is used in the active log and inside sealed segments.
- **Memtable** — the in-memory map of the most recent writes, not yet
  sealed into a segment.
- **Active log** (`active.log`) — the append-only write-ahead log (WAL)
  holding frames for everything currently in the memtable, in arrival
  order. It is both the durability mechanism and, conceptually, the
  youngest segment.
- **Segment** (`seg-NNNNNN.flux`) — an immutable, key-sorted file
  produced by sealing (flushing) the memtable or by compaction. A
  segment holds at most one frame per key: the newest version known at
  seal time.
- **Manifest** (`MANIFEST.json`) — the atomically-replaced JSON file
  naming the live segments and their persisted heat.
- **Heat** — a per-segment counter incremented (in memory) when a point
  read probes that segment; persisted in the manifest on flush,
  compaction, and close — never per read.
- **Temperature** — the compaction-policy value derived from a
  segment's age and heat (§6.1).
- **Flux compaction** — the temperature- and overlap-scored merge
  policy of §6.
- **Learned index** — the per-segment piecewise-linear model of §7.
- **Bloom filter** — the per-segment probabilistic membership test of
  §8. It has no false negatives; false positives are allowed.
- **Torn tail** — a partially written final frame in `active.log`,
  caused by a crash mid-append. Recovery truncates it (§5.2).
- **Write / read / space amplification** — the ratio of bytes (or
  probes) actually spent to the logical minimum, for writes, reads,
  and stored space respectively. The three trade against each other;
  §6.4 discusses where FluxDB sits.

## 2. Architecture Overview

```
                        put / delete
                             |
                             v
                    +-------------------+
                    |     memtable      |  (in memory, newest wins)
                    +---------+---------+
                              |  append frame first
                              v
                    +-------------------+
                    |    active.log     |  WAL, unsorted frames
                    +---------+---------+
                              |  flush() / size threshold
                              v
        +--------------+  +--------------+  +--------------+
        | seg-000003   |  | seg-000002   |  | seg-000001   |
        | (newest)     |  |              |  | (oldest)     |
        | bloom+learned|  | bloom+learned|  | bloom+learned|
        +--------------+  +--------------+  +--------------+
                              ^
                              |  flux compaction merges
                              |  hot overlapping neighbours
                    +-------------------+
                    |   MANIFEST.json   |  live segments + heat
                    +-------------------+
```

Writes are sequential appends; reads consult the memtable first, then
segments newest-to-oldest, skipping segments whose bloom filter says
"absent" and using the learned index to land near the key inside a
segment that may contain it. Overwrites and deletes never modify a
sealed segment: they append a newer frame, and the stale version is
reclaimed later by compaction. This is the classic LSM bargain
[O'Neil et al. 1996; LevelDB; RocksDB], with the compaction scheduler
and the in-segment index replaced by the two FluxDB ideas.

Single process, single writer. There is no inter-process locking
beyond, at most, a best-effort advisory file lock; opening the same
database directory from two processes concurrently is unsupported
(§11).

## 3. Public API

```python
from fluxdb import FluxDB

db = FluxDB(path, *, sync=True, flush_records=1000, flush_bytes=1 << 20,
            bloom_bits_per_key=10, decay_tau_s=3600.0)
db.put(key, value)        # key/value: str | bytes; stored as bytes
db.get(key) -> bytes | None
db.delete(key)            # writes a tombstone
db.scan(start=None, end=None) -> Iterator[tuple[bytes, bytes]]
                          # [start, end), sorted, newest version wins,
                          # tombstones suppressed
db.flush()                # seal memtable into a sorted segment
db.compact(force=False) -> dict   # flux compaction; returns a report
db.stats() -> dict
db.close()                # context-manager protocol supported
```

Constructor parameters:

| Parameter | Default | Meaning |
|---|---|---|
| `sync` | `True` | fsync `active.log` on every put/delete before acknowledging |
| `flush_records` | `1000` | auto-flush when the memtable reaches this many records |
| `flush_bytes` | `1 << 20` | auto-flush when buffered frame bytes reach this |
| `bloom_bits_per_key` | `10` | bloom sizing (§8) |
| `decay_tau_s` | `3600.0` | temperature decay time constant, seconds (§6.1) |

`compact()` returns a report dict:
`{merged_ids, new_segment_id, records_in, records_out, bytes_in,
bytes_out, dropped_tombstones, reason}`.

`stats()` returns a JSON-serialisable dict with keys `path`,
`segments` (a list of `{id, records, bytes, min_key, max_key,
created_ms, temperature, heat, bloom_bits, index_pieces}`, keys
hex-encoded), `segment_count`, `memtable_records`,
`live_records_estimate`, `total_bytes_on_disk`, `puts`, `gets`,
`deletes`, `scans`, `bloom_probes`, `bloom_skips`, `compactions`, and
`bytes_compacted`.

The command-line interface (`fluxdb/cli.py`, `bin/fluxdb`) exposes
`put|get|del|scan|stats|compact --db PATH` with exit codes 0 (ok),
2 (not found / usage error), 1 (error).

## 4. On-Disk Format

A database is a directory:

```
<path>/
  MANIFEST.json        # atomic replace: write tmp, fsync, rename, fsync dir
  active.log           # append-only WAL / active segment (unsorted frames)
  seg-000001.flux      # sealed, sorted, immutable segments
  seg-000002.flux
```

All integers are little-endian unless stated otherwise. The single
exception is the learned-index key coordinate, which is big-endian by
design (§7.1).

### 4.1 Frame

One record, used verbatim in `active.log` and in a segment's data
section:

```
 offset  size  field
 ------  ----  ------------------------------------------------
  0       4    payload_len   bytes after this header, excl. crc
  4       4    crc32         zlib.crc32 of the payload
  8       ..   payload:
                 1    type          1 = put, 2 = delete (tombstone)
                 8    timestamp_ms  u64, wall-clock write time
                 2    key_len       u16
                 4    value_len     u32; 0 for delete
                 ..   key bytes, then value bytes
 ------  ----  ------------------------------------------------
 total frame size = 8 + 15 + key_len + value_len
```

Consequences: keys are at most 65,535 bytes; values at most
2^32 − 1 bytes (in practice, memory-bound long before that). The CRC
covers the whole payload, so a torn or corrupted frame is detectable
without trusting any length field inside it; `payload_len` itself is
only trusted far enough to attempt the read, and a short read is
treated as a torn tail (§5.2).

### 4.2 Sealed segment

```
 +-------------------+-------------------------------------------+
 | header (40 bytes) | magic b"FLUXSEG1"      (8 bytes)          |
 |                   | segment_id             u64                |
 |                   | created_ms             u64                |
 |                   | record_count           u64                |
 |                   | data_len               u64                |
 +-------------------+-------------------------------------------+
 | data              | frames (§4.1), sorted by key ascending,   |
 | (data_len bytes)  | one frame per key (newest wins at seal    |
 |                   | time; tombstones per §6.3)                |
 +-------------------+-------------------------------------------+
 | footer JSON       | UTF-8 JSON, schema below                  |
 +-------------------+-------------------------------------------+
 | footer_len        | u32, length of the footer JSON            |
 +-------------------+-------------------------------------------+
 | magic             | b"FLUXEND1" (8 bytes)                     |
 +-------------------+-------------------------------------------+
```

Footer JSON:

```json
{
  "id": 1,
  "created_ms": 1735689600000,
  "records": 1000,
  "min_key": "6b65792d3030303030303030",
  "max_key": "6b65792d3030303030393939",
  "bloom":   {"bits": 10000, "hashes": 7, "data_b64": "..."},
  "learned": [{"first_key": "<hex>", "last_key": "<hex>",
               "slope": 0.0, "intercept": 0.0,
               "max_error_records": 16}],
  "offsets_sample": [0, 4096, 8192],
  "sample_stride": 16,
  "tombstones": 0
}
```

`min_key`/`max_key` bound the segment's key range (used by scans and
by the overlap computation in §6.2). `bloom` is §8; `learned` is §7;
`offsets_sample` (every `sample_stride` records; `tombstones` counts
delete frames in the segment) is a sparse list of frame offsets that lets a reader
land on a frame boundary near a predicted offset without scanning from
the start of the data section. The footer is JSON (and the bloom data
base64 inside it) deliberately: at toy scale, inspectability beats the
~33% size overhead on the filter, and `stats()` can surface the same
numbers without a second format.

A sealed segment is immutable. It is written to a temporary name,
fsynced, renamed into place, and only then referenced by the manifest
(§5.3). A segment file not referenced by the manifest is garbage from
an interrupted flush/compaction and MUST be ignored (and MAY be
deleted) on open.

### 4.3 Manifest

```json
{"version": 1,
 "next_segment_id": 3,
 "segments": [{"id": 1, "file": "seg-000001.flux",
               "created_ms": 1735689600000, "heat": 0.0},
              {"id": 2, "file": "seg-000002.flux",
               "created_ms": 1735689601000, "heat": 12.0}],
 "created_ms": 1735689600000}
```

Segments are listed oldest-first; read order is the reverse. The
manifest is replaced atomically: write `MANIFEST.json.tmp`, fsync it,
`rename(2)` over `MANIFEST.json`, then fsync the directory. A reader
therefore sees either the whole old manifest or the whole new one,
never a torn mixture (on filesystems honouring rename atomicity).
Heat is persisted here, updated on flush/compaction/close — updating
it per read would turn every read into a manifest rewrite.

## 5. Durability and Recovery

### 5.1 Guarantees

- With `sync=True`, a `put`/`delete` that has returned survives a
  process crash (and, subject to the storage stack honouring fsync, an
  OS crash / power loss): the frame is appended to `active.log` and
  fsynced *before* the memtable is updated and before the call
  returns.
- With `sync=False`, acknowledged writes survive a clean `close()`
  but MAY be lost on crash; whatever prefix of the log reached disk is
  recovered, in order.
- A completed `flush()` or `compact()` is atomic with respect to
  crashes: after recovery the database reflects either the state
  before or the state after, never a mixture (§5.3).
- Deletes are as durable as puts: a tombstone is a frame like any
  other.

### 5.2 Torn tail

Recovery scans `active.log` frame by frame. The first frame that is
short (file ends inside the header or payload) or whose CRC does not
match is a **torn tail**: the file is truncated at that frame's start
offset and everything before it is replayed into the memtable.
Recovery MUST NOT raise on a torn tail — it is the expected signature
of a crash mid-append, and with `sync=True` it can only contain
writes that were never acknowledged. Conversely, recovery MUST raise
on a corrupt manifest (unparseable JSON, unknown version) or a corrupt
sealed-segment header/footer (bad magic, truncated file): those are
immutable, fsynced structures, so damage there means real corruption,
and silently dropping a segment would silently lose acknowledged data.

### 5.3 Crash windows during flush and compaction

`flush()` performs, in order: (1) write the segment file under a
temporary name; (2) fsync it; (3) rename it to `seg-NNNNNN.flux`;
(4) atomically replace the manifest to include it; (5) truncate
`active.log`. Crash analysis:

| Crash point | Recovered state |
|---|---|
| Before (4) | Segment unreferenced → ignored; `active.log` intact → replayed. No loss, no duplication. |
| After (4), before (5) | Segment live *and* its frames still in `active.log`. Replay must be idempotent: replayed frames are the same versions already sealed, and newest-wins ordering (memtable above segments, §9.2) makes re-applying them a no-op semantically. |
| After (5) | Normal state. |

Compaction is analogous: write the merged segment, fsync, rename,
atomically swap the manifest to reference the merged segment instead
of its inputs, then delete the input files. A crash before the swap
leaves the inputs live and the merged file orphaned; a crash after
leaves the merged segment live and the inputs orphaned. Either way
exactly one generation is referenced.

### 5.4 Failure-mode summary

| Failure | Behaviour |
|---|---|
| Crash mid-append (torn tail) | Truncate at first bad frame; keep the acknowledged prefix. Never raises. |
| Garbage appended to `active.log` | Same as torn tail (CRC/length check fails at the garbage). |
| Crash during flush/compaction | §5.3: old or new generation, never a mixture. |
| Corrupt `MANIFEST.json` | Raise on open. Data files are untouched; manual repair is possible because the format is JSON. |
| Corrupt sealed segment (bad magic/footer) | Raise on open. No silent segment dropping. |
| Bit-rot inside a sealed segment's data | Detected per-frame by CRC when that frame is read; the read raises rather than returning wrong bytes. (No scrubbing/repair in v1.) |
| Disk full during append/flush | The operation raises; previously acknowledged data is unaffected. A partial frame becomes a torn tail on next open. |
| Two processes open one directory | Unsupported; undefined behaviour (§11). |

## 6. Flux Compaction

Compaction merges a set of adjacent segments into one, keeping the
newest version of each key and dropping tombstones where safe (§6.3).
The question the policy answers is *which* segments, and *when* — the
place where LSM designs differ most (size-tiered vs leveled vs
tiered+leveled hybrids in LevelDB/RocksDB). FluxDB's answer is
temperature-driven.

### 6.1 Temperature

Each segment has a temperature, recomputed on demand from its age and
persisted heat:

```
age_s = (now_ms - created_ms) / 1000
temp  = exp(-age_s / decay_tau_s) + min(heat, 1.0)
```

With the default `decay_tau_s = 3600`, a fresh segment starts at
temperature 1.0, decays to ~0.37 after one hour and ~0.05 after three,
unless reads keep it warm: heat contributes up to +1.0, so a heavily
probed old segment can be as hot as a fresh one. Temperature is thus
in [0, 2]. The intuition: fresh segments overlap each other heavily
(recent overwrites live there) and are read most; old, unread segments
are mostly stable, disjoint history that compaction would rewrite for
little benefit.

### 6.2 Scoring and selection

Candidate merge sets are groups of segments adjacent in age order
(adjacency keeps the newest-wins reasoning and the tombstone rule of
§6.3 simple, and mirrors how tiered compaction picks neighbours).
Each candidate is scored:

```
overlap_ratio = fraction of the smaller segment's key range
                overlapped by the other segment(s) in the set
score         = overlap_ratio * mean(temperature of the set)
```

`compact(force=False)` merges the highest-scoring candidate iff
`score >= 0.25`; otherwise it does nothing and reports why.
`compact(force=True)` merges all segments regardless of score. The
policy function is pure — a function of segment metadata and `now` —
so selection is unit-testable without touching disk.

Worked intuition: two fresh, fully-overlapping segments score
≈ 1.0 × 1.0 = 1.0 → merge. Two hour-old, fully-overlapping, unread
segments score ≈ 0.37 → merge. Two three-hour-old unread segments
score ≈ 0.05 → left alone, even if they overlap; their stale versions
cost space but no read pain, because nobody reads them. If reads heat
one of them up (heat ≥ 1), the mean temperature rises above 0.5 and
the pair becomes a merge candidate again.

### 6.3 Tombstone rules

A tombstone may be dropped during a merge **only** when the merge
includes every segment that could hold an older version of the key —
i.e. the merge covers all segments, or the merged set is the oldest
suffix of the segment list. Otherwise the tombstone MUST be kept:
dropping it while an older segment still holds the put would resurrect
the deleted key. The same rule governs flush: a tombstone sealed from
the memtable is kept unless no older segment exists.

### 6.4 Amplification trade-offs

- **Write amplification** is kept low on cold data: cold segments are
  rewritten rarely, unlike leveled compaction where every level
  crossing rewrites records. Hot data is rewritten more, but that is
  where reclamation pays.
- **Space amplification** is the price: stale versions in cold,
  overlapping segments persist until temperature or `force` merges
  them. It is bounded in practice by the score threshold — fully
  overlapping segments merge while still warm — but a workload that
  overwrites once and then goes cold can hold ~2× live data
  indefinitely. `stats()` exposes `total_bytes_on_disk` vs
  `live_records_estimate` so this is observable, and the benchmark
  reports space amplification explicitly.
- **Read amplification** is bounded by segment count, mitigated by
  bloom gating (§8): a miss typically probes zero segments' data, a
  hit probes segments newest-first until found. Compaction of hot
  overlapping segments is precisely what keeps the hot read path short.

## 7. Learned Index

Each sealed segment carries a piecewise-linear model predicting a
key's frame offset, in the spirit of learned indexes [Kraska et al.,
SIGMOD 2018]: a sorted array's index *is* a CDF, and a model of the CDF
can replace a tree search — provided correctness never depends on the
model. In FluxDB it never does (§7.3).

### 7.1 Key coordinate

Keys are byte strings of arbitrary length; the model needs a number.
The coordinate of a key is its first 8 bytes interpreted big-endian,
zero-padded on the right:

```
coord(key) = int.from_bytes(key[:8].ljust(8, b"\x00"), "big")
```

Big-endian makes `coord` order-preserving for keys that differ within
their first 8 bytes, which covers the common cases (prefixed IDs,
timestamps, short strings). Keys sharing an 8-byte prefix map to the
same coordinate; the model then cannot distinguish them and the error
bound (§7.2) absorbs the difference by splitting pieces / widening the
scan window. Correctness is unaffected.

### 7.2 Pieces and error bound

At seal time the segment's records are known exactly: record *i* has
coordinate `coord(key_i)` and frame offset `off_i`. The builder fits
piecewise-linear segments ("pieces") over the (coordinate → offset)
points, splitting greedily so that within every piece the prediction
error, expressed in records, is at most `max_error_records`:

```
predicted_offset ≈ intercept + slope * (coord(key) - coord(first_key))
                                                        (per piece)
|predicted_rank - actual_rank| <= max_error_records   (guaranteed)
```

Each piece is stored in the footer as
`{first_key, last_key, slope, intercept, max_error_records}` (keys
hex-encoded), so a reader selects the piece whose key range contains
the probe key. Uniformly distributed keys need very few pieces (the
CDF is nearly a straight line); clustered keys need more, and the
piece count in `stats()` (`index_pieces`) makes model quality
observable. This is a one-level, error-bounded piecewise model — the
simplest member of the learned-index family, chosen because the bound
is provable at build time from data already in hand.

### 7.3 Point-read procedure

1. Select the piece whose `[first_key, last_key]` contains the key
   (no piece → key outside the segment's range → absent).
2. Predict `offset = intercept + slope * (coord(key) - coord(first_key))`.
   The intercept is *relative* — the predicted offset at the piece's
   first key — rather than the textbook absolute form, which suffers
   float64 cancellation when keys cluster at large coordinates.
3. Seek to the frame at or before `offset - error_window`, where
   `error_window` covers `max_error_records` frames (using
   `offsets_sample` to land on a frame boundary).
4. Scan forward frame by frame until the key is found, passed
   (a larger key appears → absent), or the piece/segment ends.

Worst case, a poor model means scanning more frames; it can never
return a wrong answer, because the scan compares actual keys. The
guarantee the model provides is purely about *how much* scanning:
bounded by roughly `2 * max_error_records` frames per probe.

## 8. Bloom Filters

Every sealed segment carries a bloom filter over its keys, stored in
the footer (§4.2). Reads consult it before probing the segment's data
(§9.2); scans use `min_key`/`max_key` instead, since a filter cannot
answer range questions.

### 8.1 Construction and probing

- Size: `bits = ceil(bloom_bits_per_key * record_count)`, with
  `bloom_bits_per_key = 10` by default.
- Hash count: `k = round(bits_per_key * ln 2)`, clamped to [1, 16] —
  the standard optimum for the given size. At 10 bits/key, k = 7.
- Hashing: double hashing from one SHA-256 of the key. Split the
  digest into two halves `h1`, `h2`; probe positions are
  `(h1 + i * h2) mod bits` for `i` in `0 .. k-1` [Kirsch–Mitzenmacher].
  One hash computation per key, k bit tests.
- **No false negatives, ever**: every key sealed into the segment has
  all k bits set, so a "absent" answer is certain. False positives
  cost one wasted segment probe.

### 8.2 Sizing math

For `n` keys in `m` bits with optimal k, the false-positive rate is
approximately

```
p ≈ 0.6185 ^ (m / n)          [= exp(-(m/n) * (ln 2)^2)]
```

| bits/key | k | false-positive rate | filter size per 1M keys |
|---:|---:|---:|---:|
| 4  | 3  | ≈ 14.6%  | 0.5 MB |
| 8  | 6  | ≈ 2.1%   | 1.0 MB |
| 10 | 7  | ≈ 0.8%   | 1.25 MB |
| 16 | 11 | ≈ 0.05%  | 2.0 MB |
| 20 | 14 | ≈ 0.006% | 2.5 MB |

The default 10 bits/key is the usual LSM sweet spot (LevelDB's
default): under 1% of misses pay a wasted probe, at 1.25 bytes per
key. `stats()` reports `bloom_probes` and `bloom_skips`, so the
*measured* skip rate on a real workload is visible rather than
assumed; the test suite measures the false-positive rate against the
bound above.

## 9. Read and Write Paths

### 9.1 Write path

1. Encode the frame (§4.1) with the current wall-clock timestamp.
2. Append it to `active.log`; fsync iff `sync=True`.
3. Apply to the memtable (newest wins; a delete stores a tombstone).
4. If the memtable reaches `flush_records` records or `flush_bytes`
   buffered bytes, flush (§5.3) before returning.

Cost: one sequential append (+ optional fsync) per write. No random
I/O, no read-modify-write — the LSM write bargain.

### 9.2 Point-read path

1. Memtable lookup. Hit (value or tombstone) → answer immediately.
2. For each segment, newest to oldest:
   a. Range check against `min_key`/`max_key` — outside → skip.
   b. Bloom probe — "absent" → skip (`bloom_skips += 1`).
   c. Learned-index probe (§7.3). Found → answer (value, or
      "absent" if the frame is a tombstone). Not found → continue to
      the next older segment (bloom false positive, or the key only
      exists in an older version).
   d. Probing a segment increments its in-memory heat.
3. No segment produced the key → absent (`None`).

Newest-first order is what makes overwrites and tombstones correct:
the first version encountered is by construction the newest.

### 9.3 Scan path

`scan(start, end)` merges the memtable and all segments (each sorted)
with a k-way merge, newest version winning per key, tombstones
suppressing output, restricted to `[start, end)`. Segments whose key
range does not intersect the scan range are skipped whole. Bloom
filters and the learned index do not help scans (except to seek the
start position within a segment); scan cost is proportional to the
records in range across all live segments, including stale versions
that compaction has not yet reclaimed.

### 9.4 Complexity

Let `S` = live segments, `n` = records per segment, `E` =
`max_error_records`, `R` = records in scan range (all versions),
`M` = memtable size.

| Operation | Expected | Worst case | Notes |
|---|---|---|---|
| `put` / `delete` | O(1) append (+fsync) | O(M log M) on auto-flush | flush cost amortised over `flush_records` writes |
| `get` (hit, memtable) | O(1) | O(1) | |
| `get` (hit, segment) | O(S) bloom probes + O(E) scan | O(S · E) if every filter false-positives | p(false positive) per §8.2 |
| `get` (miss) | O(S) bloom probes, ~0 data reads | O(S · E) | the case bloom filters exist for |
| `scan` | O(R log S) | O(R log S) | k-way merge; stale versions included in R |
| `flush` | O(M log M) | O(M log M) | sort + write segment + build bloom/index |
| `compact` | O(records merged) | O(total records) with `force` | merge of sorted inputs is linear |
| Recovery | O(active.log frames + S) | same | footer parse per segment; no data scan |

Space: live payload + 23 bytes framing per record version +
~1.25 bytes/key bloom + footer JSON overhead + stale versions awaiting
compaction (§6.4). The benchmark measures the realised amplification.

## 10. Benchmarking

`benchmark/bench.py` compares FluxDB against stdlib `sqlite3` (WAL
mode, `synchronous` matched to the `--sync`/`--no-sync` setting, one
`kv(k TEXT PRIMARY KEY, v BLOB)` table, batched transactions) over
sequential-write, random-overwrite, point-read-hit, point-read-miss,
and range-scan workloads, reporting ops/sec, p50/p95 point-read
latency, bytes on disk, and space amplification, as JSON plus a
markdown table. Its output carries its caveats with it — Python vs C,
fsync-mode asymmetry (FluxDB fsyncs per put under `--sync`; SQLite per
batched commit), warm page cache, toy scale — because numbers without
them would mislead. Read the caveats as part of the result.

## 11. Honest Limits

- **Toy scale, Python speed.** Pure-Python framing, CRC, hashing, and
  merging. Expect orders of magnitude below SQLite/LevelDB throughput;
  the design, not the speed, is the artefact.
- **Single process, single writer.** No concurrent readers/writers, no
  transactions, no snapshots, no isolation levels. A second process
  opening the same directory is undefined behaviour.
- **No compression.** Values are stored verbatim; a real engine would
  compress blocks (and the learned index would predict block offsets).
- **Footer overhead.** JSON + base64 bloom in every segment footer is
  inspectable but wasteful; at small segment sizes it dominates.
- **Heat is coarse.** One counter per segment, persisted only on
  flush/compaction/close; a crash loses recent heat, and heat cannot
  distinguish *which* keys are hot.
- **Coordinate collisions.** Keys sharing an 8-byte prefix are
  indistinguishable to the learned index (§7.1); prefix-heavy key
  spaces degrade to wider scans (still correct).
- **Space amplification can persist.** Cold overlapping segments are
  deliberately left alone (§6.4); without `compact(force=True)` stale
  data may sit indefinitely.
- **No repair tooling.** Corrupt manifest/segment raises (§5.4); there
  is no `fsck`, no backup/restore, no replication.
- **Wall-clock timestamps** are recorded per frame but ordering is by
  position (log order, segment age), never by timestamp, so clock skew
  cannot corrupt ordering — but timestamps also provide no
  time-travel/snapshot semantics.

## 12. Future Work

- **Block-structured segments with compression** (e.g. zlib per block),
  learned index predicting block offsets; footer in a compact binary
  encoding.
- **Two-level learned index** (recursive model index [Kraska et al.])
  or a learned *bloom* replacement, with measured piece counts vs
  error bounds across key distributions.
- **Per-key-range heat** (heat sketches per segment region) so flux
  compaction can split hot ranges from cold ones instead of moving
  whole segments; decay of heat itself, not just age.
- **Adaptive policy**: tune `decay_tau_s` and the 0.25 threshold from
  observed read/write mix; compare against size-tiered and leveled
  baselines on the same workloads.
- **Concurrent readers** via immutable segments + manifest snapshots
  (the format already allows it; the memtable/active-log handoff is
  the work), then multi-process read-only opens.
- **Range tombstones, TTLs, merge operators** — the usual LSM
  feature ladder.
- **A native core** (the format is language-neutral; a Rust/C++
  implementation of this spec is the obvious "what it could become").

## 13. References

- O'Neil, Cheng, Gawlick, O'Neil. "The Log-Structured Merge-Tree
  (LSM-Tree)." *Acta Informatica* 33, 1996.
- Ghemawat, Dean. *LevelDB* — design notes and implementation
  (bloom filter policy, compaction picking). github.com/google/leveldb
- *RocksDB* — wiki: compaction styles (level, tiered, FIFO), bloom
  filter sizing, write/read/space amplification framing.
  github.com/facebook/rocksdb
- Kraska, Beutel, Chi, Dean, Polyzotis. "The Case for Learned Index
  Structures." *SIGMOD* 2018.
- Bloom, B. H. "Space/Time Trade-offs in Hash Coding with Allowable
  Errors." *Communications of the ACM* 13(7), 1970.
- Kirsch, Mitzenmacher. "Less Hashing, Same Performance: Building a
  Better Bloom Filter." *ESA* 2006 (double hashing).
- Bradner. "Key words for use in RFCs to Indicate Requirement
  Levels." RFC 2119, 1997.
- `CONTRACT.md` in this repository — the binding contract this
  specification documents; where they differ, the contract wins.

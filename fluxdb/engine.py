"""FluxDB engine: log-structured storage with flux compaction.

Layout (CONTRACT.md is binding; SPEC.md documents the format):

    <path>/MANIFEST.json   atomic-replace manifest (segments, heat)
    <path>/active.log      append-only WAL of unsorted frames
    <path>/seg-NNNNNN.flux sealed, sorted, immutable segments

Durability / recovery invariants:

* ``put``/``delete`` append a CRC-framed record to ``active.log``
  (fsync iff ``sync=True``) *before* updating the memtable.
* Recovery scans ``active.log`` sequentially; the first short or
  CRC-bad frame is a torn tail and the file is truncated there.
  A torn tail never raises. A corrupt manifest or sealed segment
  header does raise — those are not crash artefacts, they are damage.
* ``flush`` writes the segment to a temp file, fsyncs, renames it
  into place, fsyncs the directory, atomically updates the manifest,
  and only then truncates ``active.log``. A crash before the manifest
  update leaves an orphan segment (ignored and cleaned on open; the
  data is still in ``active.log``). A crash after the manifest update
  but before truncation replays already-flushed frames into the
  memtable on open; because the memtable is checked before segments
  and the replayed frames are identical to the sealed ones, reads are
  idempotent. The cost is space (a later flush duplicates the data),
  never correctness.
* ``compact`` follows the same order: new segment durable, manifest
  atomically switched, then old segment files deleted. Orphans from
  a crash mid-compaction are cleaned on open; the manifest is always
  the source of truth for which segments are live and in what order
  (oldest → newest; read order is list order, not segment id order,
  because a merged segment keeps the position of the set it replaced).

Reads check the memtable, then segments newest-to-oldest, gated by
each segment's Bloom filter. A get that passes a segment's Bloom
filter and probes its data increments that segment's heat by
:data:`HEAT_INCREMENT` (in memory; persisted to the manifest on
flush/compact/close, not per read). Bloom skips do not add heat —
no data was touched.

Single process, single writer. There is no inter-process locking;
opening the same directory from two processes (or two ``FluxDB``
objects) concurrently is undefined. Python stdlib only.
"""

from __future__ import annotations

import bisect
import heapq
import json
import math
import mmap
import os
import struct
import threading
import time
import zlib

from .bloom import BloomFilter
from .learned import DEFAULT_MAX_ERROR_RECORDS, LearnedIndex, coord

__all__ = [
    "FluxDB",
    "segment_temperature",
    "overlap_ratio",
    "choose_compaction",
    "HEAT_INCREMENT",
    "COMPACTION_SCORE_THRESHOLD",
]

# --------------------------------------------------------------------------
# Format constants
# --------------------------------------------------------------------------

_SEGMENT_MAGIC = b"FLUXSEG1"
_FOOTER_MAGIC = b"FLUXEND1"
_HEADER = struct.Struct("<8sQQQQ")  # magic, id, created_ms, records, data_len
_HEADER_LEN = _HEADER.size  # 40
_FRAME_HEADER = struct.Struct("<II")  # payload_len, crc32(payload)
_PAYLOAD_HEADER = struct.Struct("<BQHI")  # type, timestamp_ms, key_len, value_len
_TYPE_PUT = 1
_TYPE_DELETE = 2
_MAX_KEY_LEN = 0xFFFF

_MANIFEST_NAME = "MANIFEST.json"
_LOG_NAME = "active.log"

#: Heat added to a segment each time a get probes its data.
HEAT_INCREMENT = 0.1

#: Minimum flux score (overlap_ratio * mean temperature) to merge.
COMPACTION_SCORE_THRESHOLD = 0.25

#: Persisted frame-offset sample stride in segment footers. Point
#: reads anchor on the nearest sample at-or-before the learned
#: prediction, then back up enough samples to cover the error window.
#: 16 keeps the anchor within 15 frames of the prediction; the footer
#: cost is one small integer per 16 records.
_SAMPLE_STRIDE = 16


def _now_ms() -> int:
    return int(time.time() * 1000)


def _fsync_dir(path: str) -> None:
    """Best-effort directory fsync (durability of renames within it)."""
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _coerce_bytes(value, what: str) -> bytes:
    if isinstance(value, str):
        return value.encode("utf-8")
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    raise TypeError("%s must be str or bytes, got %s" % (what, type(value).__name__))


def _coerce_key(key) -> bytes:
    raw = _coerce_bytes(key, "key")
    if len(raw) > _MAX_KEY_LEN:
        raise ValueError("key too long: %d bytes (max %d)" % (len(raw), _MAX_KEY_LEN))
    return raw


# --------------------------------------------------------------------------
# Frames
# --------------------------------------------------------------------------


def _encode_frame(frame_type: int, timestamp_ms: int, key: bytes, value: bytes) -> bytes:
    payload = _PAYLOAD_HEADER.pack(frame_type, timestamp_ms, len(key), len(value)) + key + value
    return _FRAME_HEADER.pack(len(payload), zlib.crc32(payload) & 0xFFFFFFFF) + payload


def _parse_frame(buf, pos: int, end: int):
    """Parse one frame at ``pos``; return (type, ts, key, value, total_len).

    ``value`` is ``None`` for tombstones. Returns ``None`` if the frame
    is short, has a bad CRC, or is internally inconsistent — in
    ``active.log`` that means "torn tail, truncate here"; in a sealed
    segment the caller turns it into a corruption error.
    """
    if end - pos < _FRAME_HEADER.size:
        return None
    payload_len, crc = _FRAME_HEADER.unpack_from(buf, pos)
    if payload_len < _PAYLOAD_HEADER.size:
        return None
    frame_end = pos + _FRAME_HEADER.size + payload_len
    if frame_end > end:
        return None
    payload = memoryview(buf)[pos + _FRAME_HEADER.size : frame_end]
    if zlib.crc32(payload) & 0xFFFFFFFF != crc:
        return None
    frame_type, timestamp_ms, key_len, value_len = _PAYLOAD_HEADER.unpack_from(payload, 0)
    if frame_type not in (_TYPE_PUT, _TYPE_DELETE):
        return None
    if _PAYLOAD_HEADER.size + key_len + value_len != payload_len:
        return None
    if frame_type == _TYPE_DELETE and value_len != 0:
        return None
    key_start = _PAYLOAD_HEADER.size
    key = bytes(payload[key_start : key_start + key_len])
    value = None
    if frame_type == _TYPE_PUT:
        value = bytes(payload[key_start + key_len :])
    return (frame_type, timestamp_ms, key, value, _FRAME_HEADER.size + payload_len)


# --------------------------------------------------------------------------
# Flux compaction policy (pure / testable)
# --------------------------------------------------------------------------


def segment_temperature(created_ms: int, heat: float, now_ms: int, decay_tau_s: float) -> float:
    """temp = exp(-age_s / tau) + min(heat, 1)."""
    age_s = max(0.0, (now_ms - created_ms) / 1000.0)
    return math.exp(-age_s / decay_tau_s) + min(max(heat, 0.0), 1.0)


def overlap_ratio(a_min, a_max, b_min, b_max) -> float:
    """Fraction of the smaller key range overlapped by the other.

    Ranges are compared in ``coord()`` space (first-8-bytes), which is
    all the metadata a pure policy function has. Keys sharing an
    8-byte prefix across two segments therefore count as overlapping
    even if the exact key ranges are disjoint — a conservative
    overestimate that only makes compaction slightly eager.
    """
    if a_min is None or a_max is None or b_min is None or b_max is None:
        return 0.0
    a_lo, a_hi = coord(a_min), coord(a_max)
    b_lo, b_hi = coord(b_min), coord(b_max)
    overlap = min(a_hi, b_hi) - max(a_lo, b_lo)
    smaller = min(a_hi - a_lo, b_hi - b_lo)
    if smaller <= 0:
        # A range with zero coordinate span (single key, or all keys
        # sharing an 8-byte prefix): fully overlapped iff the spans
        # intersect at all.
        return 1.0 if max(a_lo, b_lo) <= min(a_hi, b_hi) else 0.0
    if overlap <= 0:
        return 0.0
    return min(1.0, overlap / smaller)


def choose_compaction(segments, now_ms: int, decay_tau_s: float, force: bool = False) -> dict:
    """Pure flux policy: pick the adjacent segment set to merge.

    ``segments`` is a sequence of mappings with ``id``, ``min_key`` /
    ``max_key`` (bytes or None), ``created_ms`` and ``heat``, ordered
    oldest → newest. Candidate sets are adjacent pairs; the score is
    ``overlap_ratio * mean(temperature)``. The best pair merges if its
    score is >= :data:`COMPACTION_SCORE_THRESHOLD`. ``force=True``
    merges all segments (including a single one, to reclaim
    tombstones). Repeated calls merge larger groups over time.

    Returns a dict: ``{indices, merged_ids, score, overlap_ratio,
    mean_temperature, reason}`` where ``indices`` is empty for no-op.
    """
    segments = list(segments)
    if force:
        if not segments:
            return {
                "indices": [],
                "merged_ids": [],
                "score": 0.0,
                "overlap_ratio": 0.0,
                "mean_temperature": 0.0,
                "reason": "no segments to merge",
            }
        return {
            "indices": list(range(len(segments))),
            "merged_ids": [s["id"] for s in segments],
            "score": 1.0,
            "overlap_ratio": 1.0,
            "mean_temperature": 0.0,
            "reason": "forced merge of all segments",
        }
    if len(segments) < 2:
        return {
            "indices": [],
            "merged_ids": [],
            "score": 0.0,
            "overlap_ratio": 0.0,
            "mean_temperature": 0.0,
            "reason": "fewer than two segments",
        }

    temps = [
        segment_temperature(s["created_ms"], s.get("heat", 0.0), now_ms, decay_tau_s)
        for s in segments
    ]
    best = None  # (score, index, overlap, mean_temp)
    for i in range(len(segments) - 1):
        a, b = segments[i], segments[i + 1]
        overlap = overlap_ratio(a.get("min_key"), a.get("max_key"), b.get("min_key"), b.get("max_key"))
        mean_temp = (temps[i] + temps[i + 1]) / 2.0
        score = overlap * mean_temp
        if best is None or score > best[0]:
            best = (score, i, overlap, mean_temp)

    score, i, overlap, mean_temp = best
    if score < COMPACTION_SCORE_THRESHOLD:
        return {
            "indices": [],
            "merged_ids": [],
            "score": score,
            "overlap_ratio": overlap,
            "mean_temperature": mean_temp,
            "reason": "best flux score %.3f below threshold %.2f"
            % (score, COMPACTION_SCORE_THRESHOLD),
        }
    return {
        "indices": [i, i + 1],
        "merged_ids": [segments[i]["id"], segments[i + 1]["id"]],
        "score": score,
        "overlap_ratio": overlap,
        "mean_temperature": mean_temp,
        "reason": "flux score %.3f >= %.2f (overlap %.3f, mean temperature %.3f)"
        % (score, COMPACTION_SCORE_THRESHOLD, overlap, mean_temp),
    }


# --------------------------------------------------------------------------
# Sealed segment
# --------------------------------------------------------------------------


class _Segment:
    """One sealed segment file, memory-mapped, footer parsed."""

    __slots__ = (
        "id",
        "file",
        "path",
        "created_ms",
        "records",
        "bytes",
        "min_key",
        "max_key",
        "heat",
        "bloom",
        "learned",
        "offsets_sample",
        "sample_stride",
        "tombstones",
        "_data_len",
        "_mmap",
        "_fileobj",
    )

    @classmethod
    def load(cls, directory: str, file_name: str, heat: float, expected_id=None) -> "_Segment":
        path = os.path.join(directory, file_name)
        seg = cls.__new__(cls)
        seg.file = file_name
        seg.path = path
        seg.heat = float(heat)
        seg._fileobj = open(path, "rb")
        try:
            size = os.fstat(seg._fileobj.fileno()).st_size
            if size < _HEADER_LEN + 4 + len(_FOOTER_MAGIC):
                raise ValueError("corrupt segment %s: file too small" % file_name)
            seg._mmap = mmap.mmap(seg._fileobj.fileno(), 0, access=mmap.ACCESS_READ)
            mm = seg._mmap
            magic, seg_id, created_ms, records, data_len = _HEADER.unpack_from(mm, 0)
            if magic != _SEGMENT_MAGIC:
                raise ValueError("corrupt segment %s: bad header magic" % file_name)
            if bytes(mm[size - len(_FOOTER_MAGIC) :]) != _FOOTER_MAGIC:
                raise ValueError("corrupt segment %s: bad footer magic" % file_name)
            (footer_len,) = struct.unpack_from("<I", mm, size - len(_FOOTER_MAGIC) - 4)
            footer_start = size - len(_FOOTER_MAGIC) - 4 - footer_len
            if footer_start < _HEADER_LEN or _HEADER_LEN + data_len != footer_start:
                raise ValueError("corrupt segment %s: inconsistent lengths" % file_name)
            try:
                footer = json.loads(bytes(mm[footer_start : size - len(_FOOTER_MAGIC) - 4]))
            except (ValueError, UnicodeDecodeError) as exc:
                raise ValueError("corrupt segment %s: bad footer JSON" % file_name) from exc
            if not isinstance(footer, dict):
                raise ValueError("corrupt segment %s: footer is not an object" % file_name)
            if int(footer.get("id", -1)) != seg_id or int(footer.get("records", -1)) != records:
                raise ValueError("corrupt segment %s: header/footer mismatch" % file_name)
            if expected_id is not None and seg_id != expected_id:
                raise ValueError(
                    "corrupt segment %s: id %d does not match manifest id %d"
                    % (file_name, seg_id, expected_id)
                )
            seg.id = seg_id
            seg.created_ms = created_ms
            seg.records = records
            seg.bytes = size
            seg._data_len = data_len
            if records > 0:
                seg.min_key = bytes.fromhex(footer["min_key"])
                seg.max_key = bytes.fromhex(footer["max_key"])
            else:
                seg.min_key = None
                seg.max_key = None
            seg.bloom = BloomFilter.from_dict(footer["bloom"])
            seg.learned = LearnedIndex.from_dict(footer["learned"])
            seg.offsets_sample = [int(o) for o in footer.get("offsets_sample", [])]
            seg.sample_stride = int(footer.get("sample_stride", _SAMPLE_STRIDE))
            seg.tombstones = int(footer.get("tombstones", 0))
        except BaseException:
            seg.close()
            raise
        return seg

    def close(self) -> None:
        mm = getattr(self, "_mmap", None)
        if mm is not None:
            try:
                mm.close()
            except Exception:
                pass
            self._mmap = None
        fileobj = getattr(self, "_fileobj", None)
        if fileobj is not None:
            try:
                fileobj.close()
            except Exception:
                pass
            self._fileobj = None

    @property
    def _data_end(self) -> int:
        return _HEADER_LEN + self._data_len

    def lookup(self, key: bytes):
        """Point lookup; caller has already checked the Bloom filter.

        Returns ``(True, value_or_None)`` if the key has a frame here
        (``None`` value = tombstone), else ``(False, None)``.
        """
        if self.records == 0 or key < self.min_key or key > self.max_key:
            return (False, None)
        predicted, window = self.learned.predict(key)
        predicted = min(max(predicted, _HEADER_LEN), self._data_end - 1)
        # Anchor on the last sampled offset at-or-before the prediction,
        # then back up enough samples to cover the error window (plus a
        # 2-record margin for absent-key insertion-point rounding).
        # The scan start is therefore at-or-before the true frame, and
        # scanning forward until the key is found or passed is exact.
        start = _HEADER_LEN
        if self.offsets_sample:
            idx = bisect.bisect_right(self.offsets_sample, predicted) - 1
            if idx >= 0:
                back = (window + 2 + self.sample_stride - 1) // self.sample_stride
                start = self.offsets_sample[max(0, idx - back)]
        pos = start
        end = self._data_end
        mm = self._mmap
        # Lightweight scan: compare keys from frame headers only, and
        # pay the full CRC-validating parse only for the matching
        # frame. (Full scans/compaction validate every frame.)
        key_len_offset = _FRAME_HEADER.size + 1 + 8  # payload: type, ts, key_len…
        key_offset = _FRAME_HEADER.size + _PAYLOAD_HEADER.size
        while pos < end:
            if end - pos < key_offset:
                raise ValueError("corrupt segment %s: bad frame at %d" % (self.file, pos))
            (payload_len,) = struct.unpack_from("<I", mm, pos)
            frame_end = pos + _FRAME_HEADER.size + payload_len
            (frame_key_len,) = struct.unpack_from("<H", mm, pos + key_len_offset)
            if frame_end > end or key_offset + frame_key_len > _FRAME_HEADER.size + payload_len:
                raise ValueError("corrupt segment %s: bad frame at %d" % (self.file, pos))
            frame_key = bytes(mm[pos + key_offset : pos + key_offset + frame_key_len])
            if frame_key == key:
                parsed = _parse_frame(mm, pos, end)
                if parsed is None:
                    raise ValueError(
                        "corrupt segment %s: bad frame at %d" % (self.file, pos)
                    )
                return (True, parsed[3])
            if frame_key > key:
                return (False, None)
            pos = frame_end
        return (False, None)

    def iter_items(self):
        """Yield (key, type, timestamp_ms, value_or_None) in key order."""
        pos = _HEADER_LEN
        end = self._data_end
        mm = self._mmap
        while pos < end:
            parsed = _parse_frame(mm, pos, end)
            if parsed is None:
                raise ValueError("corrupt segment %s: bad frame at %d" % (self.file, pos))
            frame_type, ts, key, value, total_len = parsed
            yield (key, frame_type, ts, value)
            pos += total_len

    def meta(self) -> dict:
        return {
            "id": self.id,
            "min_key": self.min_key,
            "max_key": self.max_key,
            "created_ms": self.created_ms,
            "heat": self.heat,
            "records": self.records,
            "bytes": self.bytes,
        }


# --------------------------------------------------------------------------
# FluxDB
# --------------------------------------------------------------------------


class FluxDB:
    """Log-structured key-value store. See CONTRACT.md for the API."""

    def __init__(
        self,
        path,
        *,
        sync: bool = True,
        flush_records: int = 1000,
        flush_bytes: int = 1 << 20,
        bloom_bits_per_key: float = 10,
        decay_tau_s: float = 3600.0,
    ):
        if flush_records < 1:
            raise ValueError("flush_records must be >= 1")
        if flush_bytes < 1:
            raise ValueError("flush_bytes must be >= 1")
        if bloom_bits_per_key <= 0:
            raise ValueError("bloom_bits_per_key must be positive")
        if decay_tau_s <= 0:
            raise ValueError("decay_tau_s must be positive")
        self.path = os.fspath(path)
        if isinstance(self.path, bytes):
            self.path = os.fsdecode(self.path)
        self.sync = bool(sync)
        self.flush_records = int(flush_records)
        self.flush_bytes = int(flush_bytes)
        self.bloom_bits_per_key = bloom_bits_per_key
        self.decay_tau_s = float(decay_tau_s)

        self._lock = threading.RLock()
        self._closed = False
        self._segments: list[_Segment] = []
        self._memtable: dict[bytes, tuple[int, int, bytes | None]] = {}
        self._memtable_bytes = 0
        self._live_cache: int | None = None
        self._log_fd = None

        # Session counters (reset on open; not persisted).
        self._puts = 0
        self._gets = 0
        self._deletes = 0
        self._scans = 0
        self._bloom_probes = 0
        self._bloom_skips = 0
        self._compactions = 0
        self._bytes_compacted = 0

        os.makedirs(self.path, exist_ok=True)
        try:
            self._open()
        except BaseException:
            self._close_resources()
            raise

    # -- opening / recovery -------------------------------------------------

    def _manifest_path(self) -> str:
        return os.path.join(self.path, _MANIFEST_NAME)

    def _log_path(self) -> str:
        return os.path.join(self.path, _LOG_NAME)

    def _open(self) -> None:
        manifest_path = self._manifest_path()
        if os.path.exists(manifest_path):
            manifest = self._read_manifest(manifest_path)
            self._created_ms = int(manifest.get("created_ms", _now_ms()))
            self._next_segment_id = int(manifest["next_segment_id"])
            entries = manifest["segments"]
            for entry in entries:
                seg = _Segment.load(
                    self.path,
                    entry["file"],
                    heat=float(entry.get("heat", 0.0)),
                    expected_id=int(entry["id"]),
                )
                self._segments.append(seg)
        else:
            # No manifest: only acceptable for a brand-new directory.
            leftovers = [
                name
                for name in os.listdir(self.path)
                if name == _LOG_NAME or (name.startswith("seg-") and name.endswith(".flux"))
            ]
            if leftovers:
                raise ValueError(
                    "corrupt database at %s: MANIFEST.json missing but data files exist"
                    % self.path
                )
            self._created_ms = _now_ms()
            self._next_segment_id = 1
            self._write_manifest(self._segments, self._next_segment_id)

        self._clean_orphans()
        self._replay_log()

    def _read_manifest(self, manifest_path: str) -> dict:
        try:
            with open(manifest_path, "rb") as fh:
                manifest = json.loads(fh.read())
        except (ValueError, UnicodeDecodeError) as exc:
            raise ValueError("corrupt manifest at %s" % manifest_path) from exc
        if not isinstance(manifest, dict) or manifest.get("version") != 1:
            raise ValueError("corrupt manifest at %s: unsupported version" % manifest_path)
        if not isinstance(manifest.get("segments"), list) or "next_segment_id" not in manifest:
            raise ValueError("corrupt manifest at %s: missing fields" % manifest_path)
        for entry in manifest["segments"]:
            if not isinstance(entry, dict) or "id" not in entry or "file" not in entry:
                raise ValueError("corrupt manifest at %s: bad segment entry" % manifest_path)
            # Segment file names are ours; refuse path traversal.
            if os.path.basename(entry["file"]) != entry["file"]:
                raise ValueError("corrupt manifest at %s: bad segment file" % manifest_path)
        return manifest

    def _write_manifest(self, segments, next_segment_id: int) -> None:
        manifest = {
            "version": 1,
            "next_segment_id": next_segment_id,
            "segments": [
                {
                    "id": seg.id,
                    "file": seg.file,
                    "created_ms": seg.created_ms,
                    "heat": seg.heat,
                }
                for seg in segments
            ],
            "created_ms": self._created_ms,
        }
        tmp_path = self._manifest_path() + ".tmp"
        with open(tmp_path, "wb") as fh:
            fh.write(json.dumps(manifest).encode("utf-8"))
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, self._manifest_path())
        _fsync_dir(self.path)

    def _clean_orphans(self) -> None:
        """Remove segment/temp files the manifest does not reference.

        These are crash artefacts: a segment written but never
        manifested (its data is still in active.log or in the segments
        it was merging), or merged-away segments not yet deleted.
        """
        live = {seg.file for seg in self._segments}
        for name in os.listdir(self.path):
            if name in live:
                continue
            if (name.startswith("seg-") and (name.endswith(".flux") or name.endswith(".flux.tmp"))) or name == _MANIFEST_NAME + ".tmp":
                try:
                    os.unlink(os.path.join(self.path, name))
                except OSError:
                    pass

    def _replay_log(self) -> None:
        log_path = self._log_path()
        data = b""
        if os.path.exists(log_path):
            with open(log_path, "rb") as fh:
                data = fh.read()
        pos = 0
        while pos < len(data):
            parsed = _parse_frame(data, pos, len(data))
            if parsed is None:
                break  # torn tail: truncate at pos, keep the rest
            frame_type, ts, key, value, total_len = parsed
            self._memtable[key] = (frame_type, ts, value)
            self._memtable_bytes += total_len
            pos += total_len
        self._log_fd = os.open(log_path, os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o644)
        if pos < len(data):
            os.ftruncate(self._log_fd, pos)
            os.fsync(self._log_fd)
        self._live_cache = None

    # -- segment writing ------------------------------------------------------

    def _write_segment(self, segment_id: int, items, heat: float) -> _Segment:
        """Seal sorted ``items`` [(key, type, ts, value)] into a segment.

        Writes seg-NNNNNN.flux via temp file + rename + dir fsync and
        returns the loaded segment. Does not touch the manifest; the
        caller does that next, then cleans up whatever the new segment
        replaces. ``items`` must be non-empty and sorted by key.
        """
        created_ms = _now_ms()
        frames = bytearray()
        offsets = []
        bloom = BloomFilter.for_capacity(len(items), self.bloom_bits_per_key)
        tombstones = 0
        for key, frame_type, ts, value in items:
            offsets.append(_HEADER_LEN + len(frames))
            bloom.add(key)  # tombstone keys too: gets must find them
            if frame_type == _TYPE_DELETE:
                tombstones += 1
                frames += _encode_frame(frame_type, ts, key, b"")
            else:
                frames += _encode_frame(frame_type, ts, key, value)
        learned = LearnedIndex.build(
            [(key, offset) for (key, _t, _ts, _v), offset in zip(items, offsets)],
            max_error_records=DEFAULT_MAX_ERROR_RECORDS,
        )
        footer = {
            "id": segment_id,
            "created_ms": created_ms,
            "records": len(items),
            "min_key": items[0][0].hex(),
            "max_key": items[-1][0].hex(),
            "bloom": bloom.to_dict(),
            "learned": learned.to_dict(),
            "offsets_sample": offsets[::_SAMPLE_STRIDE],
            # Extra fields beyond the contract minimum, needed by the
            # reader / stats: sample stride and tombstone count.
            "sample_stride": _SAMPLE_STRIDE,
            "tombstones": tombstones,
        }
        footer_bytes = json.dumps(footer).encode("utf-8")
        header = _HEADER.pack(_SEGMENT_MAGIC, segment_id, created_ms, len(items), len(frames))
        trailer = struct.pack("<I", len(footer_bytes)) + _FOOTER_MAGIC

        file_name = "seg-%06d.flux" % segment_id
        tmp_path = os.path.join(self.path, file_name + ".tmp")
        final_path = os.path.join(self.path, file_name)
        with open(tmp_path, "wb") as fh:
            fh.write(header)
            fh.write(frames)
            fh.write(footer_bytes)
            fh.write(trailer)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, final_path)
        _fsync_dir(self.path)
        return _Segment.load(self.path, file_name, heat=heat, expected_id=segment_id)

    # -- public API -----------------------------------------------------------

    def _ensure_open(self) -> None:
        if self._closed:
            raise ValueError("FluxDB is closed")

    def put(self, key, value) -> None:
        key = _coerce_key(key)
        value = _coerce_bytes(value, "value")
        with self._lock:
            self._ensure_open()
            self._append(_TYPE_PUT, key, value)
            self._puts += 1
            self._maybe_auto_flush()

    def delete(self, key) -> None:
        key = _coerce_key(key)
        with self._lock:
            self._ensure_open()
            self._append(_TYPE_DELETE, key, b"")
            self._deletes += 1
            self._maybe_auto_flush()

    def _append(self, frame_type: int, key: bytes, value: bytes) -> None:
        ts = _now_ms()
        frame = _encode_frame(frame_type, ts, key, value)
        view = memoryview(frame)
        while view:
            written = os.write(self._log_fd, view)
            view = view[written:]
        if self.sync:
            os.fsync(self._log_fd)
        self._memtable[key] = (frame_type, ts, value if frame_type == _TYPE_PUT else None)
        self._memtable_bytes += len(frame)
        self._live_cache = None

    def _maybe_auto_flush(self) -> None:
        if (
            len(self._memtable) >= self.flush_records
            or self._memtable_bytes >= self.flush_bytes
        ):
            self.flush()

    def get(self, key):
        """Return the newest value for key as bytes, or None."""
        key = _coerce_key(key)
        with self._lock:
            self._ensure_open()
            self._gets += 1
            entry = self._memtable.get(key)
            if entry is not None:
                return entry[2]  # None for tombstone
            for seg in reversed(self._segments):
                self._bloom_probes += 1
                if key not in seg.bloom:
                    self._bloom_skips += 1
                    continue
                seg.heat += HEAT_INCREMENT
                found, value = seg.lookup(key)
                if found:
                    return value
            return None

    def scan(self, start=None, end=None):
        """Iterate (key, value) for start <= key < end, sorted.

        Newest version wins; tombstones are suppressed. The result is
        materialised at call time (snapshot semantics), then iterated.
        Bounds may be str/bytes/None.
        """
        start_key = None if start is None else _coerce_key(start)
        end_key = None if end is None else _coerce_key(end)
        with self._lock:
            self._ensure_open()
            self._scans += 1
            results = []
            if start_key is not None and end_key is not None and start_key >= end_key:
                return iter(results)
            for key, frame_type, value in self._merged_items():
                if end_key is not None and key >= end_key:
                    break
                if start_key is not None and key < start_key:
                    continue
                if frame_type == _TYPE_PUT:
                    results.append((key, value))
            return iter(results)

    def _merged_items(self):
        """Yield (key, type, value) newest-wins across memtable+segments.

        Heap merge over sorted sources (memtable first = newest, then
        segments newest-to-oldest). For equal keys the newest source
        wins; older versions are consumed and discarded.
        """
        sources = []
        mem_items = sorted(
            (key, frame_type, value)
            for key, (frame_type, _ts, value) in self._memtable.items()
        )
        sources.append(iter(mem_items))
        for seg in reversed(self._segments):
            sources.append(
                (key, frame_type, value)
                for key, frame_type, _ts, value in seg.iter_items()
            )
        heap = []
        for priority, source in enumerate(sources):
            first = next(source, None)
            if first is not None:
                heapq.heappush(heap, (first[0], priority, first[1], first[2], source))
        while heap:
            key = heap[0][0]
            winner = None
            while heap and heap[0][0] == key:
                _k, priority, frame_type, value, source = heapq.heappop(heap)
                if winner is None:
                    winner = (frame_type, value)  # lowest priority = newest
                nxt = next(source, None)
                if nxt is not None:
                    heapq.heappush(heap, (nxt[0], priority, nxt[1], nxt[2], source))
            yield (key, winner[0], winner[1])

    def flush(self) -> None:
        """Seal the memtable into a sorted segment (no-op if empty)."""
        with self._lock:
            self._ensure_open()
            if not self._memtable:
                return
            items = sorted(
                (key, frame_type, ts, value)
                for key, (frame_type, ts, value) in self._memtable.items()
            )
            segment_id = self._next_segment_id
            seg = self._write_segment(segment_id, items, heat=0.0)
            new_segments = self._segments + [seg]
            try:
                self._write_manifest(new_segments, segment_id + 1)
            except BaseException:
                seg.close()
                try:
                    os.unlink(seg.path)
                except OSError:
                    pass
                raise
            self._segments = new_segments
            self._next_segment_id = segment_id + 1
            # Segment is manifested; the WAL frames are now redundant.
            os.ftruncate(self._log_fd, 0)
            os.fsync(self._log_fd)
            self._memtable = {}
            self._memtable_bytes = 0

    def compact(self, force: bool = False) -> dict:
        """Run one flux-compaction step; return the report dict.

        Report: ``{merged_ids, new_segment_id, records_in, records_out,
        bytes_in, bytes_out, dropped_tombstones, reason}``. A no-op
        (nothing hot/overlapping enough, or <2 segments unforced)
        returns empty ``merged_ids`` and ``new_segment_id=None`` with
        the reason. Tombstones are dropped only when the merged set is
        the oldest prefix of segments (force merges all, so always
        qualifies) — otherwise an older unmerged segment could still
        hold a version the tombstone must shadow.
        """
        with self._lock:
            self._ensure_open()
            plan = choose_compaction(
                [seg.meta() for seg in self._segments],
                now_ms=_now_ms(),
                decay_tau_s=self.decay_tau_s,
                force=force,
            )
            indices = plan["indices"]
            if not indices:
                return {
                    "merged_ids": [],
                    "new_segment_id": None,
                    "records_in": 0,
                    "records_out": 0,
                    "bytes_in": 0,
                    "bytes_out": 0,
                    "dropped_tombstones": 0,
                    "reason": plan["reason"],
                }

            selected = [self._segments[i] for i in indices]
            records_in = sum(seg.records for seg in selected)
            bytes_in = sum(seg.bytes for seg in selected)
            merged: dict[bytes, tuple[int, int, bytes | None]] = {}
            for seg in selected:  # oldest → newest; newest wins
                for key, frame_type, ts, value in seg.iter_items():
                    merged[key] = (frame_type, ts, value)

            drop_tombstones = indices == list(range(len(indices)))
            dropped = 0
            items = []
            for key in sorted(merged):
                frame_type, ts, value = merged[key]
                if frame_type == _TYPE_DELETE and drop_tombstones:
                    dropped += 1
                    continue
                items.append((key, frame_type, ts, value))

            new_seg = None
            new_segment_id = None
            bytes_out = 0
            next_id = self._next_segment_id
            if items:
                new_segment_id = self._next_segment_id
                heat = max(seg.heat for seg in selected)
                new_seg = self._write_segment(new_segment_id, items, heat=heat)
                bytes_out = new_seg.bytes
                next_id = new_segment_id + 1

            start_idx, end_idx = indices[0], indices[-1]
            new_segments = (
                self._segments[:start_idx]
                + ([new_seg] if new_seg is not None else [])
                + self._segments[end_idx + 1 :]
            )
            try:
                self._write_manifest(new_segments, next_id)
            except BaseException:
                if new_seg is not None:
                    new_seg.close()
                    try:
                        os.unlink(new_seg.path)
                    except OSError:
                        pass
                raise

            # Manifest switched: old segment files are now orphans.
            for seg in selected:
                seg.close()
                try:
                    os.unlink(seg.path)
                except OSError:
                    pass
            _fsync_dir(self.path)
            self._segments = new_segments
            self._next_segment_id = next_id
            self._compactions += 1
            self._bytes_compacted += bytes_in
            return {
                "merged_ids": [seg.id for seg in selected],
                "new_segment_id": new_segment_id,
                "records_in": records_in,
                "records_out": len(items),
                "bytes_in": bytes_in,
                "bytes_out": bytes_out,
                "dropped_tombstones": dropped,
                "reason": plan["reason"],
            }

    def stats(self) -> dict:
        """JSON-serialisable stats dict (keys per CONTRACT.md).

        ``live_records_estimate`` is computed exactly (newest-wins
        merge over keys, cached until the next write) — it satisfies
        the "estimate" name with an exact value at toy scale.
        Counters are per-session and reset on open.
        """
        with self._lock:
            self._ensure_open()
            now = _now_ms()
            segments = [
                {
                    "id": seg.id,
                    "records": seg.records,
                    "bytes": seg.bytes,
                    "min_key": seg.min_key.hex() if seg.min_key is not None else "",
                    "max_key": seg.max_key.hex() if seg.max_key is not None else "",
                    "created_ms": seg.created_ms,
                    "temperature": segment_temperature(
                        seg.created_ms, seg.heat, now, self.decay_tau_s
                    ),
                    "heat": seg.heat,
                    "bloom_bits": seg.bloom.bits,
                    "index_pieces": len(seg.learned),
                }
                for seg in self._segments
            ]
            total_bytes = sum(seg.bytes for seg in self._segments)
            try:
                total_bytes += os.fstat(self._log_fd).st_size
            except OSError:
                pass
            try:
                total_bytes += os.path.getsize(self._manifest_path())
            except OSError:
                pass
            return {
                "path": self.path,
                "segments": segments,
                "segment_count": len(self._segments),
                "memtable_records": len(self._memtable),
                "live_records_estimate": self._live_records(),
                "total_bytes_on_disk": total_bytes,
                "puts": self._puts,
                "gets": self._gets,
                "deletes": self._deletes,
                "scans": self._scans,
                "bloom_probes": self._bloom_probes,
                "bloom_skips": self._bloom_skips,
                "compactions": self._compactions,
                "bytes_compacted": self._bytes_compacted,
            }

    def _live_records(self) -> int:
        if self._live_cache is None:
            self._live_cache = sum(
                1 for _key, frame_type, _value in self._merged_items() if frame_type == _TYPE_PUT
            )
        return self._live_cache

    def close(self) -> None:
        """Persist heat to the manifest and release file handles.

        Does not flush the memtable: unflushed frames stay in
        ``active.log`` and replay on next open. Idempotent.
        """
        with self._lock:
            if self._closed:
                return
            self._closed = True
            try:
                self._write_manifest(self._segments, self._next_segment_id)
            finally:
                self._close_resources()

    def _close_resources(self) -> None:
        for seg in self._segments:
            seg.close()
        if self._log_fd is not None:
            try:
                os.close(self._log_fd)
            except OSError:
                pass
            self._log_fd = None

    def __enter__(self) -> "FluxDB":
        self._ensure_open()
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        self.close()
        return False

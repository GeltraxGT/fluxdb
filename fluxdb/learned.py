"""Piecewise-linear learned index for one sealed FluxDB segment.

Model
-----
Each key is mapped to a numeric coordinate by its first 8 bytes,
big-endian, zero-padded on the right (:func:`coord`). ``coord`` is
monotonic non-decreasing in lexicographic key order: keys that differ
within their first 8 bytes order the same way by coordinate, and keys
that share an 8-byte prefix share a coordinate.

A segment's sorted ``(key, frame_offset)`` pairs are split into
*pieces*. Within a piece, frame offset is modelled as a linear
function of the coordinate::

    predicted_offset(key) = intercept
                            + slope * (coord(key) - coord(first_key))

``intercept`` is therefore the predicted offset at the piece's first
key (not at coordinate 0). This relative form is deliberate: keys in
one segment are usually clustered (shared prefixes), so the textbook
``intercept + slope * coord`` form suffers catastrophic cancellation
in float64 — ``slope * coord`` can be ~1e17 while the offsets being
predicted are ~1e5. The relative form keeps every term at offset
scale. The footer still stores plain ``slope``/``intercept`` floats;
this docstring (and SPEC.md) defines their meaning.

Error bound
-----------
Pieces are split greedily so that, for every key in the piece, the
frame index nearest the predicted offset differs from the key's true
frame index by at most ``max_error_records`` records. The measured
maximum for each piece is stored in the footer. A point read predicts
an offset, backs up by the error window (in records), and scans
forward until the key is found or passed — so correctness never
depends on model quality: a bad model only scans more frames.

Runs of keys with identical coordinates (shared 8-byte prefix, e.g.
``user:00000001`` … ``user:00009999``) cannot be separated by any
linear model of the coordinate; they are split by key range into
pieces of at most ``2 * max_error_records + 1`` keys with ``slope=0``
and ``intercept`` at the middle frame, which keeps the same bound.

Serialisation is the footer ``learned`` list from CONTRACT.md:
``[{first_key(hex), last_key(hex), slope, intercept,
max_error_records}, …]``. Python's ``json`` round-trips float64
exactly, so a reloaded index predicts identically to the built one.
"""

from __future__ import annotations

import bisect
from dataclasses import dataclass, field

__all__ = ["coord", "LearnedIndex", "Piece", "DEFAULT_MAX_ERROR_RECORDS"]

#: Default per-piece error bound, in records. Small enough that a
#: point read scans at most ~2*bound frames, large enough that smooth
#: key distributions need very few pieces.
DEFAULT_MAX_ERROR_RECORDS = 16


def coord(key: bytes) -> int:
    """Numeric coordinate of a key: first 8 bytes BE, zero-padded."""
    return int.from_bytes(bytes(key[:8]).ljust(8, b"\x00"), "big")


@dataclass
class Piece:
    first_key: bytes
    last_key: bytes
    slope: float
    intercept: float
    max_error_records: int
    # Cached coord(first_key); derived, not serialised.
    first_coord: int = field(default=0, repr=False, compare=False)

    def __post_init__(self):
        self.first_coord = coord(self.first_key)

    def predict_offset(self, key: bytes) -> float:
        return self.intercept + self.slope * (coord(key) - self.first_coord)

    def to_dict(self) -> dict:
        return {
            "first_key": self.first_key.hex(),
            "last_key": self.last_key.hex(),
            "slope": self.slope,
            "intercept": self.intercept,
            "max_error_records": self.max_error_records,
        }

    @classmethod
    def from_dict(cls, payload: dict) -> "Piece":
        try:
            return cls(
                first_key=bytes.fromhex(payload["first_key"]),
                last_key=bytes.fromhex(payload["last_key"]),
                slope=float(payload["slope"]),
                intercept=float(payload["intercept"]),
                max_error_records=int(payload["max_error_records"]),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError("corrupt learned index piece in segment footer") from exc


class LearnedIndex:
    """Piecewise-linear ``coord(key) -> frame offset`` model."""

    __slots__ = ("pieces", "_last_keys")

    def __init__(self, pieces: list[Piece] | None = None):
        self.pieces: list[Piece] = list(pieces or [])
        self._last_keys = [p.last_key for p in self.pieces]

    def __len__(self) -> int:
        return len(self.pieces)

    # -- construction -----------------------------------------------------

    @classmethod
    def build(
        cls,
        pairs: list[tuple[bytes, int]],
        max_error_records: int = DEFAULT_MAX_ERROR_RECORDS,
    ) -> "LearnedIndex":
        """Build from sorted ``(key, frame_offset)`` pairs.

        ``pairs`` must be sorted by key ascending with strictly
        increasing offsets (one frame per key, as sealed segments
        guarantee). Every resulting piece honours the error bound
        described in the module docstring.
        """
        if max_error_records < 1:
            raise ValueError("max_error_records must be >= 1")
        n = len(pairs)
        if n == 0:
            return cls([])
        keys = [k for k, _ in pairs]
        offsets = [o for _, o in pairs]
        coords = [coord(k) for k in keys]

        pieces: list[Piece] = []
        start = 0
        while start < n:
            end = cls._extend_piece(keys, offsets, coords, start, max_error_records)
            pieces.append(cls._make_piece(keys, offsets, coords, start, end))
            start = end + 1
        return cls(pieces)

    @staticmethod
    def _fit(offsets, coords, start: int, end: int) -> tuple[float, float]:
        """(slope, intercept) for piece [start..end], relative form."""
        span_coord = coords[end] - coords[start]
        if span_coord <= 0:
            # Identical coordinates: predict the middle frame.
            return 0.0, (offsets[start] + offsets[end]) / 2.0
        slope = (offsets[end] - offsets[start]) / span_coord
        return slope, float(offsets[start])

    @staticmethod
    def _piece_error(offsets, coords, start: int, end: int) -> int:
        """Measured max |predicted frame index - true index| in piece."""
        slope, intercept = LearnedIndex._fit(offsets, coords, start, end)
        base_coord = coords[start]
        worst = 0
        # Predicted offsets are monotonic in i (slope >= 0, coords
        # non-decreasing), so a single forward pointer finds the frame
        # index at-or-before each prediction in amortised O(1).
        j = start
        for i in range(start, end + 1):
            predicted = intercept + slope * (coords[i] - base_coord)
            while j + 1 <= end and offsets[j + 1] <= predicted:
                j += 1
            while j > start and offsets[j] > predicted:
                j -= 1
            err = abs(j - i)
            if err > worst:
                worst = err
        return worst

    @classmethod
    def _extend_piece(cls, keys, offsets, coords, start, bound) -> int:
        """Largest end >= start such that piece [start..end] fits bound.

        Feasibility is not perfectly monotonic in ``end`` (the model
        refits its endpoints), so binary search may return a slightly
        shorter piece than optimal — never an infeasible one, because
        the returned end is always verified. A 1- or 2-key piece is
        always feasible for bound >= 1, so progress is guaranteed.
        """
        n = len(keys)
        if start >= n - 1:
            return n - 1
        # Exponential probe for an upper bound, then binary search.
        lo = start + 1  # known feasible (2 keys, error <= 1 <= bound)
        step = 1
        hi = None
        while True:
            cand = min(n - 1, lo + step)
            if cls._piece_error(offsets, coords, start, cand) <= bound:
                lo = cand
                if cand == n - 1:
                    return lo
                step *= 2
            else:
                hi = cand
                break
        while hi - lo > 1:
            mid = (lo + hi) // 2
            if cls._piece_error(offsets, coords, start, mid) <= bound:
                lo = mid
            else:
                hi = mid
        return lo

    @classmethod
    def _make_piece(cls, keys, offsets, coords, start, end) -> Piece:
        slope, intercept = cls._fit(offsets, coords, start, end)
        return Piece(
            first_key=keys[start],
            last_key=keys[end],
            slope=slope,
            intercept=intercept,
            max_error_records=cls._piece_error(offsets, coords, start, end),
        )

    # -- prediction ---------------------------------------------------------

    def predict(self, key: bytes) -> tuple[int, int]:
        """Return ``(predicted_offset, error_window_records)`` for key.

        The true frame for ``key`` (if present in this segment) lies
        within ``error_window_records`` frames of the frame at-or-before
        ``predicted_offset``. For an absent key the prediction lands
        near its insertion point; callers back up by the window plus a
        small margin and scan forward until the key is passed, which
        is correct regardless of model quality.
        """
        if not self.pieces:
            return (0, 0)
        idx = bisect.bisect_left(self._last_keys, key)
        if idx >= len(self.pieces):
            idx = len(self.pieces) - 1
        piece = self.pieces[idx]
        predicted = piece.predict_offset(key)
        return (max(0, int(predicted)), piece.max_error_records)

    # -- serialisation ------------------------------------------------------

    def to_dict(self) -> list[dict]:
        """Footer ``learned`` list (JSON-serialisable)."""
        return [p.to_dict() for p in self.pieces]

    @classmethod
    def from_dict(cls, payload: list) -> "LearnedIndex":
        if not isinstance(payload, list):
            raise ValueError("corrupt learned index in segment footer")
        return cls([Piece.from_dict(item) for item in payload])

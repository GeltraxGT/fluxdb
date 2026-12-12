"""Bloom filter for FluxDB segments.

Double hashing from the two halves of ``sha256(key)``:

    h1 = int.from_bytes(digest[:16], "big")
    h2 = int.from_bytes(digest[16:], "big") | 1   # odd, never zero
    position_i = (h1 + i * h2) % bits            for i in range(hashes)

Sizing: ``bits = ceil(expected_keys * bits_per_key)`` (with a small
floor so an empty/tiny segment still gets a usable filter) and
``hashes = round(bits_per_key * ln 2)`` clamped to ``1..16`` — the
standard optimum for the given bits-per-key budget.

Guarantees: no false negatives ever (every added key is always
reported present). False positives are possible; at the default
10 bits/key (k=7) the theoretical rate is ~0.8%, and the test suite
measures it on 5,000 keys against a stated <3% bound.

Serialisation is the footer dict from CONTRACT.md:
``{"bits": int, "hashes": int, "data_b64": str}``.
"""

from __future__ import annotations

import base64
import hashlib
import math

__all__ = ["BloomFilter", "hashes_for_bits_per_key"]

_MIN_BITS = 64
_MAX_HASHES = 16


def hashes_for_bits_per_key(bits_per_key: float) -> int:
    """Optimal hash count for a bits-per-key budget, clamped to 1..16."""
    if bits_per_key <= 0:
        raise ValueError("bits_per_key must be positive")
    return max(1, min(_MAX_HASHES, round(bits_per_key * math.log(2))))


class BloomFilter:
    """A classic Bloom filter over ``bytes`` keys."""

    __slots__ = ("bits", "hashes", "_data")

    def __init__(self, bits: int, hashes: int, data: bytearray | None = None):
        if bits <= 0:
            raise ValueError("bits must be positive")
        if hashes <= 0:
            raise ValueError("hashes must be positive")
        self.bits = int(bits)
        self.hashes = int(hashes)
        expected_bytes = (self.bits + 7) // 8
        if data is None:
            self._data = bytearray(expected_bytes)
        else:
            if len(data) != expected_bytes:
                raise ValueError(
                    "bloom data length %d does not match bits=%d"
                    % (len(data), self.bits)
                )
            self._data = bytearray(data)

    # -- construction -----------------------------------------------------

    @classmethod
    def for_capacity(cls, expected_keys: int, bits_per_key: float = 10) -> "BloomFilter":
        """Size a filter for ``expected_keys`` at ``bits_per_key`` each."""
        if expected_keys < 0:
            raise ValueError("expected_keys must be >= 0")
        bits = max(_MIN_BITS, math.ceil(expected_keys * bits_per_key))
        return cls(bits=bits, hashes=hashes_for_bits_per_key(bits_per_key))

    # -- core operations --------------------------------------------------

    def _walk(self, key: bytes) -> tuple[int, int]:
        """(first_position, step) for double hashing of key."""
        digest = hashlib.sha256(key).digest()
        h1 = int.from_bytes(digest[:16], "big")
        h2 = int.from_bytes(digest[16:], "big") | 1
        bits = self.bits
        # step fallback avoids a degenerate all-same-position walk.
        return h1 % bits, h2 % bits or 1

    def add(self, key: bytes) -> None:
        if not isinstance(key, (bytes, bytearray)):
            raise TypeError("bloom keys must be bytes")
        data = self._data
        bits = self.bits
        pos, step = self._walk(bytes(key))
        for _ in range(self.hashes):
            data[pos >> 3] |= 1 << (pos & 7)
            pos += step
            if pos >= bits:
                pos %= bits

    def __contains__(self, key: bytes) -> bool:
        if not isinstance(key, (bytes, bytearray)):
            raise TypeError("bloom keys must be bytes")
        data = self._data
        bits = self.bits
        pos, step = self._walk(bytes(key))
        for _ in range(self.hashes):
            if not (data[pos >> 3] >> (pos & 7)) & 1:
                return False
            pos += step
            if pos >= bits:
                pos %= bits
        return True

    def contains(self, key: bytes) -> bool:
        return key in self

    # -- serialisation ----------------------------------------------------

    def to_dict(self) -> dict:
        """Footer dict: ``{bits, hashes, data_b64}`` (JSON-serialisable)."""
        return {
            "bits": self.bits,
            "hashes": self.hashes,
            "data_b64": base64.b64encode(bytes(self._data)).decode("ascii"),
        }

    @classmethod
    def from_dict(cls, payload: dict) -> "BloomFilter":
        try:
            bits = int(payload["bits"])
            hashes = int(payload["hashes"])
            data = base64.b64decode(payload["data_b64"], validate=True)
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError("corrupt bloom filter in segment footer") from exc
        return cls(bits=bits, hashes=hashes, data=bytearray(data))

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        return "BloomFilter(bits=%d, hashes=%d)" % (self.bits, self.hashes)

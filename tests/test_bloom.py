"""Bloom filter: no false negatives, measured FP rate, sizing, serde."""

import json
import unittest

from fluxdb.bloom import BloomFilter, hashes_for_bits_per_key


class BloomSizingTest(unittest.TestCase):
    def test_hash_count_from_bits_per_key(self):
        self.assertEqual(hashes_for_bits_per_key(10), 7)  # round(10*ln2)
        self.assertEqual(hashes_for_bits_per_key(1), 1)
        self.assertEqual(hashes_for_bits_per_key(20), 14)

    def test_hash_count_clamped(self):
        self.assertEqual(hashes_for_bits_per_key(100), 16)
        self.assertEqual(hashes_for_bits_per_key(0.1), 1)

    def test_bits_sizing(self):
        bf = BloomFilter.for_capacity(1000, bits_per_key=10)
        self.assertEqual(bf.bits, 10000)
        self.assertEqual(bf.hashes, 7)

    def test_empty_capacity_still_usable(self):
        bf = BloomFilter.for_capacity(0, bits_per_key=10)
        self.assertGreater(bf.bits, 0)
        self.assertNotIn(b"anything", bf)
        bf.add(b"anything")
        self.assertIn(b"anything", bf)


class BloomMembershipTest(unittest.TestCase):
    def test_no_false_negatives(self):
        keys = [("key-%05d" % i).encode() for i in range(5000)]
        bf = BloomFilter.for_capacity(len(keys), bits_per_key=10)
        for key in keys:
            bf.add(key)
        for key in keys:
            self.assertIn(key, bf)

    def test_measured_false_positive_rate_within_bound(self):
        # Stated bound: at 10 bits/key with 5,000 inserted keys, the
        # measured false-positive rate over 5,000 absent keys is < 3%
        # (theory ~0.8%). Keys are fixed, so this is deterministic.
        inserted = [("present-%05d" % i).encode() for i in range(5000)]
        absent = [("absent-%05d" % i).encode() for i in range(5000)]
        bf = BloomFilter.for_capacity(len(inserted), bits_per_key=10)
        for key in inserted:
            bf.add(key)
        false_positives = sum(1 for key in absent if key in bf)
        rate = false_positives / len(absent)
        self.assertLess(
            rate,
            0.03,
            "FP rate %.4f (%d/%d) exceeds stated 3%% bound"
            % (rate, false_positives, len(absent)),
        )

    def test_binary_and_empty_keys(self):
        bf = BloomFilter.for_capacity(10, bits_per_key=10)
        for key in (b"", b"\x00\x00", b"\xff" * 64, "héllo".encode("utf-8")):
            bf.add(key)
            self.assertIn(key, bf)

    def test_rejects_non_bytes(self):
        bf = BloomFilter.for_capacity(10)
        with self.assertRaises(TypeError):
            bf.add("string-key")


class BloomSerialisationTest(unittest.TestCase):
    def test_footer_dict_round_trip(self):
        keys = [("k%d" % i).encode() for i in range(500)]
        bf = BloomFilter.for_capacity(len(keys), bits_per_key=10)
        for key in keys:
            bf.add(key)
        payload = bf.to_dict()
        self.assertEqual(set(payload), {"bits", "hashes", "data_b64"})
        # Must survive JSON (it lives in the segment footer).
        restored = BloomFilter.from_dict(json.loads(json.dumps(payload)))
        self.assertEqual(restored.bits, bf.bits)
        self.assertEqual(restored.hashes, bf.hashes)
        for key in keys:
            self.assertIn(key, restored)

    def test_corrupt_dict_raises(self):
        with self.assertRaises(ValueError):
            BloomFilter.from_dict({"bits": 64, "hashes": 7, "data_b64": "!!!"})
        with self.assertRaises(ValueError):
            BloomFilter.from_dict({"bits": 64})


if __name__ == "__main__":
    unittest.main()

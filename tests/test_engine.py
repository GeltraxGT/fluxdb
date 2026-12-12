"""Engine CRUD/scan/persistence/stats + learned-index correctness."""

import json
import os
import random
import tempfile
import unittest

from fluxdb import FluxDB
from fluxdb.learned import LearnedIndex, coord


class EngineTestBase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self._tmp.name, "db")
        self.db = FluxDB(self.path)

    def tearDown(self):
        self.db.close()
        self._tmp.cleanup()

    def reopen(self, **kwargs):
        self.db.close()
        self.db = FluxDB(self.path, **kwargs)
        return self.db


class CrudTest(EngineTestBase):
    def test_put_get(self):
        self.db.put("a", "1")
        self.assertEqual(self.db.get("a"), b"1")
        self.assertIsNone(self.db.get("missing"))

    def test_overwrite_newest_wins(self):
        self.db.put("k", "v1")
        self.db.flush()
        self.db.put("k", "v2")
        self.assertEqual(self.db.get("k"), b"v2")
        self.db.flush()
        self.assertEqual(self.db.get("k"), b"v2")

    def test_delete(self):
        self.db.put("k", "v")
        self.db.flush()
        self.db.delete("k")
        self.assertIsNone(self.db.get("k"))
        self.db.flush()  # tombstone segment shadows the put segment
        self.assertIsNone(self.db.get("k"))
        self.db.put("k", "back")
        self.assertEqual(self.db.get("k"), b"back")

    def test_delete_absent_key(self):
        self.db.delete("never-existed")
        self.assertIsNone(self.db.get("never-existed"))
        self.db.flush()
        self.assertIsNone(self.db.get("never-existed"))

    def test_str_and_bytes_keys_are_the_same(self):
        self.db.put("héllo", "wörld")
        self.assertEqual(self.db.get("héllo".encode("utf-8")), "wörld".encode("utf-8"))
        self.db.put(b"raw\x00key", b"\xff\xfe")
        self.assertEqual(self.db.get(b"raw\x00key"), b"\xff\xfe")

    def test_empty_value_is_not_missing(self):
        self.db.put("empty", "")
        self.assertEqual(self.db.get("empty"), b"")
        self.db.flush()
        self.assertEqual(self.db.get("empty"), b"")

    def test_large_value(self):
        value = b"x" * (256 * 1024)
        self.db.put("big", value)
        self.db.flush()
        self.assertEqual(self.db.get("big"), value)

    def test_key_too_long_raises(self):
        with self.assertRaises(ValueError):
            self.db.put(b"k" * 65536, b"v")

    def test_bad_types_raise(self):
        with self.assertRaises(TypeError):
            self.db.put(123, "v")
        with self.assertRaises(TypeError):
            self.db.put("k", 123)

    def test_closed_db_raises_and_close_is_idempotent(self):
        self.db.put("a", "1")
        self.db.close()
        self.db.close()
        with self.assertRaises(ValueError):
            self.db.get("a")
        with self.assertRaises(ValueError):
            self.db.put("b", "2")
        # tearDown closes again; reopen so it has a live handle.
        self.db = FluxDB(self.path)
        self.assertEqual(self.db.get("a"), b"1")


class ScanTest(EngineTestBase):
    def setUp(self):
        super().setUp()
        for i in range(20):
            self.db.put("k%02d" % i, "v%d" % i)
        self.db.flush()
        self.db.put("k05", "new5")  # overwrite in memtable
        self.db.delete("k07")  # tombstone in memtable
        self.db.put("k20", "v20")

    def test_scan_sorted_newest_wins_tombstones_suppressed(self):
        items = list(self.db.scan())
        keys = [k for k, _ in items]
        self.assertEqual(keys, sorted(keys))
        as_dict = dict(items)
        self.assertEqual(as_dict[b"k05"], b"new5")
        self.assertNotIn(b"k07", as_dict)
        self.assertEqual(len(items), 20)  # 21 keys - 1 deleted

    def test_scan_bounds_are_start_inclusive_end_exclusive(self):
        items = list(self.db.scan("k03", "k06"))
        self.assertEqual([k for k, _ in items], [b"k03", b"k04", b"k05"])
        self.assertEqual([k for k, _ in self.db.scan(end="k02")], [b"k00", b"k01"])
        self.assertEqual([k for k, _ in self.db.scan(start="k19")], [b"k19", b"k20"])
        self.assertEqual(list(self.db.scan("k06", "k06")), [])
        self.assertEqual(list(self.db.scan("k10", "k02")), [])

    def test_scan_empty_db(self):
        with tempfile.TemporaryDirectory() as tmp:
            with FluxDB(os.path.join(tmp, "empty")) as db:
                self.assertEqual(list(db.scan()), [])
                self.assertIsNone(db.get("x"))


class PersistenceTest(EngineTestBase):
    def test_reopen_recovers_memtable_and_segments(self):
        self.db.put("sealed", "1")
        self.db.flush()
        self.db.put("unsealed", "2")
        self.db.delete("sealed")
        self.reopen()
        self.assertIsNone(self.db.get("sealed"))
        self.assertEqual(self.db.get("unsealed"), b"2")
        self.assertEqual(self.db.stats()["segment_count"], 1)
        self.assertEqual(self.db.stats()["memtable_records"], 2)

    def test_context_manager(self):
        path = os.path.join(self._tmp.name, "ctxdb")
        with FluxDB(path) as db:
            db.put("a", "1")
        with FluxDB(path) as db:
            self.assertEqual(db.get("a"), b"1")

    def test_auto_flush_by_records(self):
        self.reopen(flush_records=10)
        for i in range(25):
            self.db.put("k%02d" % i, "v")
        stats = self.db.stats()
        self.assertEqual(stats["segment_count"], 2)
        self.assertEqual(stats["memtable_records"], 5)
        self.assertEqual(len(list(self.db.scan())), 25)

    def test_auto_flush_by_bytes(self):
        self.reopen(flush_records=100000, flush_bytes=512)
        for i in range(10):
            self.db.put("k%d" % i, "x" * 200)
        self.assertGreaterEqual(self.db.stats()["segment_count"], 1)

    def test_flush_empty_memtable_is_noop(self):
        self.db.flush()
        self.assertEqual(self.db.stats()["segment_count"], 0)
        self.db.put("a", "1")
        self.db.flush()
        self.db.flush()
        self.assertEqual(self.db.stats()["segment_count"], 1)


class StatsTest(EngineTestBase):
    def test_stats_shape_and_json_serialisable(self):
        for i in range(50):
            self.db.put("k%02d" % i, "v%d" % i)
        self.db.flush()
        self.db.put("k00", "new")
        self.db.delete("k01")
        self.db.get("k10")
        self.db.get("absent")
        list(self.db.scan())
        stats = self.db.stats()
        json.dumps(stats)  # must not raise
        for key in (
            "path", "segments", "segment_count", "memtable_records",
            "live_records_estimate", "total_bytes_on_disk", "puts",
            "gets", "deletes", "scans", "bloom_probes", "bloom_skips",
            "compactions", "bytes_compacted",
        ):
            self.assertIn(key, stats)
        self.assertEqual(stats["segment_count"], 1)
        self.assertEqual(stats["memtable_records"], 2)
        self.assertEqual(stats["live_records_estimate"], 49)
        self.assertEqual(stats["puts"], 51)
        self.assertEqual(stats["deletes"], 1)
        self.assertEqual(stats["gets"], 2)
        self.assertEqual(stats["scans"], 1)
        self.assertGreater(stats["total_bytes_on_disk"], 0)
        seg = stats["segments"][0]
        for key in (
            "id", "records", "bytes", "min_key", "max_key", "created_ms",
            "temperature", "heat", "bloom_bits", "index_pieces",
        ):
            self.assertIn(key, seg)
        self.assertEqual(seg["records"], 50)
        self.assertEqual(bytes.fromhex(seg["min_key"]), b"k00")
        self.assertEqual(bytes.fromhex(seg["max_key"]), b"k49")
        self.assertGreater(seg["bloom_bits"], 0)
        self.assertGreaterEqual(seg["index_pieces"], 1)

    def test_bloom_skip_counted_for_absent_key(self):
        self.db.put("present", "1")
        self.db.flush()
        before = self.db.stats()
        self.assertIsNone(self.db.get("absent-key"))
        after = self.db.stats()
        self.assertEqual(after["bloom_probes"], before["bloom_probes"] + 1)
        # A false positive would probe data instead of skipping; with
        # one key in the filter that is very unlikely but not
        # impossible in principle — the deterministic hash makes this
        # exact for this key, verified by running the suite.
        self.assertEqual(after["bloom_skips"], before["bloom_skips"] + 1)

    def test_heat_increments_on_segment_probe(self):
        for i in range(100):
            self.db.put("k%03d" % i, "v")
        self.db.flush()
        heat_before = self.db.stats()["segments"][0]["heat"]
        self.assertEqual(self.db.get("k050"), b"v")
        heat_after = self.db.stats()["segments"][0]["heat"]
        self.assertGreater(heat_after, heat_before)


class LearnedIndexTest(unittest.TestCase):
    def test_coord_padding_and_monotonicity(self):
        self.assertEqual(coord(b""), 0)
        self.assertEqual(coord(b"a"), coord(b"a\x00"))
        keys = [b"a", b"aa", b"ab", b"b", b"user:00000001", b"user:00000002"]
        coords = [coord(k) for k in sorted(keys)]
        self.assertEqual(coords, sorted(coords))

    def test_prediction_error_bound_holds(self):
        # Skewed keys: exponential spacing in coordinate space.
        pairs = []
        offset = 40
        for i in range(2000):
            key = ("k%08d" % (i * i)).encode()
            pairs.append((key, offset))
            offset += 30 + (i % 7)
        index = LearnedIndex.build(pairs, max_error_records=16)
        offsets = [o for _, o in pairs]
        for i, (key, true_offset) in enumerate(pairs):
            predicted, window = index.predict(key)
            self.assertLessEqual(window, 16)
            # Frame index at-or-before the prediction is within window.
            import bisect

            j = bisect.bisect_right(offsets, predicted) - 1
            self.assertLessEqual(abs(j - i), window, "key %r" % key)

    def test_identical_prefix_keys_split_by_range(self):
        # All keys share the 8-byte prefix "user:000" -> one coordinate.
        pairs = [(("user:%08d" % i).encode(), 40 + i * 32) for i in range(1000)]
        index = LearnedIndex.build(pairs, max_error_records=16)
        self.assertGreater(len(index), 1)
        for piece in index.pieces:
            self.assertLessEqual(piece.max_error_records, 16)

    def test_serde_round_trip_predicts_identically(self):
        pairs = [(("key-%05d" % i).encode(), 40 + i * 41) for i in range(500)]
        index = LearnedIndex.build(pairs)
        restored = LearnedIndex.from_dict(json.loads(json.dumps(index.to_dict())))
        for key, _ in pairs[::37]:
            self.assertEqual(index.predict(key), restored.predict(key))

    def test_empty_index(self):
        index = LearnedIndex.build([])
        self.assertEqual(len(index), 0)
        self.assertEqual(index.predict(b"x"), (0, 0))


class SkewedKeysEngineTest(EngineTestBase):
    def test_reads_correct_on_skewed_and_shared_prefix_keys(self):
        self.reopen(flush_records=100000)  # one big segment, no auto-flush
        # Shared 8-byte prefix (identical coords) + a skewed tail.
        expected = {}
        for i in range(3000):
            key = "user:%08d" % i
            expected[key] = "v%d" % i
        for i in range(500):
            key = "zz%08d" % (i * i)
            expected[key] = "z%d" % i
        for key, value in expected.items():
            self.db.put(key, value)
        self.db.flush()
        self.assertEqual(self.db.stats()["segment_count"], 1)
        for key, value in expected.items():
            self.assertEqual(self.db.get(key), value.encode(), key)
        # Absent keys interleaved with present ones must miss cleanly.
        for i in range(0, 3000, 101):
            self.assertIsNone(self.db.get("user:%08d" % (i + 5000)))
            self.assertIsNone(self.db.get("user:%08dx" % i))
        self.assertIsNone(self.db.get("user:"))
        self.assertIsNone(self.db.get("zzzzzzzz"))


class RandomModelTest(EngineTestBase):
    def test_random_workload_matches_dict_model(self):
        rng = random.Random(20261212)
        model = {}
        keys = ["key-%03d" % i for i in range(120)]
        for step in range(1500):
            op = rng.random()
            key = rng.choice(keys)
            if op < 0.55:
                value = "v%d" % step
                self.db.put(key, value)
                model[key] = value.encode()
            elif op < 0.70:
                self.db.delete(key)
                model.pop(key, None)
            elif op < 0.80:
                self.db.flush()
            elif op < 0.90:
                self.db.compact(force=rng.random() < 0.5)
            else:
                self.assertEqual(self.db.get(key), model.get(key))
            if step % 300 == 299:
                self.reopen()
                self.assertEqual(dict(self.db.scan()), {k.encode(): v for k, v in model.items()})
        self.assertEqual(dict(self.db.scan()), {k.encode(): v for k, v in model.items()})
        for key in keys:
            self.assertEqual(self.db.get(key), model.get(key))


if __name__ == "__main__":
    unittest.main()

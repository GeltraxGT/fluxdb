"""Flux compaction: policy selection, tombstone rules, correctness."""

import math
import os
import tempfile
import unittest

from fluxdb import FluxDB
from fluxdb.engine import choose_compaction, overlap_ratio, segment_temperature

NOW = 1_800_000_000_000
HOUR_MS = 3600 * 1000


def meta(seg_id, lo, hi, created_ms, heat=0.0):
    return {
        "id": seg_id,
        "min_key": lo.encode() if lo is not None else None,
        "max_key": hi.encode() if hi is not None else None,
        "created_ms": created_ms,
        "heat": heat,
        "records": 100,
        "bytes": 4096,
    }


class PolicyTest(unittest.TestCase):
    def test_temperature_decays_and_heat_adds(self):
        fresh = segment_temperature(NOW, 0.0, NOW, 3600.0)
        self.assertAlmostEqual(fresh, 1.0)
        one_tau_old = segment_temperature(NOW - HOUR_MS, 0.0, NOW, 3600.0)
        self.assertAlmostEqual(one_tau_old, math.exp(-1.0))
        hot_old = segment_temperature(NOW - HOUR_MS, 5.0, NOW, 3600.0)
        self.assertAlmostEqual(hot_old, math.exp(-1.0) + 1.0)  # heat capped at 1

    def test_overlap_ratio(self):
        self.assertEqual(overlap_ratio(b"a", b"z", b"a", b"z"), 1.0)
        self.assertEqual(overlap_ratio(b"a", b"c", b"x", b"z"), 0.0)
        # Smaller range fully inside the larger -> 1.0.
        self.assertEqual(overlap_ratio(b"a", b"z", b"m", b"n"), 1.0)
        partial = overlap_ratio(b"a", b"m", b"g", b"z")
        self.assertGreater(partial, 0.0)
        self.assertLess(partial, 1.0)

    def test_policy_picks_hot_overlapping_over_cold(self):
        # Two adjacent candidate pairs: (1,2) cold, (2,3)... construct
        # four segments so the pairs are (1,2) cold+overlapping and
        # (3,4) hot+overlapping, with (2,3) disjoint.
        segments = [
            meta(1, "a", "m", NOW - 100 * HOUR_MS, heat=0.0),
            meta(2, "a", "m", NOW - 100 * HOUR_MS, heat=0.0),
            meta(3, "n", "z", NOW, heat=1.0),
            meta(4, "n", "z", NOW, heat=1.0),
        ]
        plan = choose_compaction(segments, NOW, decay_tau_s=3600.0)
        self.assertEqual(plan["merged_ids"], [3, 4])
        self.assertGreaterEqual(plan["score"], 0.25)

    def test_policy_leaves_cold_segments_alone(self):
        segments = [
            meta(1, "a", "z", NOW - 100 * HOUR_MS, heat=0.0),
            meta(2, "a", "z", NOW - 100 * HOUR_MS, heat=0.0),
        ]
        plan = choose_compaction(segments, NOW, decay_tau_s=3600.0)
        self.assertEqual(plan["indices"], [])
        self.assertIn("below threshold", plan["reason"])

    def test_policy_disjoint_ranges_do_not_merge(self):
        segments = [
            meta(1, "a", "c", NOW, heat=1.0),
            meta(2, "x", "z", NOW, heat=1.0),
        ]
        plan = choose_compaction(segments, NOW, decay_tau_s=3600.0)
        self.assertEqual(plan["indices"], [])

    def test_policy_heat_can_rescue_old_segments(self):
        segments = [
            meta(1, "a", "z", NOW - 100 * HOUR_MS, heat=1.0),
            meta(2, "a", "z", NOW - 100 * HOUR_MS, heat=1.0),
        ]
        plan = choose_compaction(segments, NOW, decay_tau_s=3600.0)
        self.assertEqual(plan["merged_ids"], [1, 2])

    def test_policy_force_merges_all(self):
        segments = [meta(i, "a", "z", NOW - 100 * HOUR_MS) for i in (1, 2, 3)]
        plan = choose_compaction(segments, NOW, decay_tau_s=3600.0, force=True)
        self.assertEqual(plan["merged_ids"], [1, 2, 3])
        plan = choose_compaction([], NOW, decay_tau_s=3600.0, force=True)
        self.assertEqual(plan["indices"], [])


class CompactionTestBase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self._tmp.name, "db")
        self.db = FluxDB(self.path)

    def tearDown(self):
        self.db.close()
        self._tmp.cleanup()

    def flush_items(self, items):
        for key, value in items:
            if value is None:
                self.db.delete(key)
            else:
                self.db.put(key, value)
        self.db.flush()


class CompactionCorrectnessTest(CompactionTestBase):
    def test_newest_wins_and_stale_versions_reclaimed(self):
        self.flush_items([("k%02d" % i, "old%d" % i) for i in range(50)])
        self.flush_items([("k%02d" % i, "new%d" % i) for i in range(25)])
        report = self.db.compact(force=True)
        self.assertEqual(report["records_in"], 75)
        self.assertEqual(report["records_out"], 50)
        self.assertEqual(self.db.stats()["segment_count"], 1)
        for i in range(25):
            self.assertEqual(self.db.get("k%02d" % i), ("new%d" % i).encode())
        for i in range(25, 50):
            self.assertEqual(self.db.get("k%02d" % i), ("old%d" % i).encode())

    def test_report_shape(self):
        self.flush_items([("a", "1"), ("b", "2")])
        self.flush_items([("a", "3")])
        report = self.db.compact(force=True)
        self.assertEqual(
            set(report),
            {
                "merged_ids", "new_segment_id", "records_in", "records_out",
                "bytes_in", "bytes_out", "dropped_tombstones", "reason",
            },
        )
        self.assertEqual(report["merged_ids"], [1, 2])
        self.assertIsNotNone(report["new_segment_id"])
        self.assertGreater(report["bytes_in"], 0)
        self.assertGreater(report["bytes_out"], 0)
        stats = self.db.stats()
        self.assertEqual(stats["compactions"], 1)
        self.assertEqual(stats["bytes_compacted"], report["bytes_in"])

    def test_noop_reports(self):
        report = self.db.compact()
        self.assertEqual(report["merged_ids"], [])
        self.assertIsNone(report["new_segment_id"])
        self.flush_items([("a", "1")])
        report = self.db.compact()  # one segment, unforced
        self.assertEqual(report["merged_ids"], [])
        self.assertIn("fewer than two", report["reason"])

    def test_unforced_compact_merges_fresh_overlapping(self):
        self.flush_items([("k%02d" % i, "v1") for i in range(50)])
        self.flush_items([("k%02d" % i, "v2") for i in range(50)])
        report = self.db.compact()
        self.assertEqual(len(report["merged_ids"]), 2)
        self.assertEqual(self.db.get("k10"), b"v2")
        self.assertEqual(self.db.stats()["segment_count"], 1)

    def test_compaction_preserves_data_across_reopen(self):
        for round_no in range(5):
            self.flush_items(
                [("k%02d" % i, "r%d" % round_no) for i in range(round_no * 10, round_no * 10 + 30)]
            )
        self.db.compact(force=True)
        self.db.close()
        self.db = FluxDB(self.path)
        self.assertEqual(len(list(self.db.scan())), 70)
        self.assertEqual(self.db.get("k00"), b"r0")
        self.assertEqual(self.db.get("k69"), b"r4")


class TombstoneRuleTest(CompactionTestBase):
    def test_tombstone_dropped_when_merging_all(self):
        self.flush_items([("k", "v1"), ("a", "1")])
        self.flush_items([("k", None), ("b", "2")])
        report = self.db.compact(force=True)
        self.assertEqual(report["dropped_tombstones"], 1)
        self.assertEqual(report["records_out"], 2)  # a, b only
        self.assertIsNone(self.db.get("k"))

    def test_tombstone_dropped_when_merging_oldest_prefix(self):
        # Only two segments; unforced merge of both is the oldest
        # prefix, so the tombstone has nothing older to shadow.
        self.flush_items([("k", "v1"), ("a", "1")])
        self.flush_items([("k", None), ("a", "2")])
        report = self.db.compact()
        self.assertEqual(len(report["merged_ids"]), 2)
        self.assertEqual(report["dropped_tombstones"], 1)
        self.assertIsNone(self.db.get("k"))

    def test_tombstone_kept_on_partial_merge_no_resurrection(self):
        # seg1 (oldest) holds k=v1. seg2 holds the tombstone for k.
        # seg3 is hot and overlaps seg2, so flux compaction merges
        # (2,3) — NOT the oldest prefix. The tombstone must survive
        # the merge or k=v1 would resurrect from seg1.
        self.flush_items([("a", "1"), ("k", "v1")])
        self.flush_items([("b", "2"), ("k", None)])
        self.flush_items([("b", "3"), ("c", "3")])
        # Age seg1 and cool it so pair (2,3) wins the policy.
        # (White-box: policy itself is unit-tested purely above.)
        oldest = self.db._segments[0]
        oldest.created_ms -= 100 * HOUR_MS
        oldest.heat = 0.0
        for seg in self.db._segments[1:]:
            seg.heat = 1.0
        report = self.db.compact()
        self.assertEqual(report["merged_ids"], [2, 3])
        self.assertEqual(report["dropped_tombstones"], 0)
        self.assertIsNone(self.db.get("k"))  # not resurrected
        self.assertEqual(self.db.get("b"), b"3")
        self.assertEqual(self.db.get("a"), b"1")
        # A later full merge can finally drop the tombstone.
        report = self.db.compact(force=True)
        self.assertEqual(report["dropped_tombstones"], 1)
        self.assertIsNone(self.db.get("k"))
        self.assertEqual(dict(self.db.scan()), {b"a": b"1", b"b": b"3", b"c": b"3"})

    def test_force_single_segment_reclaims_tombstones(self):
        self.flush_items([("a", "1"), ("k", None)])
        report = self.db.compact(force=True)
        self.assertEqual(report["dropped_tombstones"], 1)
        self.assertEqual(report["records_out"], 1)
        self.assertIsNone(self.db.get("k"))

    def test_merge_to_empty_removes_segments(self):
        self.flush_items([("k", "v1")])
        self.flush_items([("k", None)])
        report = self.db.compact(force=True)
        self.assertEqual(report["records_out"], 0)
        self.assertIsNone(report["new_segment_id"])
        self.assertEqual(self.db.stats()["segment_count"], 0)
        self.assertIsNone(self.db.get("k"))
        # Still works afterwards, including across reopen.
        self.db.put("fresh", "1")
        self.db.close()
        self.db = FluxDB(self.path)
        self.assertEqual(self.db.get("fresh"), b"1")
        self.assertIsNone(self.db.get("k"))


if __name__ == "__main__":
    unittest.main()

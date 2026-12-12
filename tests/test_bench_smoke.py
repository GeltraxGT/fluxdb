"""Benchmark smoke tests.

The engine (Slice A) may not be present in this clone, so the full
benchmark is exercised with a fake engine injected through
run_benchmark(flux_factory=...). That covers the workload drivers, the
SQLite side, the results schema and the markdown rendering. When the
real engine is available, an additional tiny end-to-end run checks it
against the same schema.
"""

import importlib.util
import json
import os
import unittest

_BENCH_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "benchmark", "bench.py",
)
_spec = importlib.util.spec_from_file_location("fluxdb_bench", _BENCH_PATH)
bench = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(bench)

WORKLOAD_NAMES = [
    "sequential-write",
    "random-overwrite",
    "point-read-hit",
    "point-read-miss",
    "range-scan",
]


class FakeFluxDB:
    """Dict-backed engine stand-in; writes a dummy file so disk-byte
    accounting has something to measure."""

    def __init__(self, path, sync=True):
        self.path = path
        self.sync = sync
        self.store = {}
        os.makedirs(path, exist_ok=True)

    @staticmethod
    def _b(x):
        return x.encode() if isinstance(x, str) else bytes(x)

    def put(self, key, value):
        self.store[self._b(key)] = self._b(value)

    def get(self, key):
        return self.store.get(self._b(key))

    def delete(self, key):
        self.store.pop(self._b(key), None)

    def scan(self, start=None, end=None):
        lo = self._b(start) if start is not None else None
        hi = self._b(end) if end is not None else None
        for key in sorted(self.store):
            if lo is not None and key < lo:
                continue
            if hi is not None and key >= hi:
                continue
            yield key, self.store[key]

    def flush(self):
        with open(os.path.join(self.path, "seg-000001.flux"), "wb") as fh:
            for key in sorted(self.store):
                fh.write(key + self.store[key])

    def close(self):
        pass


def assert_schema(test, results, records, value_size, sync):
    test.assertIsInstance(results["generated_ms"], int)
    test.assertEqual(results["records"], records)
    test.assertEqual(results["value_size"], value_size)
    test.assertIs(results["sync"], sync)
    test.assertIsInstance(results["python"], str)

    test.assertEqual([w["name"] for w in results["workloads"]],
                     WORKLOAD_NAMES)
    for w in results["workloads"]:
        test.assertIsInstance(w["fluxdb_ops_s"], float)
        test.assertIsInstance(w["sqlite_ops_s"], float)
        test.assertGreater(w["fluxdb_ops_s"], 0)
        test.assertGreater(w["sqlite_ops_s"], 0)
        for field in ("fluxdb_p50_ms", "sqlite_p50_ms",
                      "fluxdb_p95_ms", "sqlite_p95_ms"):
            test.assertTrue(w[field] is None
                            or isinstance(w[field], float), field)
    for w in results["workloads"]:
        if w["name"].startswith("point-read"):
            test.assertIsNotNone(w["fluxdb_p50_ms"])
            test.assertIsNotNone(w["sqlite_p95_ms"])
            test.assertGreaterEqual(w["fluxdb_p95_ms"],
                                    w["fluxdb_p50_ms"])

    space = results["space"]
    for field in ("fluxdb_bytes", "sqlite_bytes", "live_payload_bytes"):
        test.assertIsInstance(space[field], int)
        test.assertGreater(space[field], 0)
    test.assertIsInstance(space["fluxdb_amp"], float)
    test.assertIsInstance(space["sqlite_amp"], float)
    expected_payload = records * (len(bench.make_key(0)) + value_size)
    test.assertEqual(space["live_payload_bytes"], expected_payload)

    test.assertTrue(results["caveats"])
    test.assertTrue(all(isinstance(c, str) for c in results["caveats"]))
    json.dumps(results)  # must be JSON-serialisable


class TestBenchSmoke(unittest.TestCase):
    def test_full_run_with_fake_engine(self):
        results = bench.run_benchmark(records=50, value_size=16,
                                      sync=False,
                                      flux_factory=FakeFluxDB)
        assert_schema(self, results, records=50, value_size=16, sync=False)

    def test_markdown_table(self):
        results = bench.run_benchmark(records=50, value_size=16,
                                      flux_factory=FakeFluxDB)
        md = bench.format_markdown(results)
        for name in WORKLOAD_NAMES:
            self.assertIn(name, md)
        self.assertIn("space amplification", md)
        self.assertIn("Caveats:", md)

    def test_sqlite_side_alone(self):
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            adapter = bench.SqliteAdapter(os.path.join(tmp, "t.db"),
                                          sync=False)
            try:
                runs = bench.run_workloads(adapter, records=50,
                                           value_size=16, seed=7)
                self.assertGreater(adapter.disk_bytes(), 0)
            finally:
                adapter.close()
        self.assertEqual([r["name"] for r in runs], WORKLOAD_NAMES)
        self.assertTrue(all(r["ops_s"] > 0 for r in runs))

    def test_deterministic_data(self):
        self.assertEqual(bench.make_key(3), "key-00000003")
        self.assertEqual(len(bench.make_value(3, 100)), 100)
        self.assertEqual(bench.make_value(3, 100),
                         bench.make_value(3, 100))
        self.assertNotEqual(bench.make_value(3, 100, version=0),
                            bench.make_value(3, 100, version=1))

    def test_percentile(self):
        self.assertIsNone(bench.percentile([], 50))
        self.assertEqual(bench.percentile([5.0], 95), 5.0)
        samples = [float(i) for i in range(1, 101)]
        self.assertEqual(bench.percentile(samples, 50), 50.0)
        self.assertEqual(bench.percentile(samples, 95), 95.0)

    def test_missing_engine_raises_clearly(self):
        if bench.FluxDB is not None:
            self.skipTest("real engine present")
        with self.assertRaises(RuntimeError):
            bench.run_benchmark(records=10, value_size=8)

    @unittest.skipUnless(bench.FluxDB is not None,
                         "engine (Slice A) not in this clone")
    def test_full_run_with_real_engine(self):
        results = bench.run_benchmark(records=50, value_size=16,
                                      sync=False)
        assert_schema(self, results, records=50, value_size=16, sync=False)


if __name__ == "__main__":
    unittest.main()

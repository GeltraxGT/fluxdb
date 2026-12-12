"""CLI tests. The engine (Slice A) is not required: a fake FluxDB is
injected via cli.main(argv, db_factory=...) or by patching
fluxdb.cli.FluxDB with unittest.mock.
"""

import io
import json
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest import mock

from fluxdb import cli


class FakeDB:
    """In-memory stand-in honouring the contract API used by the CLI."""

    def __init__(self, store):
        self.store = store
        self.closed = False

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

    def stats(self):
        return {"path": "fake", "segment_count": 0,
                "memtable_records": len(self.store)}

    def compact(self, force=False):
        return {"merged_ids": [], "new_segment_id": None,
                "records_in": 0, "records_out": 0, "bytes_in": 0,
                "bytes_out": 0, "dropped_tombstones": 0,
                "reason": "force" if force else "no candidate"}

    def close(self):
        self.closed = True


class CliTestCase(unittest.TestCase):
    def setUp(self):
        self.store = {}
        self.opened = []

        def factory(path):
            db = FakeDB(self.store)
            db.path = path
            self.opened.append(db)
            return db

        self.factory = factory

    def run_cli(self, argv, factory=None):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = cli.main(argv, db_factory=factory or self.factory)
        return code, out.getvalue(), err.getvalue()


class TestPutGetDel(CliTestCase):
    def test_put_then_get(self):
        code, out, _ = self.run_cli(["put", "--db", "db1", "alpha", "one"])
        self.assertEqual(code, 0)
        code, out, _ = self.run_cli(["get", "--db", "db1", "alpha"])
        self.assertEqual(code, 0)
        self.assertEqual(out, "one\n")
        # Each invocation opens (and closes) its own handle on --db path.
        self.assertEqual([db.path for db in self.opened], ["db1", "db1"])
        self.assertTrue(all(db.closed for db in self.opened))

    def test_db_before_subcommand(self):
        self.run_cli(["--db", "db1", "put", "k", "v"])
        code, out, _ = self.run_cli(["--db", "db1", "get", "k"])
        self.assertEqual((code, out), (0, "v\n"))

    def test_get_missing_exits_2(self):
        code, out, err = self.run_cli(["get", "--db", "db1", "nope"])
        self.assertEqual(code, 2)
        self.assertEqual(out, "")
        self.assertIn("nope", err)

    def test_del_then_get_missing(self):
        self.run_cli(["put", "--db", "db1", "k", "v"])
        code, _, _ = self.run_cli(["del", "--db", "db1", "k"])
        self.assertEqual(code, 0)
        code, _, _ = self.run_cli(["get", "--db", "db1", "k"])
        self.assertEqual(code, 2)

    def test_del_missing_is_ok(self):
        code, _, _ = self.run_cli(["del", "--db", "db1", "ghost"])
        self.assertEqual(code, 0)

    def test_binary_value_prints_with_replacement(self):
        self.store[b"k"] = b"\xff\xfe"
        code, out, _ = self.run_cli(["get", "--db", "db1", "k"])
        self.assertEqual(code, 0)
        self.assertIn("\ufffd", out)


class TestScanStatsCompact(CliTestCase):
    def setUp(self):
        super().setUp()
        self.store.update({b"b": b"2", b"a": b"1", b"c": b"3"})

    def test_scan_sorted_key_value_lines(self):
        code, out, _ = self.run_cli(["scan", "--db", "db1"])
        self.assertEqual(code, 0)
        self.assertEqual(out, "a=1\nb=2\nc=3\n")

    def test_scan_bounds_and_limit(self):
        code, out, _ = self.run_cli(
            ["scan", "--db", "db1", "--start", "b", "--end", "c"])
        self.assertEqual((code, out), (0, "b=2\n"))
        code, out, _ = self.run_cli(["scan", "--db", "db1", "--limit", "2"])
        self.assertEqual((code, out), (0, "a=1\nb=2\n"))

    def test_stats_prints_json(self):
        code, out, _ = self.run_cli(["stats", "--db", "db1"])
        self.assertEqual(code, 0)
        parsed = json.loads(out)
        self.assertEqual(parsed["memtable_records"], 3)

    def test_compact_prints_report_json(self):
        code, out, _ = self.run_cli(["compact", "--db", "db1", "--force"])
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(out)["reason"], "force")


class TestExitCodes(CliTestCase):
    def test_no_subcommand_is_usage_2(self):
        code, _, err = self.run_cli([])
        self.assertEqual(code, 2)
        self.assertIn("subcommand", err)

    def test_missing_db_is_usage_2(self):
        code, _, err = self.run_cli(["get", "k"])
        self.assertEqual(code, 2)
        self.assertIn("--db", err)

    def test_unknown_subcommand_is_usage_2(self):
        code, _, _ = self.run_cli(["frobnicate", "--db", "db1"])
        self.assertEqual(code, 2)

    def test_missing_argument_is_usage_2(self):
        code, _, _ = self.run_cli(["put", "--db", "db1", "only-key"])
        self.assertEqual(code, 2)

    def test_help_exits_0(self):
        code, out, _ = self.run_cli(["--help"])
        self.assertEqual(code, 0)
        self.assertIn("fluxdb", out)

    def test_engine_error_exits_1(self):
        def boom(path):
            raise OSError("disk on fire")

        code, _, err = self.run_cli(["get", "--db", "db1", "k"],
                                    factory=boom)
        self.assertEqual(code, 1)
        self.assertIn("disk on fire", err)

    def test_missing_engine_exits_1(self):
        # Without injection and without Slice A, FluxDB is None.
        with mock.patch.object(cli, "FluxDB", None):
            out, err = io.StringIO(), io.StringIO()
            with redirect_stdout(out), redirect_stderr(err):
                code = cli.main(["get", "--db", "db1", "k"])
        self.assertEqual(code, 1)
        self.assertIn("not available", err.getvalue())

    def test_patching_fluxdb_symbol(self):
        fake = FakeDB(self.store)
        with mock.patch.object(cli, "FluxDB",
                               return_value=fake) as ctor:
            self.store[b"k"] = b"v"
            out = io.StringIO()
            with redirect_stdout(out):
                code = cli.main(["get", "--db", "some/path", "k"])
        self.assertEqual(code, 0)
        self.assertEqual(out.getvalue(), "v\n")
        ctor.assert_called_once_with("some/path")
        self.assertTrue(fake.closed)


if __name__ == "__main__":
    unittest.main()

"""Recovery: torn/garbage WAL tails, crash-after-flush, corruption."""

import os
import shutil
import tempfile
import unittest

from fluxdb import FluxDB


class RecoveryTestBase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self._tmp.name, "db")
        self.db = FluxDB(self.path)  # sync=True by default

    def tearDown(self):
        self.db.close()
        self._tmp.cleanup()

    def log_path(self):
        return os.path.join(self.path, "active.log")

    def reopen(self):
        self.db.close()
        self.db = FluxDB(self.path)
        return self.db

    def seed(self, n=20):
        for i in range(n):
            self.db.put("k%02d" % i, "v%d" % i)


class TornTailTest(RecoveryTestBase):
    def test_partial_frame_tail_truncated(self):
        self.seed()
        self.db.close()
        good_size = os.path.getsize(self.log_path())
        with open(self.log_path(), "ab") as fh:
            fh.write(b"\x40\x00\x00\x00\xde\xad")  # header fragment of a torn write
        self.db = FluxDB(self.path)
        for i in range(20):
            self.assertEqual(self.db.get("k%02d" % i), ("v%d" % i).encode())
        self.assertEqual(os.path.getsize(self.log_path()), good_size)
        # Database keeps working after truncation.
        self.db.put("after", "recovery")
        self.assertEqual(self.db.get("after"), b"recovery")

    def test_garbage_tail_truncated(self):
        self.seed()
        self.db.close()
        good_size = os.path.getsize(self.log_path())
        with open(self.log_path(), "ab") as fh:
            fh.write(os.urandom(256))
        self.db = FluxDB(self.path)
        self.assertEqual(len(list(self.db.scan())), 20)
        self.assertEqual(os.path.getsize(self.log_path()), good_size)

    def test_chopped_last_frame_loses_only_that_write(self):
        # Simulate a crash mid-append: last frame is cut short. Earlier
        # acknowledged (synced) writes must survive; the torn one may go.
        self.seed()
        self.db.put("last", "torn")
        self.db.close()
        size = os.path.getsize(self.log_path())
        with open(self.log_path(), "r+b") as fh:
            fh.truncate(size - 5)
        self.db = FluxDB(self.path)
        self.assertIsNone(self.db.get("last"))
        for i in range(20):
            self.assertEqual(self.db.get("k%02d" % i), ("v%d" % i).encode())

    def test_crc_corruption_in_tail_truncates_there(self):
        self.seed()
        self.db.put("victim", "x")
        self.db.close()
        with open(self.log_path(), "r+b") as fh:
            data = bytearray(fh.read())
            data[-1] ^= 0xFF  # corrupt last frame's payload -> CRC fails
            fh.seek(0)
            fh.write(data)
        self.db = FluxDB(self.path)
        self.assertIsNone(self.db.get("victim"))
        self.assertEqual(len(list(self.db.scan())), 20)

    def test_torn_tail_after_flush_keeps_segment_and_log(self):
        self.seed()
        self.db.flush()
        self.db.put("extra", "1")
        self.db.close()
        with open(self.log_path(), "ab") as fh:
            fh.write(b"\xff" * 64)
        self.db = FluxDB(self.path)
        self.assertEqual(len(list(self.db.scan())), 21)
        self.assertEqual(self.db.get("extra"), b"1")


class CrashAfterFlushTest(RecoveryTestBase):
    def test_replaying_already_flushed_frames_is_idempotent(self):
        # Crash window: segment sealed + manifest updated, but
        # active.log not yet truncated. Simulate by restoring the
        # pre-flush log contents after a completed flush.
        self.seed(30)
        self.db.delete("k03")
        with open(self.log_path(), "rb") as fh:
            pre_flush_log = fh.read()
        self.db.flush()
        self.db.close()
        with open(self.log_path(), "wb") as fh:
            fh.write(pre_flush_log)
        self.db = FluxDB(self.path)
        self.assertEqual(len(list(self.db.scan())), 29)
        self.assertIsNone(self.db.get("k03"))
        self.assertEqual(self.db.get("k10"), b"v10")
        # New writes still win over the replayed duplicates, and a
        # later flush + reopen stays correct.
        self.db.put("k10", "newer")
        self.db.delete("k11")
        self.db.flush()
        self.reopen()
        self.assertEqual(self.db.get("k10"), b"newer")
        self.assertIsNone(self.db.get("k11"))
        self.assertEqual(len(list(self.db.scan())), 28)

    def test_orphan_segment_ignored_and_cleaned(self):
        # Crash before manifest update: a sealed segment file exists
        # that the manifest does not reference.
        self.seed()
        self.db.flush()
        segment = os.path.join(self.path, "seg-000001.flux")
        orphan = os.path.join(self.path, "seg-000777.flux")
        shutil.copyfile(segment, orphan)
        self.reopen()
        self.assertEqual(len(list(self.db.scan())), 20)
        self.assertFalse(os.path.exists(orphan))

    def test_orphan_temp_files_cleaned(self):
        self.seed()
        self.db.close()
        tmp = os.path.join(self.path, "seg-000002.flux.tmp")
        with open(tmp, "wb") as fh:
            fh.write(b"partial segment")
        self.db = FluxDB(self.path)
        self.assertFalse(os.path.exists(tmp))
        self.assertEqual(len(list(self.db.scan())), 20)


class CorruptionTest(RecoveryTestBase):
    def test_corrupt_manifest_raises(self):
        self.seed()
        self.db.close()
        with open(os.path.join(self.path, "MANIFEST.json"), "wb") as fh:
            fh.write(b"{not json")
        with self.assertRaises(ValueError):
            FluxDB(self.path)
        # tearDown closes self.db (already closed; idempotent).

    def test_missing_manifest_with_data_raises(self):
        self.seed()
        self.db.close()
        os.unlink(os.path.join(self.path, "MANIFEST.json"))
        with self.assertRaises(ValueError):
            FluxDB(self.path)

    def test_corrupt_segment_header_raises(self):
        self.seed()
        self.db.flush()
        self.db.close()
        segment = os.path.join(self.path, "seg-000001.flux")
        with open(segment, "r+b") as fh:
            fh.write(b"BADMAGIC")
        with self.assertRaises(ValueError):
            FluxDB(self.path)

    def test_missing_segment_file_raises(self):
        self.seed()
        self.db.flush()
        self.db.close()
        os.unlink(os.path.join(self.path, "seg-000001.flux"))
        with self.assertRaises((ValueError, OSError)):
            FluxDB(self.path)


if __name__ == "__main__":
    unittest.main()

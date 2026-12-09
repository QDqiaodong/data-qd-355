"""Tests for offline calibration handoff (open_handoff / accept_handoff)."""

import json
import os
import struct
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from calibration import (
    AmbiguousCalibration,
    CalibrationCatalog,
    CorruptCatalog,
    ExpiredView,
    Revision,
)

MODULE_DIR = Path(__file__).resolve().parent


class ShortReadStream:
    """A binary stream whose read(n) returns at most ``chunk`` bytes."""

    def __init__(self, data, chunk=7):
        self.data = data
        self.pos = 0
        self.chunk = chunk

    def read(self, n):
        if self.pos >= len(self.data):
            return b""
        size = min(n, self.chunk, len(self.data) - self.pos)
        piece = self.data[self.pos:self.pos + size]
        self.pos += size
        return piece


def read_all(reader):
    blob = b""
    while True:
        chunk = reader.read(1 << 16)
        if not chunk:
            break
        blob += chunk
    return blob


def build_sender(directory):
    catalog = CalibrationCatalog(directory)
    first = catalog.publish([
        Revision("ins", "srcA", "cal1", 0, 100, 10),
        Revision("ins", "srcA", "cal2", 200, 300, -50),
        Revision("ins", "srcB", "cal3", 0, 50, 5),
    ])
    second = catalog.publish([
        Revision("ins", "srcA", "cal1", 0, 100, 12),
        Revision("ins", "srcA", "withdrawn", 0, 10, None),
        Revision("other-ins", "srcA", "x", 0, 5, 1),
    ])
    return catalog, first, second


WIDE_ROUTES = {
    "srcA": ("locA", 0, 10**12, 1000),
    "srcB": ("locB", 0, 10**12, 1000),
}


class PackageExportTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        self.catalog, self.first, self.second = build_sender(self.directory)

    def package(self, transfer="tx", view=None, tick_ns=1000, instrument="ins"):
        with self.catalog.open_handoff(
            transfer, instrument, view=view or self.second, tick_ns=tick_ns
        ) as reader:
            return read_all(reader)

    def test_package_layout_and_fold(self):
        blob = self.package()
        lines = blob.splitlines()
        header = json.loads(lines[0])
        self.assertEqual(header, ["tx", "ins", self.second, 1000])
        digest_line = json.loads(lines[-1])
        self.assertEqual(digest_line[0], "sha256")
        self.assertEqual(len(digest_line[1]), 64)
        import hashlib
        kept = blob.splitlines(keepends=True)
        self.assertEqual(
            hashlib.sha256(b"".join(kept[:-1])).hexdigest(), digest_line[1]
        )
        rows = [json.loads(line) for line in lines[1:-1]]
        # Withdrawals fold out; the other instrument is excluded; last revision
        # of each identity wins (cal1 carries sequence 2 and adjustment 12).
        keys = [(row[1], row[2]) for row in rows]
        self.assertEqual(keys, sorted(keys))
        self.assertEqual(len(keys), len(set(keys)))
        by_name = {row[2]: row for row in rows}
        self.assertNotIn("withdrawn", by_name)
        self.assertNotIn("x", by_name)
        self.assertEqual(by_name["cal1"], [2, "srcA", "cal1", 0, 100, 12])
        self.assertEqual(by_name["cal2"], [1, "srcA", "cal2", 200, 300, -50])
        self.assertEqual(by_name["cal3"], [1, "srcB", "cal3", 0, 50, 5])
        for row in rows:
            self.assertGreaterEqual(row[0], 1)
            self.assertLessEqual(row[0], self.second)

    def test_deterministic_bytes(self):
        first_blob = self.package("same")
        second_blob = self.package("same")
        self.assertEqual(first_blob, second_blob)
        # A different transfer id changes only the header and the digest that
        # covers it; the revision rows are identical.
        other = self.package("different")
        first_rows = first_blob.splitlines()[1:-1]
        other_rows = other.splitlines()[1:-1]
        self.assertEqual(first_rows, other_rows)

    def test_older_view_excludes_later_revisions(self):
        blob = self.package(view=self.first)
        rows = [json.loads(line) for line in blob.splitlines()[1:-1]]
        by_name = {row[2]: row for row in rows}
        self.assertEqual(by_name["cal1"][5], 10)  # adjustment at view 1

    def test_view_validation(self):
        with self.assertRaises(ValueError):
            self.package(view=99)
        with self.assertRaises(ValueError):
            self.package(view=-1)

    def test_argument_validation(self):
        with self.assertRaises(ValueError):
            read_all(self.catalog.open_handoff("", "ins", view=1, tick_ns=1000))
        with self.assertRaises(ValueError):
            read_all(self.catalog.open_handoff("x" * 25, "ins", view=1, tick_ns=1000))
        with self.assertRaises(ValueError):
            read_all(self.catalog.open_handoff("tx", "", view=1, tick_ns=1000))
        with self.assertRaises(ValueError):
            read_all(self.catalog.open_handoff("tx", "ins", view=1, tick_ns=0))
        with self.assertRaises(ValueError):
            read_all(self.catalog.open_handoff("tx", "ins", view=1, tick_ns=10**6 + 1))

    def test_retired_view_raises_but_open_package_survives_retirement(self):
        with self.catalog.open_handoff(
            "tx", "ins", view=self.second, tick_ns=1000
        ) as reader:
            self.catalog.publish([Revision("ins", "srcA", "cal9", 0, 5, 9)])
            self.catalog.compact(self.catalog.current_view())
            blob = read_all(reader)
        rows = [json.loads(line) for line in blob.splitlines()[1:-1]]
        self.assertNotIn("cal9", [row[2] for row in rows])
        with self.assertRaises(ExpiredView):
            self.package(view=self.first)

    def test_damaged_source_propagates_corrupt_catalog(self):
        manifest = json.loads((self.directory / "catalog.json").read_bytes())
        name = manifest[1][0][0]
        segment = self.directory / f"segment-{name}.jsonl"
        raw = segment.read_bytes()
        segment.write_bytes(raw[:-1] + b"Z")
        with self.assertRaises(CorruptCatalog):
            self.package()


class AcceptancePolicyTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.src_dir = Path(self.temp.name) / "src"
        self.dst_dir = Path(self.temp.name) / "dst"
        self.src_dir.mkdir()
        self.dst_dir.mkdir()
        self.sender, _first, self.view = build_sender(self.src_dir)
        self.receiver = CalibrationCatalog(self.dst_dir)
        with self.sender.open_handoff("tx", "ins", view=self.view, tick_ns=1000) as r:
            self.blob = read_all(r)

    def accept(self, blob=None, **overrides):
        params = dict(tick_ns=500, routes=WIDE_ROUTES)
        params.update(overrides)
        return self.receiver.accept_handoff(
            ShortReadStream(blob if blob is not None else self.blob), "ins", **params
        )

    def test_exact_time_conversion_and_accepted_segment(self):
        status, sequence = self.accept()
        self.assertEqual((status, sequence), ("accepted", 1))
        self.assertEqual(self.receiver.handoff_receipt("tx"), 1)
        # Source unit 1000 ns, local unit 500 ns -> times double.
        self.assertEqual(
            self.receiver.resolve("ins", "locA", 199).revision.adjustment_ppm, 12
        )
        self.assertIsNone(self.receiver.resolve("ins", "locA", 200))
        self.assertEqual(
            self.receiver.resolve("ins", "locA", 400).revision.adjustment_ppm, -50
        )
        self.assertEqual(
            self.receiver.resolve("ins", "locB", 99).revision.adjustment_ppm, 5
        )
        self.assertIsNone(self.receiver.resolve("ins", "locB", 100))
        self.assertEqual(self.receiver.current_view(), 1)

    def test_replay_returns_same_receipt_and_consumes_no_sequence(self):
        self.accept()
        status, sequence = self.accept(routes=dict(WIDE_ROUTES))
        self.assertEqual((status, sequence), ("accepted", 1))
        self.assertEqual(self.receiver.current_view(), 1)

    def test_replay_with_different_params_raises(self):
        self.accept()
        with self.assertRaises(ValueError):
            self.accept(tick_ns=250)
        different_routes = dict(WIDE_ROUTES)
        different_routes["srcA"] = ("renamed", 0, 10**12, 1000)
        with self.assertRaises(ValueError):
            self.accept(routes=different_routes)

    def test_policy_window_too_tight(self):
        routes = {"srcA": ("locA", 0, 10, 1000),
                  "srcB": ("locB", 0, 10**12, 1000)}
        status, none = self.accept(routes=routes)
        self.assertEqual((status, none), ("policy", None))
        self.assertEqual(self.receiver.current_view(), 0)
        self.assertIsNone(self.receiver.handoff_receipt("tx"))

    def test_policy_ppm_limit_uses_absolute_value(self):
        routes = {"srcA": ("locA", 0, 10**12, 40),
                  "srcB": ("locB", 0, 10**12, 1000)}
        self.assertEqual(self.accept(routes=routes), ("policy", None))
        routes["srcA"] = ("locA", 0, 10**12, 50)  # |-50| == 50 allowed
        self.assertEqual(self.accept(routes=routes), ("accepted", 1))

    def test_policy_missing_channel_mapping(self):
        self.assertEqual(
            self.accept(routes={"srcA": ("locA", 0, 10**12, 1000)}),
            ("policy", None),
        )

    def test_policy_inexact_representation(self):
        # 1000 ns source units do not divide evenly into 300 ns local units.
        self.assertEqual(self.accept(tick_ns=300), ("policy", None))
        self.assertEqual(
            self.accept(tick_ns=250, routes={
                "srcA": ("locA2", 0, 10**12, 1000),
                "srcB": ("locB2", 0, 10**12, 1000),
            }),
            ("accepted", 1),
        )

    def test_policy_takes_precedence_over_conflict(self):
        self.receiver.publish([Revision("ins", "locA", "old", 0, 10, 1)])
        # Inexact conversion is a policy failure despite the overlap conflict.
        self.assertEqual(self.accept(tick_ns=300), ("policy", None))

    def test_conflict_overlapping_local_record(self):
        self.receiver.publish([Revision("ins", "locB", "blocker", 5, 60, 1)])
        self.assertEqual(self.accept(), ("conflict", None))
        self.assertEqual(self.receiver.current_view(), 1)

    def test_adjacent_half_open_intervals_do_not_conflict(self):
        # Imported locB window is [0,100); touching it at 100 is permitted.
        self.receiver.publish([Revision("ins", "locB", "adj", 100, 200, 1)])
        self.assertEqual(self.accept(), ("accepted", 2))

    def test_conflict_replacing_effective_same_named_identity(self):
        status, _ = self.receiver.accept_handoff(
            ShortReadStream(self.package_for("tx-one")), "ins", tick_ns=500,
            routes={
                "srcA": ("locC", 0, 10**12, 1000),
                "srcB": ("locD", 0, 10**12, 1000),
            },
        )
        self.assertEqual(status, "accepted")
        status, _ = self.receiver.accept_handoff(
            ShortReadStream(self.package_for("tx-two")), "ins", tick_ns=500,
            routes={
                "srcA": ("locC", 0, 10**12, 1000),
                "srcB": ("locE", 0, 10**12, 1000),
            },
        )
        self.assertEqual(status, "conflict")

    def package_for(self, transfer):
        with self.sender.open_handoff(
            transfer, "ins", view=self.view, tick_ns=1000
        ) as reader:
            return read_all(reader)

    def test_withdrawn_local_name_can_be_reused(self):
        self.receiver.publish([Revision("ins", "locA", "cal1", 0, 5, 1)])
        self.receiver.publish([Revision("ins", "locA", "cal1", 0, 5, None)])
        self.assertEqual(self.accept(), ("accepted", 3))

    def test_incoming_overlap_is_a_conflict(self):
        # Two source revisions mapped onto the same local channel overlap.
        sender = CalibrationCatalog(self.src_dir / "dup")
        sender.publish([
            Revision("ins", "ch", "a", 0, 10, 1),
            Revision("ins", "ch", "b", 5, 15, 1),
        ])
        with sender.open_handoff("dup", "ins", view=1, tick_ns=1000) as r:
            blob = read_all(r)
        status, _ = self.receiver.accept_handoff(
            ShortReadStream(blob), "ins", tick_ns=1000,
            routes={"ch": ("local", 0, 100, 100)},
        )
        self.assertEqual(status, "conflict")


class PackageStructuralTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        self.catalog = CalibrationCatalog(self.directory)
        self.catalog.publish([Revision("ins", "ch", "c", 0, 10, 5)])
        with self.catalog.open_handoff("tx", "ins", view=1, tick_ns=1000) as r:
            self.good = read_all(r)

    def accept(self, blob):
        return self.catalog.accept_handoff(
            ShortReadStream(blob), "ins", tick_ns=1000,
            routes={"ch": ("local", 0, 100, 100)},
        )

    def test_empty_stream_raises(self):
        with self.assertRaises(ValueError):
            self.accept(b"")

    def test_truncated_stream_raises(self):
        with self.assertRaises((ValueError, EOFError)):
            self.accept(self.good[: len(self.good) // 2])

    def test_bad_digest_raises(self):
        lines = self.good.splitlines(keepends=True)
        lines[-1] = b'["sha256","' + b"0" * 64 + b'"]\n'
        with self.assertRaisesRegex(ValueError, "digest"):
            self.accept(b"".join(lines))

    def test_bytes_after_digest_raise(self):
        with self.assertRaisesRegex(ValueError, "after the digest"):
            self.accept(self.good + b"extra\n")

    def test_sequence_outside_view_raises(self):
        lines = self.good.splitlines(keepends=True)
        row = json.loads(lines[1])
        row[0] = 99
        lines[1] = json.dumps(row).encode() + b"\n"
        blob = self._rehash(lines)
        with self.assertRaisesRegex(ValueError, "sequence"):
            self.accept(blob)

    def test_duplicate_identity_raises(self):
        lines = self.good.splitlines(keepends=True)
        lines.insert(1, lines[1])
        blob = self._rehash(lines)
        with self.assertRaisesRegex(ValueError, "duplicated identity"):
            self.accept(blob)

    def test_unsorted_rows_raise(self):
        sender = CalibrationCatalog(self.directory / "multi")
        sender.publish([
            Revision("ins", "ch", "a", 0, 5, 1),
            Revision("ins", "ch", "b", 0, 5, 1),
        ])
        with sender.open_handoff("m", "ins", view=1, tick_ns=1000) as r:
            blob = read_all(r)
        lines = blob.splitlines(keepends=True)
        lines[1], lines[2] = lines[2], lines[1]
        reordered = self._rehash(lines)
        with self.assertRaisesRegex(ValueError, "sorted"):
            self.accept(reordered)

    def test_instrument_mismatch_raises(self):
        with self.assertRaisesRegex(ValueError, "instrument"):
            self.catalog.accept_handoff(
                ShortReadStream(self.good), "other", tick_ns=1000,
                routes={"ch": ("local", 0, 100, 100)},
            )

    def test_invalid_routes_and_tick_raise(self):
        # Nine routes exceed the eight-entry limit.
        with self.assertRaises(ValueError):
            self.catalog.accept_handoff(
                ShortReadStream(self.good), "ins", tick_ns=1000,
                routes={f"k{i}": (f"v{i}", 0, 1, 0) for i in range(9)},
            )
        with self.assertRaises(ValueError):
            self.catalog.accept_handoff(
                ShortReadStream(self.good), "ins", tick_ns=1000,
                routes={"ch": ("local", 5, 5, 0)},
            )
        with self.assertRaises(ValueError):
            self.catalog.accept_handoff(
                ShortReadStream(self.good), "ins", tick_ns=1000,
                routes={"ch": ("local", 0, 1, -1)},
            )
        with self.assertRaises(ValueError):
            self.catalog.accept_handoff(
                ShortReadStream(self.good), "ins", tick_ns=0,
                routes={"ch": ("local", 0, 1, 0)},
            )
        with self.assertRaises(ValueError):
            self.catalog.accept_handoff(
                ShortReadStream(self.good), "ins", tick_ns=1000,
                routes={"ch": ("", 0, 1, 0)},
            )
        with self.assertRaises(ValueError):
            self.catalog.accept_handoff(
                ShortReadStream(self.good), "ins", tick_ns=1000, routes="nope"
            )

    def test_empty_routes_reject_through_policy_not_value_error(self):
        status, none = self.catalog.accept_handoff(
            ShortReadStream(self.good), "ins", tick_ns=1000, routes={}
        )
        self.assertEqual((status, none), ("policy", None))

    @staticmethod
    def _rehash(lines):
        import hashlib
        # ``lines`` retain their trailing newlines (splitlines(keepends=True)).
        normalized = [
            line if line.endswith(b"\n") else line + b"\n" for line in lines
        ]
        body = b"".join(normalized[:-1])
        digest = hashlib.sha256(body).hexdigest()
        return body + json.dumps(["sha256", digest]).encode() + b"\n"


class CheckpointRecoveryTests(unittest.TestCase):
    CHILD = r"""
import os, sys
sys.path.insert(0, %r)
from calibration import CalibrationCatalog

dst_dir, blob_path, mode = sys.argv[1:4]
dst = CalibrationCatalog(dst_dir)
blob = open(blob_path, "rb").read()

class Stream:
    def read(self, n):
        if not hasattr(self, "pos"):
            self.pos = 0
        if self.pos >= len(blob):
            return b""
        size = min(n, 7, len(blob) - self.pos)
        piece = blob[self.pos:self.pos + size]
        self.pos += size
        return piece

routes = {"srcA": ("locA", 0, 10**12, 1000),
          "srcB": ("locB", 0, 10**12, 1000)}

def checkpoint(stage):
    print("CP", stage, flush=True)
    if mode == "before" and stage == "before_accept":
        os._exit(73)
    if mode == "park" and stage == "before_accept":
        release = os.path.join(dst_dir, "release.flag")
        open(os.path.join(dst_dir, "parked.flag"), "w").close()
        # The concurrent-publish driver creates release.flag after publishing.
        while not os.path.exists(release):
            import time
            time.sleep(0.02)
    if mode == "after" and stage == "after_accept":
        os._exit(73)

print(dst.accept_handoff(Stream(), "ins", tick_ns=500,
                         routes=routes, checkpoint=checkpoint), flush=True)
""" % str(MODULE_DIR)

    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.src_dir = Path(self.temp.name) / "src"
        self.dst_dir = Path(self.temp.name) / "dst"
        self.src_dir.mkdir()
        self.dst_dir.mkdir()
        sender = CalibrationCatalog(self.src_dir)
        view = sender.publish([
            Revision("ins", "srcA", "cal1", 0, 100, 10),
            Revision("ins", "srcB", "cal2", 0, 50, 20),
        ])
        with sender.open_handoff("tx", "ins", view=view, tick_ns=1000) as r:
            self.blob = read_all(r)
        self.blob_path = self.src_dir / "package.bin"
        self.blob_path.write_bytes(self.blob)

    def run_child(self, mode):
        return subprocess.run(
            [sys.executable, "-B", "-I", "-c", self.CHILD,
             str(self.dst_dir), str(self.blob_path), mode],
            capture_output=True, text=True, timeout=60,
        )

    def test_kill_before_accept_leaves_no_visible_state(self):
        result = self.run_child("before")
        self.assertEqual(result.returncode, 73, result.stderr)
        self.assertIn("CP before_accept", result.stdout)
        catalog = CalibrationCatalog(self.dst_dir)
        self.assertEqual(catalog.current_view(), 0)
        self.assertIsNone(catalog.handoff_receipt("tx"))
        self.assertIsNone(catalog.resolve("ins", "locA", 10))
        self.assertFalse(
            [p for p in self.dst_dir.iterdir() if p.name.startswith(".handoff")]
        )

    def test_concurrent_publish_while_parked_then_conflict_and_resend(self):
        proc = subprocess.Popen(
            [sys.executable, "-B", "-I", "-c", self.CHILD,
             str(self.dst_dir), str(self.blob_path), "park"],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        for _ in range(200):
            if (self.dst_dir / "parked.flag").exists():
                break
            if proc.poll() is not None:
                break
            import time
            time.sleep(0.05)
        self.assertTrue((self.dst_dir / "parked.flag").exists())

        other = CalibrationCatalog(self.dst_dir)
        self.assertEqual(
            other.publish([Revision("ins", "locA", "blocker", 10, 20, 9)]), 1
        )
        (self.dst_dir / "release.flag").write_text("go")
        out, err = proc.communicate(timeout=60)
        self.assertEqual(proc.returncode, 0, err)
        self.assertIn("('conflict', None)", out)

        catalog = CalibrationCatalog(self.dst_dir)
        self.assertEqual(catalog.current_view(), 1)
        self.assertIsNone(catalog.handoff_receipt("tx"))
        # Withdraw the blocker; resend now succeeds (sequences 2 then 3).
        catalog.publish([Revision("ins", "locA", "blocker", 10, 20, None)])
        result = self.run_child("plain")
        # No checkpoint mode matches "plain", so the child commits normally.
        self.assertEqual(result.returncode, 0, result.stderr)
        reopened = CalibrationCatalog(self.dst_dir)
        self.assertEqual(reopened.handoff_receipt("tx"), 3)
        self.assertEqual(reopened.current_view(), 3)

    def test_kill_after_accept_recovers_records_and_receipt(self):
        result = self.run_child("after")
        self.assertEqual(result.returncode, 73, result.stderr)
        self.assertIn("CP after_accept", result.stdout)
        catalog = CalibrationCatalog(self.dst_dir)
        self.assertEqual(catalog.current_view(), 1)
        self.assertEqual(catalog.handoff_receipt("tx"), 1)
        self.assertEqual(
            catalog.resolve("ins", "locA", 199).revision.adjustment_ppm, 10
        )
        self.assertFalse(list(self.dst_dir.glob(".handoff-intent-*")))
        # Replay applies exactly once.
        routes = {"srcA": ("locA", 0, 10**12, 1000),
                  "srcB": ("locB", 0, 10**12, 1000)}
        status, sequence = catalog.accept_handoff(
            ShortReadStream(self.blob), "ins", tick_ns=500, routes=routes
        )
        self.assertEqual((status, sequence), ("accepted", 1))
        self.assertEqual(catalog.current_view(), 1)


class MemoryProbeTest(unittest.TestCase):
    @unittest.skipUnless(os.environ.get("HANDOFF_MEM_PROBE") == "1",
                         "set HANDOFF_MEM_PROBE=1 for the 120k record probe")
    def test_sender_and_receiver_under_64mib(self):
        probe = Path(__file__).resolve().parent / "handoff_mem_probe.py"
        result = subprocess.run(
            [sys.executable, "-B", "-I", str(probe)],
            capture_output=True, text=True, timeout=600,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("PROBE_OK", result.stdout)


if __name__ == "__main__":
    unittest.main()

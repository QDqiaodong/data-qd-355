from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

from calibration import AmbiguousCalibration, CalibrationCatalog, CorruptCatalog, Revision


class CalibrationTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.catalog = CalibrationCatalog(self.directory)

    def test_retroactive_correction_and_withdrawal_leave_old_views(self):
        self.assertEqual(self.catalog.current_view(), 0)
        self.assertIsNone(self.catalog.resolve("meter-3", "pressure", 18, view=0))
        older = self.catalog.publish([Revision("meter-3", "pressure", "c1", 10, 30, 250)])
        corrected = self.catalog.publish([Revision("meter-3", "pressure", "c1", 10, 20, 400)])
        withdrawn = self.catalog.publish([Revision("meter-3", "pressure", "c1", 10, 20, None)])
        reopened = CalibrationCatalog(self.directory)
        self.assertEqual(reopened.resolve("meter-3", "pressure", 18, view=older).revision.adjustment_ppm, 250)
        self.assertIsNotNone(reopened.resolve("meter-3", "pressure", 29, view=older))
        self.assertIsNone(reopened.resolve("meter-3", "pressure", 30, view=older))
        self.assertIsNone(reopened.resolve("meter-3", "pressure", 20, view=corrected))
        self.assertEqual(reopened.resolve("meter-3", "pressure", 10, view=corrected).revision.adjustment_ppm, 400)
        self.assertIsNone(reopened.resolve("meter-3", "pressure", 10, view=withdrawn))
        self.assertEqual([item.sequence for item in reopened.history("meter-3", "pressure")], [1, 2, 3])
        with self.assertRaisesRegex(ValueError, "unknown publication sequence"):
            reopened.history("meter-3", "pressure", view=4)

    def test_distinct_calibration_ids_overlap_and_duplicate_batch_refused(self):
        first = Revision("meter-3", "pressure", "c1", 10, 21, 250)
        second = Revision("meter-3", "pressure", "c2", 20, 30, 320)
        with self.assertRaisesRegex(ValueError, "one revision"):
            self.catalog.publish([first, first])
        self.assertEqual(self.catalog.current_view(), 0)
        self.catalog.publish([second, first])
        self.assertEqual(self.catalog.resolve("meter-3", "pressure", 19).revision, first)
        self.assertEqual(self.catalog.resolve("meter-3", "pressure", 21).revision, second)
        with self.assertRaises(AmbiguousCalibration):
            self.catalog.resolve("meter-3", "pressure", 20)

    def test_rejects_changed_bytes_and_detects_reordered_valid_records(self):
        self.catalog.publish([Revision("meter-3", "pressure", "c1", 0, 10, 100),
                              Revision("meter-3", "pressure", "c2", 10, 20, 200)])
        manifest_path = self.directory / "catalog.json"
        manifest = json.loads(manifest_path.read_bytes())
        name, _, count = manifest[1][0]
        segment = self.directory / f"segment-{name}.jsonl"
        first, second = segment.read_bytes().splitlines(keepends=True)
        segment.write_bytes(first.replace(b"100", b"101") + second)
        with self.assertRaisesRegex(CorruptCatalog, "digest mismatch"):
            self.catalog.resolve("meter-3", "pressure", 2)
        segment.write_bytes(second + first)
        manifest[1][0] = [name, sha256(second + first).hexdigest(), count]
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
        with self.assertRaisesRegex(CorruptCatalog, "record order"):
            self.catalog.history("meter-3", "pressure")

    def test_independent_writers_publish_complete_batches(self):
        child = (
            "import sys\n"
            "from calibration import CalibrationCatalog, Revision\n"
            "catalog = CalibrationCatalog(sys.argv[1])\n"
            "assert sys.stdin.read(1) == 'x'\n"
            "print(catalog.publish([Revision('meter-3', 'pressure', sys.argv[2], 0, 5, 20),\n"
            "                       Revision('meter-3', 'flow', sys.argv[2], 0, 5, 30)]))\n"
        )
        processes = []
        try:
            for name in ("writer-a", "writer-b"):
                processes.append(subprocess.Popen(
                    [sys.executable, "-B", "-c", child, str(self.directory), name],
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                ))
            for process in processes:
                process.stdin.write(b"x")
                process.stdin.flush()
            sequences = []
            for process in processes:
                out, err = process.communicate(timeout=10)
                self.assertEqual(process.returncode, 0, err.decode())
                sequences.append(int(out))
        finally:
            for process in processes:
                if process.poll() is None:
                    process.kill()
                process.communicate()
        self.assertEqual(sorted(sequences), [1, 2])
        pressure = self.catalog.history("meter-3", "pressure", view=1)
        flow = self.catalog.history("meter-3", "flow", view=1)
        self.assertEqual(len(pressure), 1)
        self.assertEqual(len(flow), 1)
        self.assertEqual(pressure[0].revision.calibration, flow[0].revision.calibration)
        self.assertEqual(len(self.catalog.history("meter-3", "pressure")), 2)

    def test_interrupted_publication_leaves_previous_view_readable(self):
        self.catalog.publish([Revision("meter-3", "pressure", "c1", 0, 5, 20)])
        child = (
            "import os, sys\n"
            "from calibration import CalibrationCatalog, Revision\n"
            "class InterruptedCatalog(CalibrationCatalog):\n"
            "    def _commit_file(self, path, lines):\n"
            "        if path == self.catalog_path:\n"
            "            os._exit(73)\n"
            "        return super()._commit_file(path, lines)\n"
            "InterruptedCatalog(sys.argv[1]).publish([Revision('meter-3', 'pressure', 'c1', 0, 5, 99)])\n"
        )
        result = subprocess.run([sys.executable, "-B", "-c", child, str(self.directory)], timeout=10)
        self.assertEqual(result.returncode, 73)
        self.assertEqual(len(list(self.directory.glob("segment-*.jsonl"))), 2)
        reopened = CalibrationCatalog(self.directory)
        self.assertEqual(reopened.current_view(), 1)
        self.assertEqual(reopened.resolve("meter-3", "pressure", 0).revision.adjustment_ppm, 20)
        self.assertEqual(reopened.publish([Revision("meter-3", "pressure", "c1", 0, 5, 70)]), 2)
        self.assertEqual(reopened.resolve("meter-3", "pressure", 0).revision.adjustment_ppm, 70)


if __name__ == "__main__":
    unittest.main()

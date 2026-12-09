"""Tests for RecallReview: batch traceability, evidence failure positions,
warehouse disposition, captured/visible durability checkpoints, and the
64 MiB resource probe (opt-in via RECALL_MEM_PROBE=1)."""

import json
import os
import subprocess
import sys
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from calibration import (
    CalibrationCatalog,
    CorruptCatalog,
    ExpiredView,
    RECALL_MAX_LOTS,
    RecallReview,
    Revision,
)

MODULE_DIR = Path(__file__).resolve().parent
LOT_MAX = 10**9


def revision(instrument, channel, calibration, start, stop, ppm):
    return Revision(instrument, channel, calibration, start, stop, ppm)


def pt(instrument, channel="ch", at=10):
    return (instrument, channel, at)


# The acceptance fixture: R is shared by the issued evidence and backup 0,
# becomes ambiguous in the middle views, and recovers (same correction) at
# the through view.  Two further backups either share one instrument
# (quarantine) or form an independent four-instrument pair (lab).
def build_r_scenario(root):
    root = Path(root)
    catalog_dir = root / "catalog"
    catalog = CalibrationCatalog(catalog_dir)
    v1 = catalog.publish([
        revision("RG", "RC", "R-base", 0, 1000, 100),
        revision("SG1", "C1", "s1", 0, 1000, 1),
        revision("SG2", "C2", "s2", 0, 1000, 2),
        revision("Q1", "q1", "q1c", 0, 1000, 3),
        revision("Q2", "q2", "q2c", 0, 1000, 4),
        revision("Q3", "q3", "q3c", 0, 1000, 5),
        revision("Q4", "q4", "q4c", 0, 1000, 6),
    ])
    v2 = catalog.publish([revision("RG", "RC", "R-overlap", 400, 600, 999)])
    v3 = catalog.publish([revision("RG", "RC", "R-overlap", 450, 550, 998)])
    v4 = catalog.publish([revision("RG", "RC", "R-overlap", 450, 550, None)])
    return catalog, catalog_dir, (v1, v2, v3, v4)


R_AT_500 = ("RG", "RC", 500)
R_AT_700 = ("RG", "RC", 700)


def acceptance_lots():
    """The four lots from the task's acceptance paragraph."""
    return [
        # 100: issued + backup0 share R (both first fail at v2); backups
        # 1 and 2 share instrument Q1 -> no independent pair -> quarantine.
        (100, [
            [R_AT_500, ("SG1", "C1", 500)],
            [R_AT_500, ("SG2", "C2", 500)],
            [("Q1", "q1", 100), ("Q2", "q2", 100)],
            [("Q1", "q1", 100), ("Q3", "q3", 100)],
        ]),
        # 200: same R failures; backups 1 and 2 name four distinct instruments
        # -> the lexicographically smallest usable pair is (1, 2) -> lab.
        (200, [
            [R_AT_500, ("SG1", "C1", 500)],
            [R_AT_500, ("SG2", "C2", 500)],
            [("Q1", "q1", 100), ("Q2", "q2", 100)],
            [("Q3", "q3", 100), ("Q4", "q4", 100)],
        ]),
        # 300: only the issued point is moved to t=700, outside the overlap
        # [400,600) -> issued stays valid -> retain.
        (300, [
            [R_AT_700, ("SG1", "C1", 500)],
            [R_AT_500, ("SG2", "C2", 500)],
            [("Q1", "q1", 100), ("Q2", "q2", 100)],
            [("Q3", "q3", 100), ("Q4", "q4", 100)],
        ]),
        # 400: every point stays uniquely covered with the same correction.
        (400, [
            [("Q1", "q1", 100), ("Q2", "q2", 100)],
            [("Q3", "q3", 100), ("Q4", "q4", 100)],
        ]),
    ]


EXPECTED_IMPACT = {
    100: (2, 2, None, None),
    200: (2, 2, None, None),
    300: (None, 2, None, None),
    400: (None, None),
}
EXPECTED_ACTION = {
    100: ("quarantine", ()),
    200: ("lab", (1, 2)),
    300: ("retain", ()),
    400: ("retain", ()),
}


class RecallCoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.catalog, self.catalog_dir, (self.v1, self.v2, self.v3, self.v4) = \
            build_r_scenario(self.root)
        self.review_dir = self.root / "review"
        self.review = RecallReview(self.catalog, self.review_dir)
        self.addCleanup(self.review.close)

    def test_acceptance_impact_and_actions(self):
        stages = []
        result = self.review.assess(
            acceptance_lots(), issued=self.v1, through=self.v4,
            checkpoint=lambda stage: stages.append(stage),
        )
        self.assertIsNone(result)
        self.assertEqual(stages, ["captured", "visible"])
        for lot in (100, 200, 300, 400):
            self.assertEqual(self.review.impact(lot), EXPECTED_IMPACT[lot], lot)
            self.assertEqual(self.review.action(lot), EXPECTED_ACTION[lot], lot)
        # Unknown lots and non-integer lookups are None.
        self.assertIsNone(self.review.impact(1))
        self.assertIsNone(self.review.action(999999))
        self.assertIsNone(self.review.impact("100"))
        self.assertIsNone(self.review.action(True))

    def test_queries_none_before_completion(self):
        fresh = RecallReview(self.catalog, self.root / "empty-review")
        self.assertIsNone(fresh.impact(100))
        self.assertIsNone(fresh.action(100))
        self.assertFalse((self.root / "empty-review" / "recall-report.json").exists())

    def test_report_survives_reopen_and_full_retirement(self):
        self.review.assess(acceptance_lots(), issued=self.v1, through=self.v4)
        # Retire every view used by the report after it is durable.
        self.catalog.compact(self.v4)
        reopened = RecallReview(CalibrationCatalog(self.catalog_dir), self.review_dir)
        for lot in (100, 200, 300, 400):
            self.assertEqual(reopened.impact(lot), EXPECTED_IMPACT[lot], lot)
            self.assertEqual(reopened.action(lot), EXPECTED_ACTION[lot], lot)
        # The completed directory refuses a second assessment even with
        # arguments that would now be expired.
        with self.assertRaises(ValueError):
            reopened.assess(acceptance_lots(), issued=self.v1, through=self.v4)

    def test_reassess_on_same_instance_after_completion_raises(self):
        self.review.assess(acceptance_lots(), issued=self.v1, through=self.v4)
        with self.assertRaises(ValueError):
            self.review.assess(iter(acceptance_lots()), issued=self.v1, through=self.v4)

    def test_empty_forward_window_all_valid(self):
        lots = [
            (1, [[("Q1", "q1", 100), ("Q2", "q2", 100)]]),
            (2, [[("Q3", "q3", 100), ("Q4", "q4", 100)]]),
        ]
        self.review.assess(lots, issued=self.v4, through=self.v4)
        self.assertEqual(self.review.impact(1), (None,))
        self.assertEqual(self.review.action(1), ("retain", ()))
        self.assertEqual(self.review.impact(2), (None,))

    def test_identity_or_sequence_change_with_same_correction_is_not_failure(self):
        cat_dir = self.root / "same"
        cat = CalibrationCatalog(cat_dir)
        v1 = cat.publish([
            revision("M", "c", "old-name", 0, 100, 5),
            revision("S", "d", "std", 0, 100, 7),
        ])
        # A new identity with the identical unique correction replaces the old
        # one (withdrawn in the same batch); only identity/sequence changed.
        v2 = cat.publish([
            revision("M", "c", "old-name", 0, 100, None),
            revision("M", "c", "new-name", 0, 100, 5),
        ])
        # A plain re-publication of the same identity/value moves sequence too.
        v3 = cat.publish([revision("M", "c", "new-name", 0, 100, 5)])
        review = RecallReview(cat, self.root / "review-same")
        review.assess(
            [(1, [[("M", "c", 10), ("S", "d", 10)]])],
            issued=v1, through=v3,
        )
        self.assertEqual(review.impact(1), (None,))
        self.assertEqual(review.action(1), ("retain", ()))

    def test_uncovered_then_recovered_records_first_sequence(self):
        cat_dir = self.root / "unc"
        cat = CalibrationCatalog(cat_dir)
        v1 = cat.publish([
            revision("M", "c", "a", 0, 100, 5),
            revision("S", "d", "s", 0, 100, 1),
        ])
        v2 = cat.publish([revision("M", "c", "a", 0, 100, None)])
        v3 = cat.publish([revision("M", "c", "a", 0, 100, 5)])
        review = RecallReview(cat, self.root / "review-unc")
        # One issued evidence whose gauge point is uncovered at v2 and
        # recovered at v3; the standard point stays stable.
        review.assess(
            (lambda: iter([(7, [[("M", "c", 50), ("S", "d", 50)]])]))(),
            issued=v1, through=v3,
        )
        self.assertEqual(review.impact(7), (v2,))
        # The issued evidence failed and there are no backups -> quarantine.
        self.assertEqual(review.action(7), ("quarantine", ()))

    def test_correction_change_is_failure_even_when_unique(self):
        cat_dir = self.root / "chg"
        cat = CalibrationCatalog(cat_dir)
        v1 = cat.publish([
            revision("M", "c", "a", 0, 100, 5),
            revision("S", "d", "s", 0, 100, 1),
        ])
        v2 = cat.publish([revision("M", "c", "a", 0, 100, 9)])
        review = RecallReview(cat, self.root / "review-chg")
        review.assess(
            [(1, [[("M", "c", 50), ("S", "d", 50)]])],
            issued=v1, through=v2,
        )
        self.assertEqual(review.impact(1), (v2,))
        self.assertEqual(review.action(1), ("quarantine", ()))

    def test_baseline_ambiguity_rejects_whole_report_and_leaves_nothing(self):
        cat_dir = self.root / "ambig"
        cat = CalibrationCatalog(cat_dir)
        cat.publish([
            revision("M", "c", "a", 0, 100, 5),
            revision("M", "c", "b", 40, 60, 9),
            revision("S", "d", "s", 0, 100, 1),
        ])
        review_dir = self.root / "review-ambig"
        review = RecallReview(cat, review_dir)
        with self.assertRaises(ValueError):
            review.assess(
                [(1, [[("M", "c", 50), ("S", "d", 50)]])],
                issued=1, through=1,
            )
        self.assertFalse((review_dir / "recall-report.json").exists())
        self.assertIsNone(RecallReview(cat, review_dir).impact(1))
        self.assertEqual(list(review_dir.glob(".recall-*.tmp")), [])

    def test_baseline_uncovered_backup_point_rejects(self):
        cat_dir = self.root / "uncov"
        cat = CalibrationCatalog(cat_dir)
        cat.publish([
            revision("M", "c", "a", 0, 100, 5),
            revision("S", "d", "s", 0, 100, 1),
            # Backup standard instrument B has a calibration only on [0,10).
            revision("B", "b", "x", 0, 10, 1),
        ])
        review = RecallReview(cat, self.root / "review-uncov")
        lots = [(1, [
            [("M", "c", 50), ("S", "d", 50)],
            [("B", "b", 50), ("S", "d", 50)],
        ])]
        with self.assertRaises(ValueError):
            review.assess(lots, issued=1, through=1)
        self.assertFalse((self.root / "review-uncov" / "recall-report.json").exists())

    def test_view_validation(self):
        review = self.review
        good_lots = acceptance_lots()
        with self.assertRaises(ValueError):
            review.assess(good_lots, issued=-1, through=self.v4)
        with self.assertRaises(ValueError):
            review.assess(good_lots, issued=self.v2, through=self.v1)
        with self.assertRaises(ValueError):
            review.assess(good_lots, issued=0, through=99)
        with self.assertRaises(ValueError):
            review.assess(good_lots, issued=1.0, through=self.v4)
        with self.assertRaises(ValueError):
            review.assess(good_lots, issued=True, through=self.v4)
        with self.assertRaises(ValueError):
            review.assess(good_lots, issued=self.v1, through=self.v4,
                          checkpoint="not-callable")
        # No report was committed by the failed calls.
        self.assertIsNone(review.impact(100))

    def test_retired_issued_view_raises_expired_view(self):
        self.catalog.compact(self.v4)
        review = RecallReview(self.catalog, self.root / "review-expired")
        with self.assertRaises(ExpiredView):
            review.assess(acceptance_lots(), issued=self.v1, through=self.v4)
        self.assertFalse((self.root / "review-expired" / "recall-report.json").exists())

    def test_corrupt_catalog_history_propagates(self):
        manifest = json.loads((self.catalog_dir / "catalog.json").read_bytes())
        name = manifest[1][0][0]
        segment = self.catalog_dir / f"segment-{name}.jsonl"
        raw = segment.read_bytes()
        segment.write_bytes(raw[:-1] + b"Z")
        review = RecallReview(self.catalog, self.root / "review-corrupt")
        with self.assertRaises(CorruptCatalog):
            review.assess(acceptance_lots(), issued=self.v1, through=self.v4)
        self.assertFalse((self.root / "review-corrupt" / "recall-report.json").exists())

    def test_corrupt_report_raises_on_reopen(self):
        self.review.assess(acceptance_lots(), issued=self.v1, through=self.v4)
        (self.review_dir / "recall-report.json").write_text("{broken", encoding="utf-8")
        with self.assertRaises(CorruptCatalog):
            RecallReview(self.catalog, self.review_dir)

    def test_lot_input_validation(self):
        review = RecallReview(self.catalog, self.root / "review-lots")
        valid_evidence = [[pt("Q1", "q1", 100), pt("Q2", "q2", 100)]]
        bad_lots = [
            [],
            [(0, valid_evidence)],
            [(LOT_MAX + 1, valid_evidence)],
            [(1, valid_evidence), (1, valid_evidence)],       # not increasing
            [(2, valid_evidence), (1, valid_evidence)],          # decreasing
            [(1, [])],                                           # no evidence
            [(1, [[pt("Q1", "q1", 100)]])],                      # one point only
            [(1, [[pt("Q1", "q1", 100), pt("Q1", "q2", 100)]])],  # same instrument
            [(1, [[pt("", "q1", 100), pt("Q2", "q2", 100)]])],
            [(1, [[pt("Q1", "q1", -1), pt("Q2", "q2", 100)]])],
            [(1, [[pt("Q1", "q1", 1.5), pt("Q2", "q2", 100)]])],
            "not-an-iterable-of-pairs",
        ]
        for bad in bad_lots:
            with self.subTest(bad=type(bad).__name__):
                with self.assertRaises(ValueError):
                    review.assess(bad, issued=self.v4, through=self.v4)
        self.assertIsNone(review.impact(1))

    def test_too_many_lots_rejected(self):
        review = RecallReview(self.catalog, self.root / "review-many")

        def lots():
            for i in range(RECALL_MAX_LOTS + 1):
                yield (i + 1, [[pt("Q1", "q1", 100), pt("Q2", "q2", 100)]])

        with self.assertRaises(ValueError):
            review.assess(lots(), issued=self.v4, through=self.v4)
        self.assertFalse((self.root / "review-many" / "recall-report.json").exists())

    def test_lots_iterable_consumed_once(self):
        consumed = {"count": 0}

        def lots():
            for lot in acceptance_lots():
                consumed["count"] += 1
                yield lot

        self.review.assess(lots(), issued=self.v1, through=self.v4)
        self.assertEqual(consumed["count"], 4)
        self.assertEqual(self.review.action(200), ("lab", (1, 2)))


class PairSelectionTests(unittest.TestCase):
    """Lexicographic pair choice and the four-distinct-instrument rule."""

    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.cat = CalibrationCatalog(self.root / "catalog")
        # Every pool instrument owns one stable wide calibration on its own
        # channel c<name>; BAD and F1 are failure-injection instruments.
        names = [f"I{i}" for i in range(8)] + ["BAD", "F1"]
        self.cat.publish([
            revision(name, f"c{name}", "wide", 0, 10**9, 1) for name in names
        ])
        self.issued_view = self.cat.current_view()
        # Withdrawing BAD and/or F1 at the next view makes those points fail.
        self.through_view = self.cat.publish([
            revision("BAD", "cBAD", "wide", 0, 10**9, None),
            revision("F1", "cF1", "wide", 0, 10**9, None),
        ])
        self.review_dir = self.root / "review"
        self.review = RecallReview(self.cat, self.review_dir)
        self.addCleanup(self.review.close)

    def evidence(self, a, b):
        return [[pt(a, f"c{a}", 10), pt(b, f"c{b}", 10)]]

    def assess(self, evidences):
        self.review.assess(
            [(1, evidences)], issued=self.issued_view, through=self.through_view,
        )
        return self.review

    def test_issued_valid_always_retain(self):
        review = RecallReview(self.cat, self.root / "review-retain")
        # Use only stable instruments (not BAD) and an empty forward window.
        review.assess(
            [(1, [self.evidence("I0", "I1")[0], self.evidence("I2", "I3")[0]])],
            issued=self.issued_view, through=self.issued_view,
        )
        self.assertEqual(review.impact(1), (None, None))
        self.assertEqual(review.action(1), ("retain", ()))

    def test_smallest_feasible_pair_is_lexicographic(self):
        evidences = [
            self.evidence("BAD", "I0")[0],   # issued fails at through
            self.evidence("I1", "I2")[0],   # backup 0
            self.evidence("I3", "I4")[0],   # backup 1
            self.evidence("I5", "I6")[0],   # backup 2
        ]
        review = self.assess(evidences)
        self.assertEqual(review.impact(1), (self.through_view, None, None, None))
        self.assertEqual(review.action(1), ("lab", (0, 1)))

    def test_shared_instrument_blocks_pair_and_skips_to_next(self):
        evidences = [
            self.evidence("BAD", "I0")[0],
            self.evidence("I1", "I2")[0],   # backup 0
            self.evidence("I1", "I3")[0],   # backup 1 shares I1 with backup 0
            self.evidence("I4", "I5")[0],   # backup 2 independent of backup 0
        ]
        review = self.assess(evidences)
        # (0,1) shares I1; (0,2) has four distinct instruments and is chosen.
        self.assertEqual(review.action(1), ("lab", (0, 2)))

    def test_failed_backup_excluded_and_only_pair_two_three_works(self):
        evidences = [
            self.evidence("BAD", "I0")[0],   # issued fails
            self.evidence("F1", "I1")[0],    # backup 0 fails (F1 withdrawn)
            self.evidence("I2", "I3")[0],    # backup 1
            self.evidence("I2", "I4")[0],    # backup 2 shares I2 with backup 1
            self.evidence("I3", "I5")[0],    # backup 3 shares I3 with backup 1
        ]
        review = self.assess(evidences)
        self.assertEqual(
            review.impact(1),
            (self.through_view, self.through_view, None, None, None),
        )
        # (1,2) shares I2; (1,3) shares I3; (2,3) is the smallest valid pair.
        self.assertEqual(review.action(1), ("lab", (2, 3)))

    def test_no_distinct_pair_quarantines(self):
        evidences = [
            self.evidence("BAD", "I0")[0],
            self.evidence("I1", "I2")[0],
            self.evidence("I1", "I3")[0],
        ]
        review = self.assess(evidences)
        self.assertEqual(review.action(1), ("quarantine", ()))


CHILD_SCRIPT = r"""
import json, sys, time
sys.path.insert(0, %r)
from pathlib import Path
from calibration import CalibrationCatalog, RecallReview

cat_dir = Path(sys.argv[1]); review_dir = Path(sys.argv[2])
mode = sys.argv[3]; flag_dir = Path(sys.argv[4])
issued = int(sys.argv[5]); through = int(sys.argv[6])
cat = CalibrationCatalog(cat_dir)
R = ("RG", "RC", 500)

def lots():
    yield (100, [
        [R, ("SG1", "C1", 500)],
        [R, ("SG2", "C2", 500)],
        [("Q1", "q1", 100), ("Q2", "q2", 100)],
        [("Q1", "q1", 100), ("Q3", "q3", 100)],
    ])
    yield (200, [
        [R, ("SG1", "C1", 500)],
        [R, ("SG2", "C2", 500)],
        [("Q1", "q1", 100), ("Q2", "q2", 100)],
        [("Q3", "q3", 100), ("Q4", "q4", 100)],
    ])
    yield (300, [
        [("RG", "RC", 700), ("SG1", "C1", 500)],
        [R, ("SG2", "C2", 500)],
        [("Q1", "q1", 100), ("Q2", "q2", 100)],
        [("Q3", "q3", 100), ("Q4", "q4", 100)],
    ])
    yield (400, [
        [("Q1", "q1", 100), ("Q2", "q2", 100)],
        [("Q3", "q3", 100), ("Q4", "q4", 100)],
    ])

def checkpoint(stage):
    (flag_dir / f"{mode}-{stage}.flag").write_text("seen")
    release = flag_dir / f"release-{mode}-{stage}.flag"
    park_captured = mode in ("park-captured", "kill-captured") and stage == "captured"
    park_visible = mode == "park-visible" and stage == "visible"
    if park_captured or park_visible:
        while not release.exists():
            time.sleep(0.02)

review = RecallReview(cat, review_dir)
review.assess(lots(), issued=issued, through=through, checkpoint=checkpoint)
out = {}
for lot in (100, 200, 300, 400):
    out[str(lot)] = [review.impact(lot), review.action(lot)]
print("RESULT " + json.dumps(out, sort_keys=True), flush=True)
""" % str(MODULE_DIR)


class CheckpointProcessTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.flag_dir = self.root / "flags"
        self.flag_dir.mkdir()

    def _start_child(self, mode, catalog_dir, review_dir, views):
        return subprocess.Popen(
            [sys.executable, "-B", "-I", "-c", CHILD_SCRIPT,
             str(catalog_dir), str(review_dir), mode, str(self.flag_dir),
             str(views[0]), str(views[3])],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )

    def _wait_flag(self, name, timeout=15):
        path = self.flag_dir / name
        deadline = time.time() + timeout
        while not path.exists():
            if time.time() > deadline:
                raise AssertionError(f"flag {name} never appeared")
            time.sleep(0.02)

    def _release(self, mode, stage):
        (self.flag_dir / f"release-{mode}-{stage}.flag").write_text("go")

    def _expected_json(self):
        return {
            "100": [[2, 2, None, None], ["quarantine", []]],
            "200": [[2, 2, None, None], ["lab", [1, 2]]],
            "300": [[None, 2, None, None], ["retain", []]],
            "400": [[None, None], ["retain", []]],
        }

    def test_park_at_captured_compact_old_views_then_complete(self):
        catalog, catalog_dir, views = build_r_scenario(self.root / "cap")
        review_dir = self.root / "cap" / "review"
        child = self._start_child("park-captured", catalog_dir, review_dir, views)
        try:
            self._wait_flag("park-captured-captured.flag")
            # While parked before any lot is handed over, another process
            # retires every old view (new bound == through).
            catalog.compact(views[3])
            self.assertEqual(catalog.current_view(), views[3])
            self._release("park-captured", "captured")
            out, err = child.communicate(timeout=60)
            self.assertEqual(child.returncode, 0, err)
            line = next(line for line in out.splitlines()
                        if line.startswith("RESULT "))
            self.assertEqual(
                json.loads(line[len("RESULT "):]), self._expected_json())
        finally:
            if child.poll() is None:
                child.kill()
                child.communicate()

        # The parent reopens the durable report against the fully retired catalog.
        reopened = RecallReview(CalibrationCatalog(catalog_dir), review_dir)
        for lot in (100, 200, 300, 400):
            self.assertEqual(reopened.impact(lot), EXPECTED_IMPACT[lot])
            self.assertEqual(reopened.action(lot), EXPECTED_ACTION[lot])
        reopened.close()

    def test_kill_at_captured_leaves_no_report(self):
        _catalog, catalog_dir, views = build_r_scenario(self.root / "killcap")
        review_dir = self.root / "killcap" / "review"
        child = self._start_child("kill-captured", catalog_dir, review_dir, views)
        self._wait_flag("kill-captured-captured.flag")
        child.kill()
        child.communicate(timeout=15)
        self.assertNotEqual(child.returncode, 0)
        self.assertFalse((review_dir / "recall-report.json").exists())
        reopened = RecallReview(CalibrationCatalog(catalog_dir), review_dir)
        self.assertIsNone(reopened.impact(100))
        self.assertIsNone(reopened.action(100))
        self.assertEqual(list(review_dir.glob(".recall-*.tmp")), [])

    def test_reassess_after_kill_at_captured_completes(self):
        _catalog, catalog_dir, views = build_r_scenario(self.root / "recover")
        review_dir = self.root / "recover" / "review"
        killed = self._start_child("kill-captured", catalog_dir, review_dir, views)
        self._wait_flag("kill-captured-captured.flag")
        killed.kill()
        killed.communicate(timeout=15)
        self.assertFalse((review_dir / "recall-report.json").exists())

        # A fresh process re-runs the same report in the same directory; the
        # released flock and absent staging must not block completion.
        child = self._start_child("plain", catalog_dir, review_dir, views)
        out, err = child.communicate(timeout=60)
        self.assertEqual(child.returncode, 0, err)
        line = next(line for line in out.splitlines()
                    if line.startswith("RESULT "))
        self.assertEqual(
            json.loads(line[len("RESULT "):]), self._expected_json())
        reopened = RecallReview(CalibrationCatalog(catalog_dir), review_dir)
        for lot in (100, 200, 300, 400):
            self.assertEqual(reopened.impact(lot), EXPECTED_IMPACT[lot])
            self.assertEqual(reopened.action(lot), EXPECTED_ACTION[lot])
        self.assertEqual(list(review_dir.glob(".recall-q-*.bin")), [])
        reopened.close()

    def test_kill_at_visible_preserves_complete_report(self):
        catalog, catalog_dir, views = build_r_scenario(self.root / "killvis")
        review_dir = self.root / "killvis" / "review"
        child = self._start_child("park-visible", catalog_dir, review_dir, views)
        try:
            self._wait_flag("park-visible-visible.flag")
            # The report is already durable and queryable from another opener
            # while the call is still parked in its visible callback.
            live = RecallReview(CalibrationCatalog(catalog_dir), review_dir)
            self.assertEqual(live.impact(100), EXPECTED_IMPACT[100])
            self.assertEqual(live.action(200), EXPECTED_ACTION[200])
            live.close()
            # Terminate the assess process at the visible observation point.
            child.kill()
            child.communicate(timeout=15)
        finally:
            if child.poll() is None:
                child.kill()
                child.communicate()

        # Retire the original views too; the reopen needs neither them nor
        # the lot input.
        catalog.compact(views[3])
        reopened = RecallReview(CalibrationCatalog(catalog_dir), review_dir)
        for lot in (100, 200, 300, 400):
            self.assertEqual(reopened.impact(lot), EXPECTED_IMPACT[lot], lot)
            self.assertEqual(reopened.action(lot), EXPECTED_ACTION[lot], lot)
        with self.assertRaises(ValueError):
            reopened.assess(acceptance_lots(), issued=views[0], through=views[3])
        reopened.close()


class MemoryLimitProbeTest(unittest.TestCase):
    @unittest.skipUnless(os.environ.get("RECALL_MEM_PROBE") == "1",
                         "set RECALL_MEM_PROBE=1 for the 64 MiB load probe")
    def test_probe_under_64mib(self):
        probe = Path(__file__).with_name("recall_mem_probe.py")
        result = subprocess.run(
            ["bash", "-c",
             f"ulimit -v 65536; {sys.executable} -B -I {probe}"],
            capture_output=True, text=True, timeout=600,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("PROBE_OK", result.stdout)


if __name__ == "__main__":
    unittest.main()

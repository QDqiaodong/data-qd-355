"""Tests for InspectionDesk scheduling and power-on interlocking."""

import json
import os
import subprocess
import sys
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from calibration import (
    AmbiguousCalibration,
    CalibrationCatalog,
    CorruptCatalog,
    ExpiredView,
    InspectionDesk,
    Revision,
)

MODULE_DIR = Path(__file__).resolve().parent


def revision(instrument, channel, calibration, start, stop, ppm):
    return Revision(instrument, channel, calibration, start, stop, ppm)


class DeskTestBase(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.catalog_dir = self.root / "catalog"
        self.desk_dir = self.root / "desk"
        self.catalog = CalibrationCatalog(self.catalog_dir)

    def registry(self):
        return json.loads(
            (self.catalog_dir / "inspection-registry.json").read_bytes()
        )

    def issued_jobs(self):
        # Registry keys are "<resolved desk dir>\\0<job>"; compare job names.
        return sorted(key.split("\0", 1)[1]
                      for key in self.registry()["issued"])


class ValidationTests(DeskTestBase):
    def test_jobs_container_and_count(self):
        good = [("J", 1, [("S", "M", "c", 0, 0)])]
        InspectionDesk(self.catalog, self.desk_dir, good)
        for bad in ([], "nope", [("J", 1, [("S", "M", "c", 0, 0)])] * 11):
            with self.subTest(bad=type(bad)):
                with self.assertRaises(ValueError):
                    InspectionDesk(self.catalog, self.desk_dir / "x", bad)

    def test_job_name_and_duration_rules(self):
        base = [("S", "M", "c", 0, 0)]
        for bad_job in ["", "x" * 101, 5]:
            with self.assertRaises(ValueError):
                InspectionDesk(self.catalog, self.desk_dir / "a",
                               [(bad_job, 1, base)])
        for bad_duration in [0, -1, 1.0, True]:
            with self.assertRaises(ValueError):
                InspectionDesk(self.catalog, self.desk_dir / "b",
                               [("J", bad_duration, base)])

    def test_duplicate_job_names_rejected(self):
        with self.assertRaises(ValueError):
            InspectionDesk(
                self.catalog, self.desk_dir,
                [("J", 1, [("S", "M", "c", 0, 0)]),
                 ("J", 2, [("S", "M", "c", 0, 0)])],
            )

    def test_candidate_count_and_distinctness(self):
        for empty in ([], tuple()):
            with self.assertRaises(ValueError):
                InspectionDesk(self.catalog, self.desk_dir / "e",
                               [("J", 1, empty)])
        five = [("S", "M", "c", i, 0) for i in range(5)]
        with self.assertRaises(ValueError):
            InspectionDesk(self.catalog, self.desk_dir / "f", [("J", 1, five)])
        with self.assertRaises(ValueError):
            InspectionDesk(
                self.catalog, self.desk_dir / "g",
                [("J", 1, [("S", "M", "c", 0, 0), ("S", "M", "c", 0, 0)])],
            )
        # The same candidate may legitimately appear in different work orders.
        InspectionDesk(
            self.catalog, self.desk_dir / "h",
            [("J1", 1, [("S", "M", "c", 0, 0)]),
             ("J2", 1, [("S", "M", "c", 0, 0)])],
        )

    def test_name_interval_and_ppm_rules(self):
        def build(option):
            return InspectionDesk(self.catalog, self.desk_dir / option[0],
                                  [("J", 1, [option[1]])])
        cases = [
            ("station", [("", "M", "c", 0, 0)]),
            ("instrument", [("S", "", "c", 0, 0)]),
            ("channel", [("S", "M", "", 0, 0)]),
            ("long", [("S", "M", "c" * 101, 0, 0)]),
            ("neg-start", [("S", "M", "c", -1, 0)]),
            ("bool-start", [("S", "M", "c", True, 0)]),
            ("neg-ppm", [("S", "M", "c", 0, -1)]),
            ("float-ppm", [("S", "M", "c", 0, 1.5)]),
        ]
        for label, option in cases:
            with self.subTest(label=label):
                with self.assertRaises(ValueError):
                    build((label, option))
        # A candidate starting exactly at the maximum instant 1e9 is legal
        # (its begin would require now == 1e9); only starts past it are not.
        InspectionDesk(self.catalog, self.desk_dir / "edge",
                       [("J", 1, [("S", "M", "c", 10**9, 0)])])

    def test_reopen_with_different_jobs_raises(self):
        jobs = [("J", 1, [("S", "M", "c", 0, 0)])]
        InspectionDesk(self.catalog, self.desk_dir, jobs)
        with self.assertRaises(ValueError):
            InspectionDesk(self.catalog, self.desk_dir,
                           [("J", 2, [("S", "M", "c", 0, 0)])])
        # The identical order reopens cleanly.
        InspectionDesk(self.catalog, self.desk_dir, jobs)

    def test_non_catalog_rejected(self):
        with self.assertRaises(ValueError):
            InspectionDesk("not-a-catalog", self.desk_dir,
                           [("J", 1, [("S", "M", "c", 0, 0)])])

    def test_now_validation(self):
        self.catalog.publish([revision("M", "c", "cal", 0, 100, 0)])
        desk = InspectionDesk(self.catalog, self.desk_dir,
                              [("J", 5, [("S", "M", "c", 10, 0)])])
        for bad_now in (-1, 10**9 + 1, 1.0, True):
            with self.assertRaises(ValueError):
                desk.plan(bad_now)


class PlanTests(DeskTestBase):
    def _publish_cover(self, instrument="M", channel="c", ppm=10,
                       start=0, stop=1000, name="cal"):
        return self.catalog.publish(
            [revision(instrument, channel, name, start, stop, ppm)])

    def test_plan_returns_current_view_and_indices(self):
        view = self._publish_cover()
        desk = InspectionDesk(
            self.catalog, self.desk_dir,
            [("J1", 5, [("S1", "M", "c", 10, 20)]),
             ("J2", 5, [("S2", "M", "c", 20, 20)])],
        )
        got_view, choices = desk.plan(0)
        self.assertEqual(got_view, view)
        # Touching half-open windows [10,15) and [15,20) do not overlap.
        self.assertEqual(choices, (0, 0))

    def test_none_for_uncovered_and_for_no_feasible_candidate(self):
        self._publish_cover(start=0, stop=12)  # does not cover [10,15)
        desk = InspectionDesk(
            self.catalog, self.desk_dir,
            [("J1", 5, [("S1", "M", "c", 10, 20)]),
             ("J2", 5, [("S2", "M2", "c2", 10, 20)])],
        )
        _view, choices = desk.plan(0)
        self.assertEqual(choices, (None, None))

    def test_start_before_now_excluded(self):
        self._publish_cover(ppm=10, stop=1000)
        desk = InspectionDesk(
            self.catalog, self.desk_dir,
            [("J", 5, [("S", "M", "c", 10, 20), ("S", "M", "c", 20, 20)])],
        )
        self.assertEqual(desk.plan(11)[1], (1,))
        self.assertEqual(desk.plan(20)[1], (1,))
        self.assertEqual(desk.plan(21)[1], (None,))

    def test_staggered_instrument_required_for_two_jobs(self):
        # Both jobs could share gauge M1, but their windows overlap, so the
        # second job must take the different-instrument candidate to schedule.
        self.catalog.publish([
            revision("M1", "c1", "a", 0, 1000, 5),
            revision("M1", "c2", "b", 0, 1000, 5),
            revision("M2", "c3", "d", 0, 1000, 5),
        ])
        jobs = [
            ("J1", 10, [("S1", "M1", "c1", 100, 10)]),
            ("J2", 10, [("S2", "M1", "c2", 105, 10),
                        ("S3", "M2", "c3", 105, 10)]),
        ]
        desk = InspectionDesk(self.catalog, self.desk_dir, jobs)
        self.assertEqual(desk.plan(0)[1], (0, 1))

    def test_station_exclusivity_blocks_different_gauge_on_same_desk(self):
        self.catalog.publish([
            revision("M1", "c1", "a", 0, 1000, 1),
            revision("M2", "c2", "b", 0, 1000, 1),
        ])
        jobs = [
            ("J1", 10, [("S1", "M1", "c1", 0, 5)]),
            # Same station, different gauge, overlapping window: desk conflict.
            ("J2", 10, [("S1", "M2", "c2", 2, 5)]),
        ]
        desk = InspectionDesk(self.catalog, self.desk_dir, jobs)
        self.assertEqual(desk.plan(0)[1], (0, None))

    def test_gauge_and_channel_exclusivity(self):
        self.catalog.publish([
            revision("M1", "c1", "a", 0, 1000, 1),
            revision("M1", "cX", "a2", 0, 1000, 1),
        ])
        jobs = [
            ("J1", 10, [("S1", "M1", "c1", 0, 5)]),
            # Different station but the same gauge, different channel: the
            # gauge (and therefore every channel on it) is exclusive.
            ("J3", 10, [("S9", "M1", "cX", 2, 5)]),
        ]
        desk = InspectionDesk(self.catalog, self.desk_dir, jobs)
        self.assertEqual(desk.plan(0)[1], (0, None))

    def test_touching_windows_share_resources_freely(self):
        self.catalog.publish([revision("M1", "c1", "a", 0, 1000, 1)])
        jobs = [
            ("J1", 5, [("S1", "M1", "c1", 0, 5)]),
            ("J2", 5, [("S1", "M1", "c1", 5, 5)]),
        ]
        desk = InspectionDesk(self.catalog, self.desk_dir, jobs)
        # Half-open [0,5) and [5,10) never overlap, so both schedule.
        self.assertEqual(desk.plan(0)[1], (0, 0))

    def test_maximizes_count_then_lexicographic_with_none_last(self):
        self.catalog.publish([
            revision("M1", "c", "a", 0, 1000, 1),
            revision("M2", "c", "b", 0, 1000, 1),
            revision("M3", "c", "d", 0, 1000, 1),
        ])
        # J0 and J1 fight over M1 in overlapping windows; J2 offers a route so
        # both can run, while a smaller-index choice would reduce the count.
        jobs = [
            ("J0", 10, [("S0", "M1", "c", 0, 5), ("S0", "M2", "c", 0, 5)]),
            ("J1", 10, [("S1", "M1", "c", 2, 5)]),
            ("J2", 10, [("S2", "M3", "c", 2, 5)]),
        ]
        desk = InspectionDesk(self.catalog, self.desk_dir, jobs)
        # All three schedule: J0 yields M1 by taking option 1, J1 takes 0.
        self.assertEqual(desk.plan(0)[1], (1, 0, 0))

    def test_lexicographic_ordering_prefers_smaller_index_over_none(self):
        self.catalog.publish([
            revision("M1", "c", "a", 0, 1000, 1),
            revision("M2", "c", "b", 0, 1000, 1),
        ])
        # J1 can only use M1; J0's option 0 also needs M1 in the same window,
        # so a two-job solution forces J0 onto option 1 (M2).  Among equal
        # counts the smallest tuple is (1, 0) rather than (0, None).
        jobs = [
            ("J0", 10, [("S0", "M1", "c", 0, 5), ("S0", "M2", "c", 0, 5)]),
            ("J1", 10, [("S1", "M1", "c", 0, 5)]),
        ]
        desk = InspectionDesk(self.catalog, self.desk_dir, jobs)
        self.assertEqual(desk.plan(0)[1], (1, 0))

    def test_ppm_limit_uses_absolute_value_boundary(self):
        self.catalog.publish([revision("M", "c", "a", 0, 1000, -11)])
        jobs = [
            ("tight", 5, [("S", "M", "c", 0, 10)]),
            ("loose", 5, [("S", "M", "c", 0, 11)]),
        ]
        desk = InspectionDesk(self.catalog, self.desk_dir, jobs)
        self.assertEqual(desk.plan(0)[1], (None, 0))

    def test_middle_overlap_ambiguity_removes_candidate(self):
        self.catalog.publish([revision("M", "c", "base", 0, 1000, 5)])
        desk = InspectionDesk(
            self.catalog, self.desk_dir,
            [("J", 10, [("S", "M", "c", 200, 10)])],
        )
        self.assertEqual(desk.plan(0)[1], (0,))
        # An overlapping identity covering only the middle of the window.
        self.catalog.publish([revision("M", "c", "mid", 204, 208, 5)])
        self.assertEqual(desk.plan(0)[1], (None,))

    def test_running_trial_blocks_candidates_even_past_expected_end(self):
        self.catalog.publish([
            revision("M1", "c1", "a", 0, 1000, 1),
            revision("M2", "c2", "b", 0, 1000, 1),
        ])
        jobs = [
            ("running", 5, [("S1", "M1", "c1", 0, 5)]),
            ("next", 5, [("S1", "M2", "c2", 5, 5),       # held station S1
                         ("S8", "M1", "c1", 5, 5),       # held gauge M1
                         ("S8", "M2", "c2", 50, 5)]),    # free station + gauge
        ]
        desk = InspectionDesk(self.catalog, self.desk_dir, jobs)
        self.assertEqual(desk.begin("running", 0, 0), ("started", 1))
        # Long after the planned end (t=5), the trial still holds S1 and M1;
        # only candidate 2 starts at t>=50 and avoids both held resources.
        _view, choices = desk.plan(50)
        self.assertEqual(choices, (None, 2))
        desk.finish("running")
        # After the actual completion the held station/gauge are released, so
        # at plan time 0 candidate 0 is again the lexicographically smallest
        # feasible choice for the not-yet-started "next" work order.
        self.assertEqual(desk.plan(0)[1], (None, 0))

    def test_finished_trial_frees_resources_and_is_not_rescheduled(self):
        self.catalog.publish([revision("M1", "c1", "a", 0, 1000, 1)])
        jobs = [
            ("done", 5, [("S1", "M1", "c1", 0, 5)]),
            ("later", 5, [("S1", "M1", "c1", 6, 5)]),
        ]
        desk = InspectionDesk(self.catalog, self.desk_dir, jobs)
        desk.begin("done", 0, 0)
        desk.finish("done")
        # The finished job stays None; the later job now gets the free desk.
        self.assertEqual(desk.plan(0)[1], (None, 0))


class BeginFinishTests(DeskTestBase):
    def setUp(self):
        super().setUp()
        self.catalog.publish([
            revision("M1", "c1", "a", 0, 1000, 5),
            revision("M2", "c2", "b", 0, 1000, 5),
        ])
        self.jobs = [
            ("J1", 10, [("S1", "M1", "c1", 100, 10)]),
            ("J2", 10, [("S2", "M1", "c1", 105, 10),
                        ("S3", "M2", "c2", 105, 10)]),
        ]
        self.desk = InspectionDesk(self.catalog, self.desk_dir, self.jobs)

    def test_started_returns_view_and_replay_is_idempotent(self):
        status, view = self.desk.begin("J1", 0, 100)
        self.assertEqual((status, view), ("started", 1))
        # Re-sending the identical request returns the same view without
        # touching any resource state.
        self.assertEqual(self.desk.begin("J1", 0, 100), ("started", 1))
        registry = self.registry()
        self.assertEqual(len(registry["issued"]), 1)

    def test_time_mismatch_and_unknown_arguments_raise(self):
        with self.assertRaises(ValueError):
            self.desk.begin("J1", 0, 99)
        with self.assertRaises(ValueError):
            self.desk.begin("J1", 0, 101)
        with self.assertRaises(ValueError):
            self.desk.begin("J1", 5, 100)  # option index out of range
        with self.assertRaises(ValueError):
            self.desk.begin("ghost", 0, 0)
        with self.assertRaises(ValueError):
            self.desk.begin(7, 0, 100)
        with self.assertRaises(ValueError):
            self.desk.begin("J1", 0, 100, checkpoint="not-callable")

    def test_switching_candidate_of_started_job_raises(self):
        self.desk.begin("J2", 1, 105)
        with self.assertRaises(ValueError):
            self.desk.begin("J2", 0, 105)
        # The original request still replays.
        self.assertEqual(self.desk.begin("J2", 1, 105), ("started", 1))

    def test_busy_before_calibration_and_rejection_reserves_nothing(self):
        self.desk.begin("J1", 0, 100)  # holds S1 and gauge M1 until finish
        # J2 option 0 shares gauge M1 -> busy even though calibration is fine.
        self.assertEqual(self.desk.begin("J2", 0, 105), ("busy", None))
        self.assertNotIn("J2", self.issued_jobs())

    def test_calibration_rejection_does_not_reserve(self):
        # Withdraw coverage so the J1 window is no longer uniquely covered.
        self.catalog.publish([revision("M1", "c1", "a", 0, 1000, None)])
        self.assertEqual(self.desk.begin("J1", 0, 100), ("calibration", None))
        self.assertEqual(self.registry()["issued"], {})

    def test_overlapping_publication_after_park_rejects(self):
        events = []

        def checkpoint(stage):
            events.append(stage)
            if stage == "pending":
                # Another process publishes an overlapping calibration that
                # only covers the middle of the measurement window.
                self.catalog.publish(
                    [revision("M1", "c1", "intruder", 103, 107, 1)])

        self.assertEqual(
            self.desk.begin("J1", 0, 100, checkpoint=checkpoint),
            ("calibration", None),
        )
        self.assertEqual(events, ["pending"])
        self.assertEqual(self.registry()["issued"], {})

    def test_finish_rules_and_repeated_confirmation(self):
        with self.assertRaises(ValueError):
            self.desk.finish("J1")  # never powered on
        with self.assertRaises(ValueError):
            self.desk.finish("ghost")
        self.desk.begin("J1", 0, 100)
        self.assertIsNone(self.desk.finish("J1"))
        self.assertIsNone(self.desk.finish("J1"))  # repeated confirmation ok

    def test_replay_after_finish_returns_original_view_without_resource(self):
        self.desk.begin("J1", 0, 100)
        self.desk.finish("J1")
        # Retire the witnessed view; the replay still hands back the stored one.
        self.catalog.compact(1)
        self.assertEqual(self.desk.begin("J1", 0, 100), ("started", 1))
        # And it did not re-occupy: a later job can take the freed gauge on a
        # fresh window covered by a new revision.
        self.catalog.publish([revision("M1", "c1", "a", 200, 300, 5)])
        later_jobs = [("J3", 10, [("S7", "M1", "c1", 200, 10)])]
        later = InspectionDesk(self.catalog, self.desk_dir / "later", later_jobs)
        self.assertEqual(later.begin("J3", 0, 200), ("started", 2))

    def test_occupancy_is_global_across_desk_directories(self):
        # Two separate desk directories against the same catalog must not
        # double-book a shared gauge, even before either trial is finished.
        self.catalog.publish([
            revision("M1", "c1", "a", 0, 1000, 1),
            revision("M2", "c2", "b", 0, 1000, 1),
        ])
        view = self.catalog.current_view()
        desk_a = InspectionDesk(
            self.catalog, self.desk_dir / "a",
            [("A", 10, [("S1", "M1", "c1", 0, 5)])],
        )
        desk_b = InspectionDesk(
            self.catalog, self.desk_dir / "b",
            [("B", 10, [("S2", "M1", "c1", 2, 5),
                        ("S3", "M2", "c2", 2, 5)])],
        )
        self.assertEqual(desk_a.begin("A", 0, 0), ("started", view))
        # B's gauge-sharing candidate is blocked by A in another directory.
        self.assertEqual(desk_b.begin("B", 0, 2), ("busy", None))
        # Its different-gauge candidate starts normally.
        self.assertEqual(desk_b.begin("B", 1, 2), ("started", view))
        # And desk A's plan observes the gauge held by desk B's trial too.
        self.assertEqual(
            InspectionDesk(
                self.catalog, self.desk_dir / "c",
                [("C", 10, [("S9", "M2", "c2", 3, 5)])],
            ).plan(0)[1],
            (None,),
        )

    def test_same_job_name_in_different_desks_stays_distinct(self):
        # Job names only need to be unique within one work order, so two desks
        # may each run a job literally named "JOB" without their issues or
        # completions colliding (provided the gauges do not overlap).
        self.catalog.publish([
            revision("M1", "c1", "a", 0, 1000, 1),
            revision("M2", "c2", "b", 0, 1000, 1),
        ])
        view = self.catalog.current_view()
        desk_one = InspectionDesk(
            self.catalog, self.desk_dir / "one",
            [("JOB", 5, [("S1", "M1", "c1", 0, 5)])],
        )
        desk_two = InspectionDesk(
            self.catalog, self.desk_dir / "two",
            [("JOB", 5, [("S2", "M2", "c2", 0, 5)])],
        )
        self.assertEqual(desk_one.begin("JOB", 0, 0), ("started", view))
        # A different gauge means the identically named job in the other desk
        # is an independent work order and starts normally.
        self.assertEqual(desk_two.begin("JOB", 0, 0), ("started", view))
        self.assertEqual(sorted(self.registry()["issued"]), [
            f"{str((self.desk_dir / 'one').resolve())}\0JOB",
            f"{str((self.desk_dir / 'two').resolve())}\0JOB",
        ])
        # Completing one does not touch the other's still-running issue.
        self.assertIsNone(desk_one.finish("JOB"))
        self.assertEqual(desk_two.begin("JOB", 0, 0), ("started", view))


class DurabilityAndReopenTests(DeskTestBase):
    def test_state_survives_reopen(self):
        self.catalog.publish([revision("M1", "c1", "a", 0, 1000, 1)])
        jobs = [
            ("J1", 5, [("S1", "M1", "c1", 0, 5)]),
            ("J2", 5, [("S2", "M1", "c1", 6, 5)]),
        ]
        desk = InspectionDesk(self.catalog, self.desk_dir, jobs)
        desk.begin("J1", 0, 0)
        reopened = InspectionDesk(self.catalog, self.desk_dir, jobs)
        # Still running: J2 cannot take gauge M1.
        self.assertEqual(reopened.begin("J2", 0, 6), ("busy", None))
        reopened.finish("J1")
        reopened2 = InspectionDesk(self.catalog, self.desk_dir, jobs)
        self.assertEqual(reopened2.begin("J2", 0, 6), ("started", 1))

    def test_corrupt_manifest_raises_corrupt_catalog(self):
        self.catalog.publish([revision("M", "c", "a", 0, 100, 0)])
        jobs = [("J", 5, [("S", "M", "c", 0, 0)])]
        InspectionDesk(self.catalog, self.desk_dir, jobs)
        (self.desk_dir / "inspection-desk.json").write_text("{broken", encoding="utf-8")
        with self.assertRaises(CorruptCatalog):
            InspectionDesk(self.catalog, self.desk_dir, jobs)

    def test_corrupt_catalog_segment_propagates(self):
        self.catalog.publish([revision("M", "c", "a", 0, 100, 0)])
        desk = InspectionDesk(
            self.catalog, self.desk_dir,
            [("J", 5, [("S", "M", "c", 0, 0)])],
        )
        manifest_doc = json.loads((self.catalog_dir / "catalog.json").read_bytes())
        name = manifest_doc[1][0][0]
        segment = self.catalog_dir / f"segment-{name}.jsonl"
        raw = segment.read_bytes()
        segment.write_bytes(raw[:-1] + b"Z")
        with self.assertRaises(CorruptCatalog):
            desk.plan(0)
        with self.assertRaises(CorruptCatalog):
            desk.begin("J", 0, 0)

    def test_expired_view_does_not_affect_plan_which_uses_latest(self):
        # Retirement removes old explicit views but plan always judges on the
        # current view, so a compacted catalog still plans normally.
        view = self.catalog.publish([revision("M", "c", "a", 0, 100, 0)])
        self.catalog.compact(view)
        desk = InspectionDesk(
            self.catalog, self.desk_dir,
            [("J", 5, [("S", "M", "c", 0, 0)])],
        )
        got_view, choices = desk.plan(0)
        self.assertEqual(got_view, view)
        self.assertEqual(choices, (0,))
        with self.assertRaises(ExpiredView):
            self.catalog.resolve("M", "c", 0, view=0)


# ---------------------------------------------------------------------------
# Multi-process acceptance scenario.  A child process parks inside the begin
# checkpoint callbacks while the parent drives concurrent catalog publication
# and a competing process, then reopens the desk after a simulated lost reply.
# ---------------------------------------------------------------------------

CHILD_SCRIPT = r"""
import os, sys, time
sys.path.insert(0, %r)
from pathlib import Path
from calibration import CalibrationCatalog, InspectionDesk

catalog_dir = Path(sys.argv[1])
desk_dir = Path(sys.argv[2])
mode = sys.argv[3]
flag_dir = Path(sys.argv[4])
catalog = CalibrationCatalog(catalog_dir)
jobs = [
    ("J1", 10, [("S1", "M1", "c1", 100, 10)]),
    ("J2", 10, [("S2", "M1", "c1", 105, 10),
                ("S3", "M2", "c2", 105, 10)]),
]
desk = InspectionDesk(catalog, desk_dir, jobs)


def checkpoint(stage):
    # Every mode uses its own flag and release names so concurrent and
    # sequential children never trip over one another's files.
    (flag_dir / f"{mode}-{stage}").write_text("seen")
    release = flag_dir / f"release-{mode}-{stage}"
    while not release.exists():
        time.sleep(0.02)


if mode == "j1-reject":
    # Parks at pending while the parent publishes an overlapping calibration.
    result = desk.begin("J1", 0, 100, checkpoint=checkpoint)
elif mode == "j1-issue":
    # Parks at pending and again after the durable, visible issue.
    result = desk.begin("J1", 0, 100, checkpoint=checkpoint)
elif mode == "contend":
    result = desk.begin("J1", 0, 100)
elif mode == "j2-busy":
    result = desk.begin("J2", 0, 105)
elif mode == "j2-racer":
    # J2's shared-gauge candidate, used for the cross-project contention test.
    result = desk.begin("J2", 0, 105, checkpoint=checkpoint)
elif mode == "j2-alt":
    result = desk.begin("J2", 1, 105)
elif mode == "j3-blocked":
    j3_jobs = [("J3", 10, [("S9", "M1", "c1", 110, 10)])]
    j3_desk = InspectionDesk(catalog, desk_dir / "j3", j3_jobs)
    result = j3_desk.begin("J3", 0, 110)
elif mode == "replay-j1":
    result = desk.begin("J1", 0, 100)
else:
    raise SystemExit(f"unknown mode {mode}")
print(repr(result), flush=True)
""" % str(MODULE_DIR)


class MultiProcessAcceptanceTests(DeskTestBase):
    def _start_child(self, mode):
        self._mode = mode
        return subprocess.Popen(
            [sys.executable, "-B", "-I", "-c", CHILD_SCRIPT,
             str(self.catalog_dir), str(self.desk_dir), mode, str(self.flag_dir)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )

    def _release(self, stage, mode=None):
        mode = mode or self._mode
        (self.flag_dir / f"release-{mode}-{stage}").write_text("go")

    def _wait_flag(self, name, timeout=10):
        path = self.flag_dir / name
        deadline = time.time() + timeout
        while not path.exists():
            if time.time() > deadline:
                raise AssertionError(f"flag {name} never appeared")
            time.sleep(0.02)

    def setUp(self):
        super().setUp()
        self.flag_dir = self.root / "flags"
        self.flag_dir.mkdir()
        # Gauge M1 carries two channels (c1 for both jobs); gauge M2 is the
        # staggered alternative that lets both jobs be scheduled.
        self.catalog.publish([
            revision("M1", "c1", "base", 0, 1000, 5),
            revision("M2", "c2", "base", 0, 1000, 5),
        ])
        self.jobs = [
            ("J1", 10, [("S1", "M1", "c1", 100, 10)]),
            ("J2", 10, [("S2", "M1", "c1", 105, 10),
                        ("S3", "M2", "c2", 105, 10)]),
        ]
        self.desk = InspectionDesk(self.catalog, self.desk_dir, self.jobs)

    def _drain(self, proc):
        out, err = proc.communicate(timeout=20)
        self.assertEqual(proc.returncode, 0, err)
        return out.strip()

    def test_full_acceptance_scenario(self):
        # 1) Planning staggers the shared gauge so both jobs can be arranged.
        self.assertEqual(self.desk.plan(0)[1], (0, 1))

        # 2) J1 parks in pending while an overlapping middle calibration is
        #    published; its issue must be refused with no resource taken.
        child = self._start_child("j1-reject")
        self._wait_flag("j1-reject-pending")
        # Other processes keep full catalog/desk access while it is parked.
        self.assertEqual(self.catalog.current_view(), 1)
        self.catalog.publish([revision("M1", "c1", "middle", 103, 107, 1)])
        self.assertEqual(self.catalog.current_view(), 2)
        self._release("pending")
        self.assertEqual(self._drain(child), "('calibration', None)")
        self.assertEqual(self.registry()["issued"], {})

        # 3) Remove the obstruction; J1 now issues and parks after durability.
        self.catalog.publish([revision("M1", "c1", "middle", 103, 107, None)])
        child = self._start_child("j1-issue")
        self._wait_flag("j1-issue-pending")
        self._release("pending")
        self._wait_flag("j1-issue-issued")
        # The issue is durable and visible to another process before the
        # parked call returns (the issued observation point holds no lock).
        other = InspectionDesk(self.catalog, self.desk_dir, self.jobs)
        self.assertEqual(other.begin("J1", 0, 100), ("started", 3))
        # A plan in another process also proceeds while this call is parked;
        # J1 is already issued (None), and J2 must take its staggered gauge M2
        # because option 0 needs the gauge M1 that J1 still holds.
        planned_view, planned = other.plan(0)
        self.assertEqual(planned_view, 3)
        self.assertEqual(planned, (None, 1))
        self._release("issued")
        self.assertEqual(self._drain(child), "('started', 3)")

        # 3b) At most one project can hold a shared resource.  A contender for
        #     the same work order while it is running only sees its receipt.
        contender = self._start_child("contend")
        self.assertEqual(self._drain(contender), "('started', 3)")

        # 4) Simulate a lost reply: reopen with no in-process state.  The
        #    original issue and occupancy are retained.
        reopened = InspectionDesk(self.catalog, self.desk_dir, self.jobs)
        self.assertEqual(reopened.begin("J1", 0, 100), ("started", 3))

        # 5) J2's shared-gauge candidate is busy; the staggered gauge starts.
        self.assertEqual(self._drain(self._start_child("j2-busy")),
                         "('busy', None)")
        self.assertEqual(self._drain(self._start_child("j2-alt")),
                         "('started', 3)")

        # 6) A next trial on another station starting exactly at J1's expected
        #    end still cannot take the shared gauge before actual completion.
        #    The child creates its own J3 desk under desk_dir/j3.
        self.assertEqual(self._drain(self._start_child("j3-blocked")),
                         "('busy', None)")

        # 7) Confirming the actual completion frees the gauge; the J3 request
        #    that was refused before can now be granted.  The child already
        #    created this desk, so the parent reopens it with the same order.
        self.assertIsNone(reopened.finish("J1"))
        j3_jobs = [("J3", 10, [("S9", "M1", "c1", 110, 10)])]
        j3 = InspectionDesk(self.catalog, self.desk_dir / "j3", j3_jobs)
        self.assertEqual(j3.begin("J3", 0, 110), ("started", 3))

        # 8) Re-sending J1's original request does not reclaim the gauge and
        #    keeps returning the original witnessed view.
        self.assertEqual(self._drain(self._start_child("replay-j1")),
                         "('started', 3)")
        # J3 keeps running undisturbed.
        self.assertEqual(j3.begin("J3", 0, 110), ("started", 3))

        # 9) Ordinary resolve still answers each view as originally witnessed.
        self.assertEqual(
            self.catalog.resolve("M1", "c1", 105, view=1).revision.calibration,
            "base",
        )
        with self.assertRaises(AmbiguousCalibration):
            self.catalog.resolve("M1", "c1", 105, view=2)
        self.assertEqual(
            self.catalog.resolve("M1", "c1", 105, view=3).revision.calibration,
            "base",
        )

    def test_kill_at_pending_leaves_no_right(self):
        child = self._start_child("j1-issue")
        self._wait_flag("j1-issue-pending")
        child.kill()
        child.communicate(timeout=10)
        self.assertEqual(self.registry()["issued"], {})
        # A fresh process can still issue cleanly.
        self.assertEqual(self.desk.begin("J1", 0, 100), ("started", 1))

    def test_kill_after_issued_preserves_occupancy(self):
        child = self._start_child("j1-issue")
        self._wait_flag("j1-issue-pending")
        self._release("pending")
        self._wait_flag("j1-issue-issued")
        child.kill()
        child.communicate(timeout=10)
        reopened = InspectionDesk(self.catalog, self.desk_dir, self.jobs)
        self.assertEqual(reopened.begin("J1", 0, 100), ("started", 1))
        # Gauge M1 stays held: J2's shared-gauge candidate is busy.
        self.assertEqual(reopened.begin("J2", 0, 105), ("busy", None))

    def test_cross_project_contention_allows_only_one_winner(self):
        # J1 parks before its durable issue.  While it is parked another
        # project's different work order tries to take the same gauge M1 in an
        # overlapping window: there is nothing to block it yet, so it wins.
        # When J1's request resumes and re-validates it must then lose.
        first = self._start_child("j1-issue")
        self._wait_flag("j1-issue-pending")
        # J2's option 0 shares gauge M1 and starts at 105 within J1's window.
        racer = self._start_child("j2-racer")
        self._wait_flag("j2-racer-pending")
        # Let the racer commit; it parks again at issued, holding no lock.
        self._release("pending", mode="j2-racer")
        self._wait_flag("j2-racer-issued")
        # Now let J1 resume while the racer is still inside begin: its second
        # validation sees the gauge occupied and must lose without reserving.
        self._release("pending", mode="j1-issue")
        out, err = first.communicate(timeout=20)
        self.assertEqual(first.returncode, 0, err)
        self.assertEqual(out.strip(), "('busy', None)")
        # Finally release the winner's issued observation point.
        self._release("issued", mode="j2-racer")
        self.assertEqual(self._drain(racer), "('started', 1)")
        # Only the racer holds an issue; J1 never reserved anything.
        self.assertEqual(self.issued_jobs(), ["J2"])


class MemoryLimitProbeTest(unittest.TestCase):
    """Runs the full-size desk workflow inside a 64 MiB address space."""

    @unittest.skipUnless(os.environ.get("DESK_MEM_PROBE") == "1",
                         "set DESK_MEM_PROBE=1 to run the 64 MiB probe")
    def test_probe_under_64mib(self):
        probe = Path(__file__).with_name("desk_mem_probe.py")
        result = subprocess.run(
            ["bash", "-c",
             f"ulimit -v 65536; {sys.executable} -B -I {probe}"],
            capture_output=True, text=True, timeout=180,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("PROBE_OK", result.stdout)


if __name__ == "__main__":
    unittest.main()

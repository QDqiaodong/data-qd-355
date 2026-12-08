"""Tests for CalibrationCatalog.plan_rechecks (offline frame evidence plan)."""

import gzip
import os
import struct
import subprocess
import sys
import unittest
from tempfile import TemporaryDirectory
from pathlib import Path

from calibration import (
    AmbiguousCalibration,
    CalibrationCatalog,
    CorruptCatalog,
    ExpiredView,
    Revision,
    _plan_best_assignments,
    _plan_digest_output,
    _plan_scan_frame,
)

MAGIC = b"CAL1"
RECORD = struct.Struct(">QQq")
UINT64_MAX = (1 << 64) - 1
INT64_MIN = -(1 << 63)
INT64_MAX = (1 << 63) - 1
PLAIN_LIMIT = 72_000_000


def pack_records(records):
    return b"".join(RECORD.pack(pid, at, value) for pid, at, value in records)


def gzip_member(plain, *, level=9):
    return gzip.compress(plain, compresslevel=level, mtime=0)


def make_frame(records=(), *, plain=None, gz=None, corrupt_tail=False,
               truncate_gz=0, extra_gz=b"", declared_length=None, level=9):
    """Build one CAL1 frame.  Records are (pid, time, value) triples."""
    if gz is None:
        body_plain = pack_records(records) if plain is None else plain
        gz = gzip_member(body_plain, level=level)
    if corrupt_tail:
        mutated = bytearray(gz)
        mutated[-1] ^= 0xFF
        gz = bytes(mutated)
    if truncate_gz:
        gz = gz[:len(gz) - truncate_gz]
    payload = gz + extra_gz
    length = len(payload) if declared_length is None else declared_length
    return MAGIC + struct.pack(">I", length) + payload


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


def build_catalog(directory, *, second_adjustment=500):
    catalog = CalibrationCatalog(directory)
    first = catalog.publish([
        Revision("ins-1", "ch-1", "cal-a", 0, 10**12, 10),
    ])
    second = catalog.publish([
        Revision("ins-1", "ch-1", "cal-a", 0, 10**12, second_adjustment),
    ])
    return catalog, first, second


def scenario_requests(*, max_ppm=100):
    return [
        ((10, 20), 0, 10**12, max_ppm, INT64_MIN, INT64_MAX),
        ((10,), 0, 10**12, max_ppm, INT64_MIN, INT64_MAX),
        ((5,), 0, 10**12, max_ppm, INT64_MIN, INT64_MAX),
        ((30,), 0, 10**12, max_ppm, INT64_MIN, INT64_MAX),
    ]


def acceptance_stream(*, repair_tail=False, filler=200_000):
    # Frame 1: bad gzip tail.  Its (otherwise valid) payload holds point 5
    # and a version of point 10 that conflicts with frame 2's point 10.
    frame1_plain_records = [(5, 500, 100), (10, 600, 200)]
    if repair_tail:
        frame1 = make_frame(frame1_plain_records)
    else:
        frame1 = make_frame(frame1_plain_records, corrupt_tail=True)

    # Frame 2: a large good frame (many records across decompression chunks)
    # carrying the good version of 10 and point 20.
    frame2_records = [(10, 600, 201), (20, 700, 300)]
    frame2_records.extend(
        (1000 + index, 1000, 0) for index in range(filler)
    )
    frame2 = make_frame(frame2_records, level=1)

    # Frame 3: valid gzip whose plaintext exceeds 72,000,000 bytes.
    frame3 = make_frame(plain=b"\x00" * (PLAIN_LIMIT + 24))

    # Frame 4: a final good frame with a point that must stay assignable.
    frame4 = make_frame([(30, 800, 400)])
    return frame1 + frame2 + frame3 + frame4


class PlanRechecksAcceptanceTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.catalog, self.view1, self.view2 = build_catalog(self.directory)

    def test_acceptance_scenario_bad_tail(self):
        stream = ShortReadStream(acceptance_stream(), chunk=13)
        assignments, issues = self.catalog.plan_rechecks(
            "ins-1", "ch-1", stream, scenario_requests(), view=self.view1
        )
        self.assertEqual(assignments, (20, 10, None, 30))
        self.assertEqual(issues, ((1, "bad_gzip"), (3, "plain_limit")))

    def test_acceptance_scenario_bytes_stream_and_short_reads(self):
        data = acceptance_stream()
        for chunk in (1, 2, 3, 100, 4096):
            with self.subTest(chunk=chunk):
                stream = ShortReadStream(data, chunk=chunk)
                assignments, issues = self.catalog.plan_rechecks(
                    "ins-1", "ch-1", stream, scenario_requests(), view=self.view1
                )
                self.assertEqual(assignments, (20, 10, None, 30))
                self.assertEqual(issues, ((1, "bad_gzip"), (3, "plain_limit")))

    def test_repairing_tail_makes_10_conflicted_and_5_assignable(self):
        stream = ShortReadStream(acceptance_stream(repair_tail=True), chunk=9)
        assignments, issues = self.catalog.plan_rechecks(
            "ins-1", "ch-1", stream, scenario_requests(), view=self.view1
        )
        self.assertEqual(assignments, (20, None, 5, 30))
        self.assertEqual(issues, ((3, "plain_limit"),))

    def test_switching_to_over_limit_view_rejudges_same_points(self):
        data = acceptance_stream()
        assignments_v2, issues_v2 = self.catalog.plan_rechecks(
            "ins-1", "ch-1", ShortReadStream(data, chunk=17),
            scenario_requests(), view=self.view2,
        )
        self.assertEqual(assignments_v2, (None, None, None, None))
        self.assertEqual(issues_v2, ((1, "bad_gzip"), (3, "plain_limit")))

        # The original view remains queryable and the plan call did not mutate
        # the catalog or change its views.
        self.assertEqual(
            self.catalog.resolve("ins-1", "ch-1", 600, view=self.view1)
            .revision.adjustment_ppm, 10
        )
        self.assertEqual(
            self.catalog.resolve("ins-1", "ch-1", 600, view=self.view2)
            .revision.adjustment_ppm, 500
        )
        again, _ = self.catalog.plan_rechecks(
            "ins-1", "ch-1", ShortReadStream(data, chunk=17),
            scenario_requests(), view=self.view1,
        )
        self.assertEqual(again, (20, 10, None, 30))

    def test_adjustment_boundary_uses_absolute_value(self):
        data = acceptance_stream()
        requests = scenario_requests(max_ppm=10)
        assignments, _ = self.catalog.plan_rechecks(
            "ins-1", "ch-1", ShortReadStream(data), requests, view=self.view1
        )
        self.assertEqual(assignments, (20, 10, None, 30))
        requests = scenario_requests(max_ppm=9)
        assignments, _ = self.catalog.plan_rechecks(
            "ins-1", "ch-1", ShortReadStream(data), requests, view=self.view1
        )
        self.assertEqual(assignments, (None, None, None, None))

    def test_value_and_time_ranges_filter_points(self):
        data = acceptance_stream()
        # Point 10 has value 201/time 600 (good frame copy); point 20 is
        # (700, 300); point 30 is (800, 400).
        requests = [
            ((10, 20), 0, 650, 100, INT64_MIN, INT64_MAX),  # time cuts 20
            ((30,), 0, 10**12, 100, 0, 399),                # value cuts 30
            ((10,), 601, 10**12, 100, INT64_MIN, INT64_MAX),  # time too late
        ]
        assignments, _ = self.catalog.plan_rechecks(
            "ins-1", "ch-1", ShortReadStream(data), requests, view=self.view1
        )
        # req0: only 10 (t=600 < 650); req1: 30 value 400 out of [0,399];
        # req2: t=600 not in [601, ...).  Point 20/30 unused otherwise.
        self.assertEqual(assignments, (10, None, None))

    def test_half_open_time_window_includes_start_excludes_stop(self):
        frame = make_frame([(7, 101, 5)])
        requests = [
            ((7,), 0, 101, 100, INT64_MIN, INT64_MAX),    # t == stop -> out
            ((7,), 100, 102, 100, INT64_MIN, INT64_MAX),  # t=101 inside
        ]
        assignments, issues = self.catalog.plan_rechecks(
            "ins-1", "ch-1", ShortReadStream(frame), requests, view=self.view1
        )
        self.assertEqual(assignments, (None, 7))
        self.assertEqual(issues, ())


class FrameParsingTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.catalog = CalibrationCatalog(Path(temp.name))
        self.view = self.catalog.publish([
            Revision("ins", "ch", "c", 0, 10**12, 0),
        ])

    def plan_one(self, frame_data, request_ids=(1,), **request_overrides):
        request = [(tuple(request_ids), 0, 10**12, 100,
                    INT64_MIN, INT64_MAX)]
        request[0] = (request[0][0],
                      request_overrides.get("start", 0),
                      request_overrides.get("stop", 10**12),
                      request_overrides.get("max_ppm", 100),
                      request_overrides.get("low", INT64_MIN),
                      request_overrides.get("high", INT64_MAX))
        return self.catalog.plan_rechecks(
            "ins", "ch", ShortReadStream(frame_data, chunk=5),
            request, view=self.view,
        )

    def test_empty_stream_is_legal(self):
        assignments, issues = self.catalog.plan_rechecks(
            "ins", "ch", ShortReadStream(b""),
            [((1,), 0, 10, 0, INT64_MIN, INT64_MAX)], view=self.view,
        )
        self.assertEqual(assignments, (None,))
        self.assertEqual(issues, ())

    def test_bad_gzip_variants(self):
        bad_header_blob = b"not gzip!!!" * 3
        variants = {
            "corrupt_header": (
                MAGIC + struct.pack(">I", len(bad_header_blob))
                + bad_header_blob
            ),
            "truncated_member": make_frame([(1, 0, 0)], truncate_gz=6),
            "extra_bytes": make_frame([(1, 0, 0)], extra_gz=b"EXTRA"),
            "corrupt_trailer": make_frame([(1, 0, 0)], corrupt_tail=True),
        }
        for name, frame in variants.items():
            with self.subTest(name=name):
                assignments, issues = self.plan_one(frame)
                self.assertEqual(assignments, (None,))
                self.assertEqual(issues, ((1, "bad_gzip"),))

    def test_plain_limit_and_exact_boundary(self):
        # Oversize plaintext crosses the cap; the scanner reports plain_limit
        # even though the zero fill also violates row id rules (the contract
        # permits any actual error on a multi-error frame).
        over = make_frame(plain=b"\x00" * (PLAIN_LIMIT + 1))
        _, issues = self.plan_one(over)
        self.assertEqual(issues, ((1, "plain_limit"),))

        # Exactly 72,000,000 bytes is the legal cap; the zero fill then
        # fails row id validation rather than the plain limit.
        at_limit = make_frame(plain=b"\x00" * PLAIN_LIMIT)
        _, issues = self.plan_one(at_limit)
        self.assertEqual(issues, ((1, "bad_rows"),))

    @unittest.skipUnless(os.environ.get("PLAN_HEAVY") == "1",
                         "set PLAN_HEAVY=1 for the 3,000,001-record frame")
    def test_plain_limit_with_valid_rows_past_cap(self):
        # A canonical over-limit frame: 3,000,001 well-formed records.
        over_records = [(i, 0, 0) for i in range(1, 3_000_002)]
        over = make_frame(over_records)
        self.assertLessEqual(len(over) - 8, 8_388_608)
        _, issues = self.plan_one(over, request_ids=(1,))
        self.assertEqual(issues, ((1, "plain_limit"),))

    def test_bad_rows_variants(self):
        cases = {
            "empty_body": make_frame(plain=b""),
            "partial_record": make_frame(plain=RECORD.pack(1, 0, 0) + b"\x00" * 7),
            "zero_id": make_frame([(0, 0, 0)]),
            "duplicate_id": make_frame([(5, 0, 0), (5, 1, 1)]),
            "decreasing_id": make_frame([(10, 0, 0), (5, 1, 1)]),
        }
        for name, frame in cases.items():
            with self.subTest(name=name):
                _, issues = self.plan_one(frame)
                self.assertEqual(issues, ((1, "bad_rows"),))

    def test_bad_frame_does_not_poison_later_good_frame(self):
        bad = make_frame([(100, 0, 0)], corrupt_tail=True)
        good = make_frame([(1, 42, -7)])
        assignments, issues = self.plan_one(bad + good, request_ids=(1, 100))
        self.assertEqual(assignments, (1,))
        self.assertEqual(issues, ((1, "bad_gzip"),))

    def test_three_frames_issue_numbering_and_continuation(self):
        f1 = make_frame([(1, 0, 0)], corrupt_tail=True)
        f2 = make_frame(plain=b"\x00" * (PLAIN_LIMIT + 1))
        f3 = make_frame([(2, 0, 0)])
        assignments, issues = self.plan_one(
            f1 + f2 + f3, request_ids=(1, 2)
        )
        # One request with two candidates: frame 1's id 1 is lost with its
        # bad frame; frame 3's id 2 remains assignable.
        self.assertEqual(assignments, (2,))
        self.assertEqual(issues, ((1, "bad_gzip"), (2, "plain_limit")))

    def test_conflicting_same_id_across_good_frames(self):
        f1 = make_frame([(7, 10, 100)])
        f2 = make_frame([(7, 10, 101)])
        f3 = make_frame([(7, 10, 100)])  # agrees with f1 but conflict stands
        assignments, issues = self.plan_one(f1 + f2 + f3, request_ids=(7,))
        self.assertEqual(assignments, (None,))
        self.assertEqual(issues, ())

    def test_identical_records_dedup_across_frames(self):
        record = [(7, 10, 100)]
        stream = make_frame(record) + make_frame(record)
        assignments, issues = self.plan_one(stream, request_ids=(7,))
        self.assertEqual(assignments, (7,))
        self.assertEqual(issues, ())

    def test_non_candidate_invalid_ids_still_rejected(self):
        # Frame rows must be globally valid even for ids no request names.
        frame = make_frame([(1, 0, 0), (0, 1, 1)])
        _, issues = self.plan_one(frame, request_ids=(1,))
        self.assertEqual(issues, ((1, "bad_rows"),))
        self.assertEqual(self.plan_one(frame, request_ids=(1,))[0], (None,))


class ScannerChunkRegressionTests(unittest.TestCase):
    def test_large_member_with_trailing_bytes_is_bad_gzip_and_terminates(self):
        # More than one bounded output chunk of a valid member, then trailing
        # garbage inside the declared frame length.  Previously the post-EOF
        # unconsumed_tail could be re-fed forever.
        records = [(i, 1000, 0) for i in range(1, 20_001)]  # 480 KiB plain
        frame = make_frame(records, extra_gz=b"X" * 4096)
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        catalog = CalibrationCatalog(Path(temp.name))
        catalog.publish([Revision("ins", "ch", "c", 0, 10**12, 0)])
        assignments, issues = catalog.plan_rechecks(
            "ins", "ch", ShortReadStream(frame, chunk=4096),
            [((1,), 0, 10**12, 100, INT64_MIN, INT64_MAX)],
            view=catalog.current_view(),
        )
        self.assertEqual(issues, ((1, "bad_gzip"),))
        self.assertEqual(assignments, (None,))

    def test_large_clean_member_streams_all_candidate_evidence(self):
        records = [(i, 1000, i if i <= 20_000 else 0)
                   for i in range(1, 30_001)]
        frame = make_frame(records, level=6)
        reason, found = _plan_scan_frame(
            frame[8:], {1, 29999, 30000}
        )
        self.assertIsNone(reason)
        self.assertEqual(found[1], (1000, 1))
        self.assertEqual(found[29999], (1000, 0))
        self.assertEqual(found[30000], (1000, 0))

    def test_digest_returns_cross_chunk_previous_id(self):
        rec = RECORD
        chunk1 = b"".join(rec.pack(i, 0, 0) for i in range(1, 20_001))
        carry, previous = _plan_digest_output(chunk1, b"", 0, set(), {})
        self.assertEqual(carry, b"")
        self.assertEqual(previous, 20_000)
        # A drop below the last id of the previous chunk must be caught.
        with self.assertRaises(Exception):
            _plan_digest_output(
                rec.pack(19_999, 0, 0), b"", previous, set(), {}
            )

    def test_record_split_across_output_chunks(self):
        record = RECORD.pack(42, 7, -9)
        carry, previous = _plan_digest_output(
            record[:10], b"", 0, {42}, {}
        )
        found = {}
        carry, previous = _plan_digest_output(
            record[10:], carry, previous, {42}, found
        )
        self.assertEqual(carry, b"")
        self.assertEqual(previous, 42)
        self.assertEqual(found, {42: (7, -9)})


class StreamProtocolErrorTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.catalog = CalibrationCatalog(Path(temp.name))
        self.catalog.publish([Revision("ins", "ch", "c", 0, 10, 0)])
        self.requests = [((1,), 0, 10, 0, INT64_MIN, INT64_MAX)]

    def plan(self, data):
        return self.catalog.plan_rechecks(
            "ins", "ch", ShortReadStream(data, chunk=3),
            self.requests, view=self.catalog.current_view(),
        )

    def test_empty_stream_ok(self):
        self.assertEqual(self.plan(b"")[0], (None,))

    def test_bad_magic_raises_value_error(self):
        data = b"XXXX" + struct.pack(">I", 4) + b"abcd"
        with self.assertRaises(ValueError):
            self.plan(data)

    def test_length_zero_and_over_max_raise_value_error(self):
        with self.assertRaises(ValueError):
            self.plan(MAGIC + struct.pack(">I", 0))
        with self.assertRaises(ValueError):
            self.plan(MAGIC + struct.pack(">I", 8_388_609))

    def test_too_many_frames_raises_value_error(self):
        frames = b"".join(make_frame([(i + 1, 0, 0)]) for i in range(33))
        with self.assertRaises(ValueError):
            self.plan(frames)
        frames32 = b"".join(make_frame([(i + 1, 0, 0)]) for i in range(32))
        assignments, issues = self.plan(frames32)
        self.assertEqual(issues, ())
        self.assertEqual(len(assignments), 1)

    def test_partial_header_raises_eof_error(self):
        with self.assertRaises(EOFError):
            self.plan(b"CAL")
        with self.assertRaises(EOFError):
            self.plan(MAGIC + b"\x00\x01")

    def test_partial_frame_body_raises_eof_error(self):
        data = MAGIC + struct.pack(">I", 100) + b"only-fifty-bytes"
        with self.assertRaises(EOFError):
            self.plan(data)

    def test_read_exhaustion_mid_body_with_short_reads(self):
        frame = make_frame([(1, 0, 0)])
        header, payload = frame[:8], frame[8:]
        truncated = header + payload[: len(payload) // 2]
        with self.assertRaises(EOFError):
            self.plan(truncated)


class RequestValidationTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.catalog = CalibrationCatalog(Path(temp.name))
        self.catalog.publish([Revision("ins", "ch", "c", 0, 10**12, 0)])

    def call(self, requests, instrument="ins", channel="ch", view=None):
        if view is None:
            view = self.catalog.current_view()
        return self.catalog.plan_rechecks(
            instrument, channel, ShortReadStream(b""), requests, view=view
        )

    def valid(self, **overrides):
        request = {
            "ids": (1,), "start": 0, "stop": 10, "max_ppm": 0,
            "low": INT64_MIN, "high": INT64_MAX,
        }
        request.update(overrides)
        return [(request["ids"], request["start"], request["stop"],
                 request["max_ppm"], request["low"], request["high"])]

    def test_valid_boundaries(self):
        self.call(self.valid(ids=(1, UINT64_MAX)))
        self.call(self.valid(low=INT64_MIN, high=INT64_MAX))
        self.call(self.valid(max_ppm=0))
        self.call(self.valid(start=0, stop=1))

    def test_bad_requests_count(self):
        with self.assertRaises(ValueError):
            self.call([])
        with self.assertRaises(ValueError):
            self.call([((1,), 0, 1, 0, -1, 1)] * 65)
        with self.assertRaises(ValueError):
            self.call("not-a-list")

    def test_bad_ids(self):
        for ids in [(), (1, 2, 3, 4, 5, 6, 7), (0,), (-1,),
                    (UINT64_MAX + 1,), (1, 1), ("1",), (True,)]:
            with self.subTest(ids=ids):
                with self.assertRaises(ValueError):
                    self.call(self.valid(ids=ids))

    def test_bad_window_and_ppm_and_range(self):
        with self.assertRaises(ValueError):
            self.call(self.valid(start=10, stop=10))
        with self.assertRaises(ValueError):
            self.call(self.valid(start=-1, stop=10))
        with self.assertRaises(ValueError):
            self.call(self.valid(max_ppm=-1))
        with self.assertRaises(ValueError):
            self.call(self.valid(max_ppm=1.0))
        with self.assertRaises(ValueError):
            self.call(self.valid(low=0, high=-1))
        with self.assertRaises(ValueError):
            self.call(self.valid(low=INT64_MIN - 1, high=0))
        with self.assertRaises(ValueError):
            self.call(self.valid(low=0, high=INT64_MAX + 1))

    def test_bad_names_and_view(self):
        with self.assertRaises(ValueError):
            self.call(self.valid(), instrument="")
        with self.assertRaises(ValueError):
            self.call(self.valid(), channel="x" * 101)
        with self.assertRaises(ValueError):
            self.call(self.valid(), view=99)
        with self.assertRaises(ValueError):
            self.call(self.valid(), view=-1)

    def test_expired_view_propagates(self):
        self.catalog.publish([Revision("ins", "ch", "c2", 0, 10, 1)])
        self.catalog.compact(1)
        with self.assertRaises(ExpiredView):
            self.call(self.valid(), view=0)
        # The bound view itself still works.
        assignments, issues = self.call(self.valid(), view=1)
        self.assertEqual(assignments, (None,))
        self.assertEqual(issues, ())

    def test_corrupt_catalog_propagates(self):
        self.catalog.publish([Revision("ins", "ch", "c2", 0, 10**12, 1)])
        manifest_path = self.catalog.directory / "catalog.json"
        import json
        manifest = json.loads(manifest_path.read_bytes())
        name, _digest, _count = manifest[1][0]
        segment = self.catalog.directory / f"segment-{name}.jsonl"
        raw = segment.read_bytes()
        # Corrupt the committed segment bytes (drop the final newline and
        # alter the last byte) so digest/line verification fails.
        segment.write_bytes(raw[:-1] + b"Z")
        with self.assertRaises(CorruptCatalog):
            self.call([((1,), 0, 10**12, 0, INT64_MIN, INT64_MAX)], view=2)


class CatalogCoverageTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.catalog = CalibrationCatalog(self.directory)

    def plan_with_point(self, catalog, view, records, requests, chunk=5):
        stream = ShortReadStream(make_frame(records), chunk=chunk)
        return catalog.plan_rechecks(
            "ins", "ch", stream, requests, view=view
        )

    def test_ambiguous_coverage_makes_point_unavailable(self):
        self.catalog.publish([
            Revision("ins", "ch", "c1", 0, 100, 10),
            Revision("ins", "ch", "c2", 50, 150, 20),
        ])
        view = self.catalog.current_view()
        with self.assertRaises(AmbiguousCalibration):
            self.catalog.resolve("ins", "ch", 60, view=view)
        requests = [((1,), 0, 10**12, 100, INT64_MIN, INT64_MAX)]
        assignments, issues = self.plan_with_point(
            self.catalog, view, [(1, 60, 0)], requests
        )
        self.assertEqual(assignments, (None,))
        self.assertEqual(issues, ())

    def test_withdrawn_calibration_is_no_coverage(self):
        self.catalog.publish([Revision("ins", "ch", "c1", 0, 100, 10)])
        withdrawn = self.catalog.publish(
            [Revision("ins", "ch", "c1", 0, 100, None)]
        )
        requests = [((1,), 0, 10**12, 100, INT64_MIN, INT64_MAX)]
        assignments, _ = self.plan_with_point(
            self.catalog, withdrawn, [(1, 60, 0)], requests
        )
        self.assertEqual(assignments, (None,))
        # The older view still covers with its adjustment.
        older = withdrawn - 1
        assignments, _ = self.plan_with_point(
            self.catalog, older, [(1, 60, 0)], requests
        )
        self.assertEqual(assignments, (1,))

    def test_plan_works_through_compaction_snapshot(self):
        v1 = self.catalog.publish([Revision("ins", "ch", "c1", 0, 100, 10)])
        self.catalog.publish([Revision("ins", "ch", "c1", 0, 100, 20)])
        self.catalog.compact(1)
        requests = [((1,), 0, 10**12, 100, INT64_MIN, INT64_MAX)]
        # View 1 is the bound and its folded revision carries adjustment 10.
        assignments, _ = self.plan_with_point(
            self.catalog, v1, [(1, 60, 0)], requests
        )
        self.assertEqual(assignments, (1,))
        # The latest view still sees adjustment 20 and passes max_ppm=100.
        assignments, _ = self.plan_with_point(
            self.catalog, self.catalog.current_view(), [(1, 60, 0)], requests
        )
        self.assertEqual(assignments, (1,))


class AssignmentOptimizerTests(unittest.TestCase):
    def test_lexicographic_minimum_maximum_matching(self):
        self.assertEqual(_plan_best_assignments(((1, 2), (1, 2))), (1, 2))
        self.assertEqual(_plan_best_assignments(((1, 2), (1,))), (2, 1))
        self.assertEqual(_plan_best_assignments(((), (1, 2), (1,))),
                         (None, 2, 1))
        # All three requests cannot be matched (two exclusive single-id
        # requests consume 5 and 6); among one-recheck solutions the smallest
        # first element 5 wins, leaving request 1 at None.
        self.assertEqual(
            _plan_best_assignments(((5, 6), (5,), (6,))),
            (5, None, 6),
        )

    def test_three_request_chain(self):
        # r0 can use 1 or 2; r1 only 1; r2 only 2 -> forced (2, 1, None-ish
        # unless r2... here r2=(2,) so all three assign: r0=... optimize:
        # r1->1, r2->2, r0 has neither free -> r0 None => (None,1,2)? Compare
        # alternatives: r0=1 forces r1 None; r2=2 -> (1,None,2) has 1
        # recheck too; lex order prefers pid at position 0 -> (1,None,2).
        result = _plan_best_assignments(((1, 2), (1,), (2,)))
        self.assertEqual(result, (1, None, 2))

    def test_none_sorts_after_all_ids(self):
        # Position 0 has no feasible id; later choices still optimized.
        result = _plan_best_assignments(((), (3, 1), (3,)))
        # M=2: r2 must take 3; r1 takes 1 -> (None, 1, 3).
        self.assertEqual(result, (None, 1, 3))


class MemoryLimitProbeTest(unittest.TestCase):
    """Runs the standalone 3,000,000-record probe under a 64 MiB AS limit."""

    @unittest.skipUnless(os.environ.get("PLAN_MEM_PROBE") == "1",
                         "set PLAN_MEM_PROBE=1 to run the heavy memory probe")
    def test_probe_under_64mib(self):
        probe = Path(__file__).with_name("mem_probe.py")
        result = subprocess.run(
            ["bash", "-c",
             f"ulimit -v 65536; python3 -B {probe}"],
            capture_output=True, text=True, timeout=300,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("PROBE_OK", result.stdout)


if __name__ == "__main__":
    unittest.main()

"""Revisioned calibration records stored in immutable files on a local POSIX volume."""

from contextlib import contextmanager
from dataclasses import astuple, dataclass
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import struct
from tempfile import NamedTemporaryFile
from uuid import uuid4
import zlib


class CorruptCatalog(OSError):
    """The published catalog or one of its committed segments is invalid."""


class ExpiredView(ValueError):
    """A requested publication view lies below the catalog's retired lower bound."""


class AmbiguousCalibration(LookupError):
    """More than one current calibration covers the measurement."""


@dataclass(frozen=True)
class Revision:
    instrument: str
    channel: str
    calibration: str
    start: int
    stop: int
    adjustment_ppm: int | None

    @property
    def key(self):
        return self.instrument, self.channel, self.calibration

    def __post_init__(self):
        if any(type(part) is not str or not part or len(part) > 100 for part in self.key):
            raise ValueError("expected nonempty identities of at most 100 characters")
        if type(self.start) is not int or type(self.stop) is not int or not 0 <= self.start < self.stop:
            raise ValueError("invalid calibration interval")
        if self.adjustment_ppm is not None and type(self.adjustment_ppm) is not int:
            raise ValueError("expected an integer adjustment or a withdrawal")


@dataclass(frozen=True)
class PublishedRevision:
    sequence: int
    revision: Revision


@dataclass(frozen=True)
class Segment:
    name: str
    digest: str
    count: int


@dataclass(frozen=True)
class CompactState:
    """Durable compaction marker: the readable lower bound and its fold snapshot."""

    keep_from: int
    name: str
    digest: str
    count: int


def _hex(value, length):
    return (type(value) is str and len(value) == length
            and all(char in "0123456789abcdef" for char in value))


def _line(value):
    return json.dumps(value, separators=(",", ":"), ensure_ascii=True).encode("ascii") + b"\n"


class CalibrationCatalog:
    compact_state_name = "compact-state.json"
    compact_snapshot_prefix = "compact-"
    compact_snapshot_suffix = ".jsonl"
    compact_lock_name = "compact.lock"

    def __init__(self, directory):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.catalog_path = self.directory / "catalog.json"
        self.lock_path = self.directory / "publish.lock"
        with self._publishing():
            if not self.catalog_path.exists():
                if any(self.directory.glob("segment-*.jsonl")):
                    raise CorruptCatalog("catalog.json is missing with segment files present")
                self._commit_file(self.catalog_path, [_line([1, []])])

    @contextmanager
    def _publishing(self):
        with self.lock_path.open("ab") as file:
            fcntl.flock(file, fcntl.LOCK_EX)
            yield

    @contextmanager
    def _compact_lock(self):
        with (self.directory / self.compact_lock_name).open("ab") as file:
            fcntl.flock(file, fcntl.LOCK_EX)
            yield

    def _commit_file(self, destination, lines):
        temporary = None
        digest = sha256()
        try:
            with NamedTemporaryFile(dir=self.directory, prefix=".stage-", delete=False) as file:
                temporary = Path(file.name)
                for line in lines:
                    digest.update(line)
                    file.write(line)
                file.flush()
                os.fsync(file.fileno())
            os.replace(temporary, destination)
            temporary = None
            self._fsync_directory()
            return digest.hexdigest()
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)

    def _fsync_directory(self):
        dir_fd = os.open(self.directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)

    def _segments(self):
        try:
            version, entries = json.loads(self.catalog_path.read_bytes())
            if type(version) is not int or version != 1 or type(entries) is not list:
                raise ValueError("unsupported catalog")
            segments = []
            names = set()
            for entry in entries:
                if type(entry) is not list:
                    raise ValueError("invalid segment entry")
                name, digest, count = entry
                if (not _hex(name, 32) or not _hex(digest, 64)
                        or type(count) is not int or count < 1 or name in names):
                    raise ValueError("invalid segment entry")
                names.add(name)
                segments.append(Segment(name, digest, count))
            return segments
        except (ValueError, TypeError, OSError) as error:
            raise CorruptCatalog("invalid catalog.json") from error

    def _records(self, segment):
        digest = sha256()
        previous = None
        count = 0
        try:
            with (self.directory / f"segment-{segment.name}.jsonl").open("rb") as file:
                for line in file:
                    digest.update(line)
                    if not line.endswith(b"\n"):
                        raise ValueError("incomplete line")
                    data = json.loads(line)
                    if type(data) is not list:
                        raise ValueError("expected a record array")
                    record = Revision(*data)
                    if previous is not None and record.key <= previous:
                        raise ValueError("record order")
                    previous = record.key
                    count += 1
                    yield record
            if count != segment.count or digest.hexdigest() != segment.digest:
                raise ValueError("segment length or digest mismatch")
        except (ValueError, TypeError, OSError) as error:
            raise CorruptCatalog(f"invalid segment {segment.name}: {error}") from error

    def _compact_state(self):
        """Read the durable lower bound marker; absent means the initial bound 0."""
        path = self.directory / self.compact_state_name
        try:
            raw = path.read_bytes()
        except FileNotFoundError:
            return None
        except OSError as error:
            raise CorruptCatalog("invalid compact-state.json") from error
        try:
            doc = json.loads(raw)
            if type(doc) is not dict or doc.get("version") != 1:
                raise ValueError("unsupported compact state")
            bound = doc["keep_from"]
            snapshot = doc["snapshot"]
            if type(bound) is not int or type(bound) is bool or bound < 0:
                raise ValueError("invalid lower bound")
            if type(snapshot) is not list or len(snapshot) != 3:
                raise ValueError("invalid snapshot entry")
            name, digest, count = snapshot
            if (not _hex(name, 32) or not _hex(digest, 64)
                    or type(count) is not int or type(count) is bool or count < 0):
                raise ValueError("invalid snapshot entry")
            return CompactState(bound, name, digest, count)
        except (ValueError, TypeError) as error:
            raise CorruptCatalog("invalid compact-state.json") from error

    def _snapshot_records(self, state):
        """Yield folded ``PublishedRevision`` records with their original sequences."""
        digest = sha256()
        previous_key = None
        count = 0
        path = self.directory / f"{self.compact_snapshot_prefix}{state.name}{self.compact_snapshot_suffix}"
        try:
            with path.open("rb") as file:
                for line in file:
                    digest.update(line)
                    if not line.endswith(b"\n"):
                        raise ValueError("incomplete line")
                    envelope = json.loads(line)
                    if type(envelope) is not list or len(envelope) != 2:
                        raise ValueError("expected a snapshot envelope")
                    sequence, revision_data = envelope
                    if type(sequence) is not int or type(sequence) is bool or sequence < 1:
                        raise ValueError("invalid snapshot sequence")
                    record = Revision(*revision_data)
                    if previous_key is not None and record.key <= previous_key:
                        raise ValueError("snapshot order")
                    previous_key = record.key
                    count += 1
                    yield PublishedRevision(sequence, record)
            if count != state.count or digest.hexdigest() != state.digest:
                raise ValueError("snapshot length or digest mismatch")
        except (ValueError, TypeError, OSError) as error:
            raise CorruptCatalog(f"invalid compact snapshot {state.name}: {error}") from error

    def publish(self, revisions):
        """Commit one set of revisions and return its publication sequence."""
        batch = list(revisions)
        if not batch or any(not isinstance(record, Revision) for record in batch):
            raise ValueError("expected a nonempty batch of revisions")
        batch.sort(key=lambda record: record.key)
        if any(first.key == second.key for first, second in zip(batch, batch[1:])):
            raise ValueError("a batch may contain only one revision per calibration")
        with self._publishing():
            segments = self._segments()
            name = uuid4().hex
            destination = self.directory / f"segment-{name}.jsonl"
            digest = self._commit_file(destination, (_line(astuple(record)) for record in batch))
            segments.append(Segment(name, digest, len(batch)))
            self._commit_file(self.catalog_path, [_line([1, [astuple(item) for item in segments]])])
            return len(segments)

    def current_view(self):
        """Return the latest committed sequence, or zero for a new catalog."""
        return len(self._segments())

    def history(self, instrument, channel, *, view=None):
        """Return published revisions for a channel in sequence and identity order."""
        segments = self._segments()
        latest = len(segments)
        if view is None:
            view = latest
        if type(view) is not int or view < 0 or view > latest:
            raise ValueError("unknown publication sequence")
        state = self._compact_state()
        bound = state.keep_from if state is not None else 0
        if view < bound:
            raise ExpiredView(
                f"publication view {view} is retired; the readable lower bound is {bound}"
            )
        if bound == 0:
            return [
                PublishedRevision(sequence, record)
                for sequence, segment in enumerate(segments[:view], 1)
                for record in self._records(segment)
                if (record.instrument, record.channel) == (instrument, channel)
            ]
        retained = []
        # The last revision of every identity at or before the lower bound,
        # carrying its original publication sequence (withdrawals included).
        for published in self._snapshot_records(state):
            if (published.revision.instrument, published.revision.channel) == (instrument, channel):
                retained.append(published)
        # Every revision published after the lower bound up to the requested view.
        for sequence, segment in enumerate(segments[bound:view], start=bound + 1):
            for record in self._records(segment):
                if (record.instrument, record.channel) == (instrument, channel):
                    retained.append(PublishedRevision(sequence, record))
        retained.sort(key=lambda item: (item.sequence, item.revision.key))
        return retained

    def resolve(self, instrument, channel, at, *, view=None):
        """Return the unique effective calibration for a measurement, if present."""
        if type(at) is not int or at < 0:
            raise ValueError("measurement time must be a nonnegative integer")
        history = self.history(instrument, channel, view=view)
        current = {item.revision.calibration: item for item in history}
        matches = [item for item in current.values()
                   if item.revision.adjustment_ppm is not None
                   and item.revision.start <= at < item.revision.stop]
        if len(matches) > 1:
            raise AmbiguousCalibration(f"multiple calibrations cover {instrument}/{channel} at {at}")
        return next(iter(matches), None)

    def compact(self, keep_from, *, checkpoint=None):
        """Retire explicit views below ``keep_from`` and reclaim their segments.

        The readable lower bound is monotonic.  Folded evidence for sequences at
        or below the bound is kept in a digest-verified snapshot that preserves
        every record's original publication sequence.  Retirement never writes a
        publication segment, so publication sequences are unchanged.  Calling
        the same bound again finishes any reclamation left by an interrupted
        run.
        """
        if checkpoint is not None and not callable(checkpoint):
            raise ValueError("checkpoint must be callable")
        with self._compact_lock():
            segments = self._segments()
            latest = len(segments)
            if type(keep_from) is not int:
                raise ValueError("keep_from must be an integer publication sequence")
            state = self._compact_state()
            bound = state.keep_from if state is not None else 0
            if not bound <= keep_from <= latest:
                raise ValueError(
                    f"keep_from must be an integer between the current lower bound "
                    f"{bound} and the latest view {latest} (inclusive)"
                )

            # The bound marker is already durable: only finish reclamation.
            if keep_from == bound:
                if keep_from > 0:
                    self._reclaim_retired(segments, keep_from, state)
                return

            # Raising the bound.  Nothing has changed on disk yet, so every old
            # view is still fully readable at this observation point.
            if checkpoint is not None:
                checkpoint("before_retire")

            self._remove_orphan_snapshots(state)

            # Fold the last revision of each identity as of keep_from.  When a
            # previous bound exists, its verified snapshot is the base so that
            # segments already reclaimed do not need to be read.
            folded = {}
            if bound > 0:
                for published in self._snapshot_records(state):
                    folded[published.revision.key] = published
            for index in range(bound, keep_from):
                sequence = index + 1
                for record in self._records(segments[index]):
                    folded[record.key] = PublishedRevision(sequence, record)

            snapshot_items = sorted(folded.values(), key=lambda item: item.revision.key)
            snapshot_name = uuid4().hex
            snapshot_path = (
                self.directory
                / f"{self.compact_snapshot_prefix}{snapshot_name}{self.compact_snapshot_suffix}"
            )
            snapshot_lines = [
                _line([item.sequence, astuple(item.revision)]) for item in snapshot_items
            ]
            digest = self._commit_file(snapshot_path, snapshot_lines)
            new_state = CompactState(keep_from, snapshot_name, digest, len(snapshot_items))
            self._commit_file(
                self.directory / self.compact_state_name,
                [_line({
                    "version": 1,
                    "keep_from": keep_from,
                    "snapshot": [snapshot_name, digest, len(snapshot_items)],
                })],
            )

            # The new lower bound is durable now.  Return at least one retired
            # segment's blocks before the post-retirement observation point so
            # the callback observes real, partial reclamation.
            self._delete_segment_prefix(segments, keep_from, 1)
            if checkpoint is not None:
                checkpoint("after_retire")

            # Complete the reclamation; a kill at the checkpoint leaves this for
            # a repeat compact(keep_from), which resumes through the same path.
            self._reclaim_retired(segments, keep_from, new_state)

    def _delete_segment_prefix(self, segments, bound, count):
        deleted = 0
        for index in range(min(count, bound, len(segments))):
            path = self.directory / f"segment-{segments[index].name}.jsonl"
            try:
                path.unlink()
                deleted += 1
            except FileNotFoundError:
                pass
        if deleted:
            self._fsync_directory()

    def _remove_orphan_snapshots(self, active_state):
        active_name = active_state.name if active_state is not None else None
        for path in self.directory.glob(f"{self.compact_snapshot_prefix}*{self.compact_snapshot_suffix}"):
            name = path.name[len(self.compact_snapshot_prefix):-len(self.compact_snapshot_suffix)]
            if name == active_name:
                continue
            try:
                path.unlink()
            except FileNotFoundError:
                pass

    def _reclaim_retired(self, segments, bound, active_state):
        # Every original segment at sequence <= bound is represented by the
        # bound snapshot and may be removed.  Missing files mean an earlier
        # interrupted run already deleted them.
        for index in range(min(bound, len(segments))):
            path = self.directory / f"segment-{segments[index].name}.jsonl"
            try:
                path.unlink()
            except FileNotFoundError:
                pass
        self._remove_orphan_snapshots(active_state)
        self._fsync_directory()

    def approve(self, instrument, windows, *, audit_view):
        """Audit measurement windows against ``audit_view`` and the latest view.

        Returns ``(status, checked_view, proof)`` where status is one of
        ``approved``, ``expired``, ``uncovered``, ``ambiguous`` or ``changed``.
        """
        if type(instrument) is not str or not instrument or len(instrument) > 100:
            raise ValueError("invalid instrument")
        if not isinstance(windows, (list, tuple)) or not 1 <= len(windows) <= 32:
            raise ValueError("windows must be a list or tuple of 1 to 32 windows")
        normalized = []
        for window in windows:
            if not isinstance(window, (list, tuple)) or len(window) != 3:
                raise ValueError("each window must be a (channel, start, stop) tuple")
            channel, start, stop = window
            if type(channel) is not str or not channel or len(channel) > 100:
                raise ValueError("invalid channel name")
            if type(start) is not int or type(stop) is not int or not 0 <= start < stop:
                raise ValueError("invalid window interval")
            normalized.append((channel, start, stop))
        if type(audit_view) is not int:
            raise ValueError("audit_view must be an integer publication sequence")

        segments = self._segments()
        checked_view = len(segments)
        if audit_view < 0 or audit_view > checked_view:
            raise ValueError("audit_view is not a committed publication sequence")

        state = self._compact_state()
        bound = state.keep_from if state is not None else 0
        if audit_view < bound:
            return "expired", checked_view, ()

        audit_fragments_by_window = []
        for channel, start, stop in normalized:
            status, fragments = self._scan_window(instrument, channel, start, stop, audit_view)
            if status != "ok":
                return status, checked_view, ()
            audit_fragments_by_window.append(fragments)

        checked_fragments_by_window = []
        for channel, start, stop in normalized:
            status, fragments = self._scan_window(instrument, channel, start, stop, checked_view)
            if status != "ok":
                return status, checked_view, ()
            checked_fragments_by_window.append(fragments)

        proof = []
        for audit_fragments, checked_fragments in zip(
                audit_fragments_by_window, checked_fragments_by_window):
            if len(audit_fragments) != len(checked_fragments):
                return "changed", checked_view, ()
            window_proof = []
            for audit_fragment, checked_fragment in zip(audit_fragments, checked_fragments):
                audit_start, audit_stop, audit_witness = audit_fragment
                checked_start, checked_stop, checked_witness = checked_fragment
                if (audit_start, audit_stop) != (checked_start, checked_stop):
                    return "changed", checked_view, ()
                if audit_witness != checked_witness:
                    return "changed", checked_view, ()
                window_proof.append((audit_start, audit_stop, audit_witness))
            proof.append(tuple(window_proof))
        return "approved", checked_view, tuple(proof)

    def _scan_window(self, instrument, channel, start, stop, view):
        """Scan one half-open window in time order.

        Returns ``(status, fragments)``; status is ``ok`` with maximal merged
        ``(fragment_start, fragment_stop, PublishedRevision)`` fragments, or
        ``uncovered`` / ``ambiguous`` at the first offending time piece.
        """
        history = self.history(instrument, channel, view=view)
        effective = {item.revision.calibration: item for item in history}
        active = [
            item for item in effective.values()
            if item.revision.adjustment_ppm is not None
            and item.revision.start < stop
            and start < item.revision.stop
        ]
        cuts = {start, stop}
        for item in active:
            revision = item.revision
            if start < revision.start < stop:
                cuts.add(revision.start)
            if start < revision.stop < stop:
                cuts.add(revision.stop)
        boundaries = sorted(cuts)

        fragments = []
        for left, right in zip(boundaries, boundaries[1:]):
            witnesses = [
                item for item in active
                if item.revision.start <= left < item.revision.stop
            ]
            if not witnesses:
                return "uncovered", []
            if len(witnesses) > 1:
                return "ambiguous", []
            witness = witnesses[0]
            if (fragments and fragments[-1][1] == left
                    and fragments[-1][2] == witness):
                fragments[-1] = (fragments[-1][0], right, witness)
            else:
                fragments.append((left, right, witness))
        return "ok", fragments

    def plan_rechecks(self, instrument, channel, stream, requests, *, view):
        """Assign good stream measurement points to pending recheck requests.

        The stream is a blocking binary stream exposing only ``read(n)``
        (which may short-read; empty bytes mean EOF) containing at most 32
        ``CAL1`` frames.  Each frame holds one complete gzip member whose
        plaintext is fixed 24-byte records
        ``(uint64 point id, uint64 time, int64 value)`` with positive,
        strictly increasing ids inside the frame.

        Bad frames produce an ``(frame_number, reason)`` issue and contribute
        no evidence; processing continues with the next frame whenever the
        declared frame length is known.  Same-number evidence is merged only
        across good frames: byte-identical records are the same point, any
        disagreement makes the id globally unassignable.

        Returns ``(assignments, issues)`` as tuples.  ``assignments`` follows
        request order and holds a candidate point id or ``None`` (recheck).
        The assignment first minimizes the number of rechecks and then is the
        lexicographically smallest one, with ``None`` ordered after every
        point id.  Catalog lookup uses the explicit keyword-only ``view`` and
        propagates ``ValueError``/``ExpiredView``/``CorruptCatalog``.
        """
        normalized = _plan_validate_requests(instrument, channel, requests)
        wanted = set()
        for ids, _start, _stop, _max_ppm, _low, _high in normalized:
            wanted.update(ids)

        # One explicit-view catalog read validates the view (ValueError for an
        # unknown sequence, ExpiredView below the retirement bound) and any
        # damaged retained data (CorruptCatalog).  Coverage is then judged with
        # the same last-revision-wins / unique-cover rules as ``resolve``.
        history = self.history(instrument, channel, view=view)
        effective = {item.revision.calibration: item for item in history}

        evidence = {}
        conflicted = set()
        issues = []
        frame_number = 0
        while True:
            header = _plan_read_header(stream)
            if header == b"":
                break
            frame_number += 1
            if frame_number > _PLAN_MAX_FRAMES:
                raise ValueError(
                    f"stream contains more than {_PLAN_MAX_FRAMES} frames"
                )
            magic = header[:4]
            compressed_length = struct.unpack(">I", header[4:8])[0]
            if magic != _PLAN_MAGIC:
                raise ValueError(f"invalid frame magic: {magic!r}")
            if not (_PLAN_MIN_COMPRESSED <= compressed_length
                    <= _PLAN_MAX_COMPRESSED):
                raise ValueError("frame compressed length is out of range")

            # The declared length delimits the frame even when its contents
            # are bad, so reading exactly it keeps the next frame aligned.
            compressed = _plan_read_exact(stream, compressed_length)
            reason, frame_evidence = _plan_scan_frame(compressed, wanted)
            if reason is not None:
                issues.append((frame_number, reason))
                continue

            for point_id, content in frame_evidence.items():
                if point_id in conflicted:
                    continue
                previous = evidence.get(point_id)
                if previous is None:
                    evidence[point_id] = content
                elif previous != content:
                    # Any disagreement between good frames invalidates the id
                    # for every request, not just the current one.
                    conflicted.add(point_id)
                    evidence.pop(point_id, None)

        feasible = []
        for ids, start, stop, max_ppm, low, high in normalized:
            candidates = []
            for point_id in ids:
                if point_id in conflicted:
                    continue
                content = evidence.get(point_id)
                if content is None:
                    continue
                measured_at, measured_value = content
                if not start <= measured_at < stop:
                    continue
                if not low <= measured_value <= high:
                    continue
                covering = [
                    published for published in effective.values()
                    if published.revision.adjustment_ppm is not None
                    and published.revision.start <= measured_at
                    < published.revision.stop
                ]
                if len(covering) != 1:
                    # No coverage or ambiguous coverage at this view.
                    continue
                adjustment_ppm = covering[0].revision.adjustment_ppm
                if abs(adjustment_ppm) > max_ppm:
                    continue
                candidates.append(point_id)
            feasible.append(tuple(sorted(candidates)))

        assignments = _plan_best_assignments(feasible)
        return tuple(assignments), tuple(issues)


# ---------------------------------------------------------------------------
# Two-channel synchronized comparison runs
#
# A run stores both raw channels as immutable fixed-width blocks.  Each block
# contains exactly one signed 32-bit reading per grid slot; the internal
# INT32_MIN sentinel represents an explicit instrument "not measured".  The
# manifest is replaced atomically after every block, while block payloads are
# fsynced and renamed before the manifest commit.  Readers never take the
# append lock, so a writer parked in a commit callback does not block reads.
# ---------------------------------------------------------------------------

COMPARISON_BLOCK_SIZE = 8192
COMPARISON_MAX_SLOTS = 4_194_304
COMPARISON_MAX_READ_CELLS = 8192
COMPARISON_MAX_READING_PPM = 500_000_000

_COMPARISON_NONE_SENTINEL = -(1 << 31)
_COMPARISON_MANIFEST_NAME = "comparison-run.json"
_COMPARISON_LOCK_NAME = "comparison-run.lock"
_COMPARISON_BLOCK_PREFIX = "comparison-block-"
_COMPARISON_TEMP_PREFIX = ".comparison-tmp-"
_COMPARISON_HEX_DIGEST_LENGTH = 64


def _comparison_endpoint(endpoint, label):
    if not isinstance(endpoint, (list, tuple)) or len(endpoint) != 2:
        raise ValueError(f"{label} must be an (instrument, channel) pair")
    instrument, channel = endpoint
    if (type(instrument) is not str or not instrument
            or len(instrument) > 100):
        raise ValueError("invalid comparison instrument name")
    if type(channel) is not str or not channel or len(channel) > 100:
        raise ValueError("invalid comparison channel name")
    return instrument, channel


def _comparison_validate_interval(start, stop, slots, *, enforce_read_limit):
    if type(start) is not int or type(stop) is not int:
        raise ValueError("start and stop must be integer slot numbers")
    if not 0 <= start < stop <= slots:
        raise ValueError("comparison interval must be nonempty and within the run")
    if enforce_read_limit and stop - start > COMPARISON_MAX_READ_CELLS:
        raise ValueError("read intervals may contain at most 8192 slots")


def _encode_comparison_block(values, length):
    if not isinstance(values, (list, tuple)):
        raise ValueError("block values must be a list or tuple")
    if len(values) != length:
        raise ValueError(f"expected exactly {length} readings in this block")

    encoded = []
    for reading in values:
        if reading is None:
            encoded.append(_COMPARISON_NONE_SENTINEL)
        elif type(reading) is int:
            if not (-COMPARISON_MAX_READING_PPM
                    <= reading <= COMPARISON_MAX_READING_PPM):
                raise ValueError("ppm reading is outside the supported range")
            encoded.append(reading)
        else:
            raise ValueError("readings must be integers or None")
    return struct.pack(f"<{length}i", *encoded)


class _ComparisonCalibration:
    """The unique effective calibration set for one endpoint at one view."""

    def __init__(self, catalog, instrument, channel, view):
        history = catalog.history(instrument, channel, view=view)

        # The last revision published for each calibration identity replaces
        # that identity's entire interval and adjustment, including a
        # withdrawal (adjustment is None).
        effective = {}
        for published in history:
            effective[published.revision.calibration] = published

        intervals = []
        for published in effective.values():
            revision = published.revision
            adjustment = revision.adjustment_ppm
            if adjustment is not None:
                intervals.append(
                    (revision.start, revision.stop, adjustment)
                )
        self.intervals = tuple(intervals)
        self.starts = {}
        self.stops = {}
        for index, (start, stop, _adjustment) in enumerate(self.intervals):
            self.starts.setdefault(start, []).append(index)
            self.stops.setdefault(stop, []).append(index)

    def coverage(self, at):
        return _ComparisonCoverage(self, at)


class _ComparisonCoverage:
    """Contiguous scan state for one calibration's covering intervals."""

    def __init__(self, calibration, at):
        self.calibration = calibration
        self.slot = at
        self.active = {
            index
            for index, (start, stop, _adjustment)
            in enumerate(calibration.intervals)
            if start <= at < stop
        }

    def adjustment(self):
        if len(self.active) != 1:
            return None
        index = next(iter(self.active))
        return self.calibration.intervals[index][2]

    def advance(self):
        next_slot = self.slot + 1
        for index in self.calibration.stops.get(next_slot, ()):
            self.active.discard(index)
        for index in self.calibration.starts.get(next_slot, ()):
            self.active.add(index)
        self.slot = next_slot


class ComparisonRun:
    """Durable, restartable synchronized sampling run for ``ref`` and ``probe``.

    Slot numbers are also catalog query times.  All measurements are judged
    against the explicitly supplied calibration ``view``; later catalog
    publications never change a run.
    """

    def __init__(self, catalog, directory, ref, probe, slots, *, view):
        self.catalog = catalog
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)

        self.ref = _comparison_endpoint(ref, "ref")
        self.probe = _comparison_endpoint(probe, "probe")
        if self.ref == self.probe:
            raise ValueError("ref and probe must identify different channels")

        if type(slots) is not int or not (
                1 <= slots <= COMPARISON_MAX_SLOTS):
            raise ValueError(
                f"slots must be an integer from 1 to {COMPARISON_MAX_SLOTS}"
            )
        if type(view) is not int:
            raise ValueError("view must be an integer publication sequence")

        self.slots = slots
        self.view = view
        self.manifest_path = self.directory / _COMPARISON_MANIFEST_NAME
        self.lock_path = self.directory / _COMPARISON_LOCK_NAME
        self._config = {
            "ref": list(self.ref),
            "probe": list(self.probe),
            "slots": slots,
            "view": view,
        }

        if self.manifest_path.exists():
            manifest = self._parse_manifest()
            if manifest.get("config") != self._config:
                raise ValueError(
                    "ComparisonRun configuration differs from the existing directory"
                )
            self._validate_manifest(manifest)
        else:
            manifest = {
                "version": 1,
                "config": self._config,
                "blocks": {"ref": [], "probe": []},
            }

        # Validate the explicit view before the run is considered usable.
        # history() raises ValueError for an unknown view, ExpiredView for a
        # retired view, and CorruptCatalog for damaged retained calibration.
        _ComparisonCalibration(catalog, self.ref[0], self.ref[1], view)
        _ComparisonCalibration(catalog, self.probe[0], self.probe[1], view)

        if not self.manifest_path.exists():
            self._atomic_json(self.manifest_path, manifest)
        self.manifest = manifest

    def _fsync_directory(self):
        dir_fd = os.open(self.directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)

    def _atomic_bytes(self, destination, data):
        temporary = None
        try:
            with NamedTemporaryFile(
                    dir=self.directory,
                    prefix=_COMPARISON_TEMP_PREFIX,
                    delete=False) as file:
                temporary = Path(file.name)
                file.write(data)
                file.flush()
                os.fsync(file.fileno())
            os.replace(temporary, destination)
            temporary = None
            self._fsync_directory()
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)

    def _atomic_json(self, destination, document):
        data = json.dumps(
            document, separators=(",", ":"), ensure_ascii=True
        ).encode("ascii")
        self._atomic_bytes(destination, data)

    def _parse_manifest(self):
        try:
            raw = self.manifest_path.read_bytes()
        except FileNotFoundError:
            raise CorruptCatalog("comparison-run.json is missing") from None
        except OSError as error:
            raise CorruptCatalog("cannot read comparison-run.json") from error

        try:
            document = json.loads(raw)
        except (ValueError, TypeError) as error:
            raise CorruptCatalog("invalid comparison-run.json") from error

        if type(document) is not dict or document.get("version") != 1:
            raise CorruptCatalog("unsupported comparison-run manifest")
        config = document.get("config")
        blocks = document.get("blocks")
        if type(config) is not dict or type(blocks) is not dict:
            raise CorruptCatalog("invalid comparison-run manifest structure")
        for source in ("ref", "probe"):
            entries = blocks.get(source)
            if type(entries) is not list:
                raise CorruptCatalog(f"invalid {source} block list")
        return document

    def _validate_manifest(self, manifest):
        config = manifest["config"]
        if config != self._config:
            raise ValueError(
                "ComparisonRun configuration differs from the existing directory"
            )
        for source in ("ref", "probe"):
            previous_end = 0
            for entry in manifest["blocks"][source]:
                if type(entry) is not dict:
                    raise CorruptCatalog("invalid comparison block entry")
                first = entry.get("first")
                length = entry.get("length")
                filename = entry.get("file")
                digest = entry.get("sha256")
                if type(first) is not int or type(length) is not int:
                    raise CorruptCatalog("invalid comparison block coordinates")
                if (first != previous_end
                        or first % COMPARISON_BLOCK_SIZE != 0
                        or not 1 <= length <= COMPARISON_BLOCK_SIZE
                        or first + length > self.slots):
                    raise CorruptCatalog("non-contiguous comparison block")
                expected_length = min(
                    COMPARISON_BLOCK_SIZE, self.slots - first
                )
                if length != expected_length:
                    raise CorruptCatalog("invalid comparison block length")
                expected_prefix = f"{_COMPARISON_BLOCK_PREFIX}{source}-"
                if (type(filename) is not str
                        or not filename.startswith(expected_prefix)
                        or not filename.endswith(".bin")
                        or "/" in filename or "\\" in filename):
                    raise CorruptCatalog("invalid comparison block filename")
                if (type(digest) is not str
                        or len(digest) != _COMPARISON_HEX_DIGEST_LENGTH
                        or any(char not in "0123456789abcdef" for char in digest)):
                    raise CorruptCatalog("invalid comparison block digest")
                previous_end = first + length

    def _load_manifest(self):
        manifest = self._parse_manifest()
        self._validate_manifest(manifest)
        return manifest

    @contextmanager
    def _run_lock(self):
        with self.lock_path.open("ab") as lock_file:
            fcntl.flock(lock_file, fcntl.LOCK_EX)
            yield

    @staticmethod
    def _cut_for(manifest):
        cuts = []
        for source in ("ref", "probe"):
            entries = manifest["blocks"][source]
            cuts.append(entries[-1]["first"] + entries[-1]["length"]
                        if entries else 0)
        return min(cuts)

    def append(self, source, first, values, *, checkpoint=None):
        """Append one contiguous block to ``source`` (``"ref"`` or ``"probe"``).

        Returns the exclusive next slot number after the block.  Re-sending a
        block whose coordinates and bytes are already committed returns the
        same end coordinate without changing progress.
        """
        if source not in ("ref", "probe"):
            raise ValueError('source must be "ref" or "probe"')
        if checkpoint is not None and not callable(checkpoint):
            raise ValueError("checkpoint must be callable")
        if type(first) is not int:
            raise ValueError("first must be an integer slot number")
        if (first < 0 or first % COMPARISON_BLOCK_SIZE != 0
                or first >= self.slots):
            raise ValueError(
                "first must be a non-negative multiple of 8192 inside the run"
            )

        length = min(COMPARISON_BLOCK_SIZE, self.slots - first)
        payload = _encode_comparison_block(values, length)
        digest = sha256(payload).hexdigest()
        block_index = first // COMPARISON_BLOCK_SIZE
        filename = f"{_COMPARISON_BLOCK_PREFIX}{source}-{block_index:010d}.bin"

        with self._run_lock():
            manifest = self._load_manifest()
            entries = manifest["blocks"][source]
            existing = next(
                (entry for entry in entries if entry["first"] == first),
                None,
            )
            if existing is not None:
                if (existing["length"] != length
                        or existing["sha256"] != digest
                        or existing["file"] != filename):
                    raise ValueError(
                        "conflicting values for an already committed block"
                    )
                return existing["first"] + existing["length"]

            expected_first = (
                entries[-1]["first"] + entries[-1]["length"]
                if entries else 0
            )
            if first != expected_first:
                raise ValueError("blocks must be received contiguously from zero")

            block_path = self.directory / filename
            # The complete block payload is durable in the run directory, but
            # its manifest entry is not visible yet.
            self._atomic_bytes(block_path, payload)
            if checkpoint is not None:
                checkpoint("before_commit")

            entry = {
                "first": first,
                "length": length,
                "file": filename,
                "sha256": digest,
            }
            updated_blocks = dict(manifest["blocks"])
            updated_blocks[source] = entries + [entry]
            updated_manifest = {
                "version": 1,
                "config": manifest["config"],
                "blocks": updated_blocks,
            }

            # Atomic manifest replacement is the commit point.  The block
            # file and its directory entry are already fsynced.
            self._atomic_json(self.manifest_path, updated_manifest)
            self.manifest = updated_manifest

            if checkpoint is not None:
                checkpoint("after_commit")

            return first + length

    def _read_block(self, entry):
        path = self.directory / entry["file"]
        try:
            payload = path.read_bytes()
        except OSError as error:
            raise CorruptCatalog(f"missing comparison block {entry['file']}") from error
        if len(payload) != entry["length"] * 4:
            raise CorruptCatalog("comparison block length mismatch")
        if sha256(payload).hexdigest() != entry["sha256"]:
            raise CorruptCatalog("comparison block digest mismatch")
        try:
            return struct.unpack(f"<{entry['length']}i", payload)
        except struct.error as error:
            raise CorruptCatalog("invalid comparison block encoding") from error

    def _iter_differences(self, manifest, start, stop):
        """Yield ``probe_corrected - ref_corrected`` for contiguous slots."""
        ref_calibration = _ComparisonCalibration(
            self.catalog, self.ref[0], self.ref[1], self.view
        )
        probe_calibration = _ComparisonCalibration(
            self.catalog, self.probe[0], self.probe[1], self.view
        )
        ref_coverage = ref_calibration.coverage(start)
        probe_coverage = probe_calibration.coverage(start)

        ref_blocks = {
            entry["first"]: entry for entry in manifest["blocks"]["ref"]
        }
        probe_blocks = {
            entry["first"]: entry for entry in manifest["blocks"]["probe"]
        }

        first_block_index = start // COMPARISON_BLOCK_SIZE
        last_block_index = (stop - 1) // COMPARISON_BLOCK_SIZE

        for block_index in range(first_block_index, last_block_index + 1):
            first = block_index * COMPARISON_BLOCK_SIZE
            ref_entry = ref_blocks.get(first)
            probe_entry = probe_blocks.get(first)
            if ref_entry is None or probe_entry is None:
                raise CorruptCatalog("a committed comparison block is missing")

            ref_values = self._read_block(ref_entry)
            probe_values = self._read_block(probe_entry)

            local_start = max(start, first) - first
            local_stop = min(stop, first + ref_entry["length"]) - first
            # Both endpoints use the same deterministic grid and slot count.
            local_stop = min(local_stop, probe_entry["length"])

            for offset in range(local_start, local_stop):
                ref_reading = ref_values[offset]
                probe_reading = probe_values[offset]
                ref_adjustment = ref_coverage.adjustment()
                probe_adjustment = probe_coverage.adjustment()

                if (ref_reading == _COMPARISON_NONE_SENTINEL
                        or probe_reading == _COMPARISON_NONE_SENTINEL
                        or ref_adjustment is None
                        or probe_adjustment is None):
                    yield None
                else:
                    yield (
                        (probe_reading + probe_adjustment)
                        - (ref_reading + ref_adjustment)
                    )

                ref_coverage.advance()
                probe_coverage.advance()

    def read(self, start, stop):
        """Return ``(common_prefix_length, differences)`` for a read window.

        ``differences`` is a tuple aligned with slots in
        ``[start, min(stop, cut))``.  Each entry is an integer difference or
        ``None`` when either raw reading, calibration coverage, or calibration
        uniqueness is unavailable.
        """
        _comparison_validate_interval(
            start, stop, self.slots, enforce_read_limit=True
        )
        manifest = self._load_manifest()
        cut = self._cut_for(manifest)
        visible_stop = min(stop, cut)

        if start >= visible_stop:
            differences = ()
        else:
            differences = tuple(
                self._iter_differences(manifest, start, visible_stop)
            )
        return cut, differences

    def screen(self, start, stop, *, limit, run_length):
        """Classify a QC window as pending, remeasure, hold, or release."""
        _comparison_validate_interval(
            start, stop, self.slots, enforce_read_limit=False
        )
        if type(limit) is not int or limit < 0:
            raise ValueError("limit must be a non-negative integer")
        if type(run_length) is not int or run_length <= 0:
            raise ValueError("run_length must be a positive integer")

        manifest = self._load_manifest()
        cut = self._cut_for(manifest)
        if cut < stop:
            return "pending", None

        first_missing = None
        current_run = 0
        run_start = None
        hold_first = None

        for offset, difference in enumerate(
                self._iter_differences(manifest, start, stop)):
            slot = start + offset
            if difference is None:
                if first_missing is None:
                    first_missing = slot
                current_run = 0
                run_start = None
            elif abs(difference) > limit:
                if current_run == 0:
                    run_start = slot
                current_run += 1
                if current_run >= run_length and hold_first is None:
                    hold_first = run_start
            else:
                current_run = 0
                run_start = None

        # Missing data has priority over a threshold run elsewhere in the
        # same requested window.
        if first_missing is not None:
            return "remeasure", first_missing
        if hold_first is not None:
            return "hold", hold_first
        return "release", None


# ---------------------------------------------------------------------------
# Offline recheck planning: CAL1 frame stream parsing and exact assignment.
#
# The parser is deliberately streaming and bounded: the decompressed plaintext
# of a frame (up to 72,000,000 bytes) is never materialized, and only records
# whose point id is a request candidate are retained.  This keeps the working
# set well inside a 64 MiB virtual-address-space station process.
# ---------------------------------------------------------------------------

_PLAN_MAGIC = b"CAL1"
_PLAN_HEADER_SIZE = 8
_PLAN_MAX_FRAMES = 32
_PLAN_MIN_COMPRESSED = 1
_PLAN_MAX_COMPRESSED = 8_388_608
_PLAN_MAX_PLAIN = 72_000_000
_PLAN_RECORD_SIZE = 24
_PLAN_UINT64_MAX = (1 << 64) - 1
_PLAN_INT64_MIN = -(1 << 63)
_PLAN_INT64_MAX = (1 << 63) - 1
_PLAN_OUTPUT_CHUNK = 1 << 18  # bounded decompressor output per call (256 KiB)

_PLAN_ID_STRUCT = struct.Struct(">Q")
_PLAN_TIME_VALUE_STRUCT = struct.Struct(">Qq")


class _PlanBadRows(Exception):
    """A decoded frame's rows are empty, truncated, or have illegal ids."""


def _plan_validate_requests(instrument, channel, requests):
    if type(instrument) is not str or not instrument or len(instrument) > 100:
        raise ValueError("invalid instrument name")
    if type(channel) is not str or not channel or len(channel) > 100:
        raise ValueError("invalid channel name")
    if not isinstance(requests, (list, tuple)) or not 1 <= len(requests) <= 64:
        raise ValueError("requests must be a list or tuple of 1 to 64 items")

    normalized = []
    for request in requests:
        if not isinstance(request, (list, tuple)) or len(request) != 6:
            raise ValueError(
                "each request must be (ids, start, stop, max_ppm, low, high)"
            )
        ids, start, stop, max_ppm, low, high = request

        if not isinstance(ids, (list, tuple)) or not 1 <= len(ids) <= 6:
            raise ValueError("request ids must contain 1 to 6 candidate numbers")
        normalized_ids = []
        seen_ids = set()
        for point_id in ids:
            if type(point_id) is not int or not 1 <= point_id <= _PLAN_UINT64_MAX:
                raise ValueError("request ids must be positive uint64 integers")
            if point_id in seen_ids:
                raise ValueError("request ids must be distinct")
            seen_ids.add(point_id)
            normalized_ids.append(point_id)

        if type(start) is not int or type(stop) is not int or not 0 <= start < stop:
            raise ValueError("request time window must follow 0 <= start < stop")
        if type(max_ppm) is not int or max_ppm < 0:
            raise ValueError("max_ppm must be a nonnegative integer")
        if (type(low) is not int or type(high) is not int
                or low < _PLAN_INT64_MIN or high > _PLAN_INT64_MAX
                or low > high):
            raise ValueError(
                "value range must be signed 64-bit with low <= high"
            )

        normalized.append((
            tuple(normalized_ids), start, stop, max_ppm, low, high
        ))
    return tuple(normalized)


def _plan_read_header(stream):
    """Read one 8-byte frame header.

    Returns ``b""`` for a clean EOF at a frame boundary.  A partial header
    followed by EOF raises ``EOFError`` (outer header premature EOF).
    """
    first = stream.read(_PLAN_HEADER_SIZE)
    if not first:
        return b""
    header = bytearray(first)
    while len(header) < _PLAN_HEADER_SIZE:
        chunk = stream.read(_PLAN_HEADER_SIZE - len(header))
        if not chunk:
            raise EOFError("premature EOF in frame header")
        header.extend(chunk)
    return bytes(header)


def _plan_read_exact(stream, size):
    """Read exactly ``size`` bytes from a short-read-capable stream.

    Returns the accumulated ``bytearray`` (a bytes-like buffer accepted by
    ``struct`` and ``zlib``) so the (up to 8 MiB) frame payload is not copied
    a second time on return.
    """
    buffer = bytearray()
    while len(buffer) < size:
        chunk = stream.read(size - len(buffer))
        if not chunk:
            raise EOFError("premature EOF in frame payload")
        buffer.extend(chunk)
    return buffer


def _plan_digest_output(out, carry, previous_id, wanted, found):
    """Parse complete 24-byte records from one decompressed output chunk.

    ``carry`` holds the fewer-than-24 trailing bytes of the previous chunk.
    Returns ``(new_carry, new_previous_id)`` where the carry is fewer than 24
    bytes.  Every record id is validated for positivity and strict increase;
    candidate records are retained.  A violated row rule raises
    ``_PlanBadRows``.
    """
    position = 0
    length = len(out)

    if carry:
        needed = _PLAN_RECORD_SIZE - len(carry)
        if length < needed:
            return bytes(carry) + out, previous_id
        merged = bytes(carry) + out[:needed]
        point_id = _PLAN_ID_STRUCT.unpack_from(merged, 0)[0]
        if point_id <= previous_id:
            raise _PlanBadRows("illegal or non-increasing point id")
        previous_id = point_id
        if point_id in wanted:
            measured_at, measured_value = _PLAN_TIME_VALUE_STRUCT.unpack_from(
                merged, 8
            )
            found[point_id] = (measured_at, measured_value)
        position = needed
        carry = b""

    while position + _PLAN_RECORD_SIZE <= length:
        point_id = _PLAN_ID_STRUCT.unpack_from(out, position)[0]
        if point_id <= previous_id:
            raise _PlanBadRows("illegal or non-increasing point id")
        previous_id = point_id
        if point_id in wanted:
            measured_at, measured_value = _PLAN_TIME_VALUE_STRUCT.unpack_from(
                out, position + 8
            )
            found[point_id] = (measured_at, measured_value)
        position += _PLAN_RECORD_SIZE

    return out[position:], previous_id


def _plan_scan_frame(compressed, wanted):
    """Decode and validate one framed gzip member.

    Returns ``(reason, found)``; ``reason`` is ``None`` for a good frame and
    otherwise one of ``bad_gzip``, ``plain_limit``, ``bad_rows`` with
    ``found`` set to ``None``.  Evidence from a frame that turns out bad is
    discarded by the caller because ``found`` is only returned on success.

    When a frame violates several rules the contract allows any actual error;
    this implementation prioritizes gzip integrity, then the plaintext cap,
    then row validity.
    """
    decoder = zlib.decompressobj(16 + zlib.MAX_WBITS)  # gzip wrapper
    total_plain = 0
    previous_id = 0
    carry = b""
    found = {}
    row_error = False
    data = compressed

    def consume(out):
        nonlocal carry, previous_id, row_error
        try:
            carry, previous_id = _plan_digest_output(
                out, carry, previous_id, wanted, found
            )
        except _PlanBadRows:
            # Keep pumping decompression so a size cap or gzip failure can
            # still be classified; the frame is bad regardless.
            row_error = True
            carry = b""

    try:
        # Feed the whole declared compressed member through bounded output
        # calls, re-feeding each unconsumed input tail.  Stop at end of the
        # gzip member: after EOF the decoder would keep re-exposing trailing
        # bytes as ``unconsumed_tail``; any bytes after the member are reported
        # via ``unused_data`` below.
        while data and not decoder.eof:
            out = decoder.decompress(data, _PLAN_OUTPUT_CHUNK)
            total_plain += len(out)
            if total_plain > _PLAN_MAX_PLAIN:
                return "plain_limit", None
            if not row_error:
                consume(out)
            # The bounded call may leave unconsumed compressed input; re-feed
            # exactly that tail before pulling further output.
            data = decoder.unconsumed_tail

        if not decoder.eof:
            # All input was consumed without reaching the member trailer;
            # pull any final buffered output before declaring truncation.
            while True:
                out = decoder.decompress(b"", _PLAN_OUTPUT_CHUNK)
                if not out:
                    break
                total_plain += len(out)
                if total_plain > _PLAN_MAX_PLAIN:
                    return "plain_limit", None
                if not row_error:
                    consume(out)

        if not decoder.eof:
            # Truncated gzip member / stream ended before its trailer.
            return "bad_gzip", None
        if decoder.unused_data:
            # Bytes after the single gzip member (extra member or trailing).
            return "bad_gzip", None
    except zlib.error:
        # Corrupt gzip headers, deflate data, CRC or ISIZE trailer.
        return "bad_gzip", None

    if row_error or total_plain == 0 or carry:
        # Illegal ids, empty body, or a final record shorter than 24 bytes.
        return "bad_rows", None

    return None, found


def _plan_best_assignments(feasible):
    """Lexicographically smallest minimum-recheck assignment.

    ``feasible[i]`` is the ascending tuple of point ids request ``i`` may use.
    A point may be assigned to at most one request.  The optimum cardinality
    is a maximum bipartite matching; positions are then fixed left to right,
    trying candidate ids ascending and ``None`` last, keeping the smallest
    choice that still permits a maximum-cardinality completion.
    """
    request_count = len(feasible)

    def maximum_matching(from_index, used_points):
        owner = {}

        def augment(request_index, seen):
            for point_id in feasible[request_index]:
                if point_id in used_points or point_id in seen:
                    continue
                seen.add(point_id)
                current_owner = owner.get(point_id)
                if current_owner is None or augment(current_owner, seen):
                    owner[point_id] = request_index
                    return True
            return False

        matched = 0
        for index in range(from_index, request_count):
            if augment(index, set()):
                matched += 1
        return matched

    optimum = maximum_matching(0, frozenset())

    assignment = []
    used = set()
    assigned_count = 0
    for index in range(request_count):
        chosen = None
        for point_id in feasible[index]:  # ascending: smallest ids first
            if point_id in used:
                continue
            suffix_matches = maximum_matching(index + 1, used | {point_id})
            if assigned_count + 1 + suffix_matches == optimum:
                chosen = point_id
                break
        if chosen is None:
            # None is ordered after every point id; it is viable exactly when
            # the prefix remains extendable to an optimum matching.
            suffix_matches = maximum_matching(index + 1, used)
            if assigned_count + suffix_matches != optimum:
                # Defensive fallback: no pid choice worked either, which the
                # invariant above guarantees cannot happen.
                chosen = None
        assignment.append(chosen)
        if chosen is not None:
            used.add(chosen)
            assigned_count += 1
    return tuple(assignment)

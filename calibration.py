"""Revisioned calibration records stored in immutable files on a local POSIX volume."""

from contextlib import contextmanager
from dataclasses import astuple, dataclass
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile
from uuid import uuid4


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

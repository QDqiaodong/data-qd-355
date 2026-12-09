"""Revisioned calibration records stored in immutable files on a local POSIX volume."""

from contextlib import contextmanager
from dataclasses import astuple, dataclass
from array import array
from bisect import bisect_right
import fcntl
import heapq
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
            self._recover_handoff()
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

    # ------------------------------------------------------------------
    # Offline calibration handoff: package export and local admission.
    #
    # Both directions are streaming so a package of up to 120,000 revisions
    # never has to fit in a 64 MiB process.  The export merges the catalog's
    # immutable segment (and fold snapshot) files with a bounded heap, and the
    # admission spools parsed rows to a catalog-local temporary file before a
    # single ordinary publication segment commits the accepted batch.
    # ------------------------------------------------------------------

    handoff_receipt_prefix = "handoff-receipt-"
    handoff_intent_prefix = ".handoff-intent-"
    handoff_spool_prefix = ".handoff-spool-"
    handoff_temp_suffix = ".tmp"

    def open_handoff(self, transfer_id, instrument, *, view, tick_ns):
        """Open a read-only offline package bound to one source view.

        The context manager yields a binary stream exposing ``read(n)``.  The
        package is deterministic: identical inputs and view produce identical
        bytes.  Files backing the requested view are opened before the manager
        is entered, so a later publication or view retirement cannot disturb a
        package that is still being read.
        """
        _handoff_validate_transfer(transfer_id)
        if type(instrument) is not str or not instrument or len(instrument) > 100:
            raise ValueError("invalid instrument name")
        if type(view) is not int or type(view) is bool:
            raise ValueError("view must be an integer publication sequence")
        _handoff_validate_tick(tick_ns)

        segments = self._segments()
        latest = len(segments)
        if view < 0 or view > latest:
            raise ValueError("unknown publication sequence")
        state = self._compact_state()
        bound = state.keep_from if state is not None else 0
        if view < bound:
            raise ExpiredView(
                f"publication view {view} is retired; the readable lower bound is {bound}"
            )

        # Open every backing file while holding both writer locks so no
        # concurrent compact() can delete one of these inodes first.  The locks
        # are released again before yielding; the open descriptors pin the
        # data for the lifetime of the package even after retirement frees the
        # directory entries.
        with self._publishing(), self._compact_lock():
            sources = []
            try:
                sources = self._handoff_sources(segments, view, state, instrument)
            except BaseException:
                # Close descriptors already pinned before the failing source.
                for source in sources:
                    source.close()
                raise
            return _HandoffReader(
                transfer_id, instrument, view, tick_ns, sources
            )

    def _handoff_sources(self, segments, view, state, instrument):
        sources = []
        if state is not None:
            sources.append(
                _HandoffSource(
                    self.directory
                    / f"{self.compact_snapshot_prefix}{state.name}{self.compact_snapshot_suffix}",
                    state.digest,
                    state.count,
                    instrument,
                    snapshot=True,
                )
            )
        bound = state.keep_from if state is not None else 0
        for sequence, segment in enumerate(segments[bound:view], start=bound + 1):
            sources.append(
                _HandoffSource(
                    self.directory / f"segment-{segment.name}.jsonl",
                    segment.digest,
                    segment.count,
                    instrument,
                    snapshot=False,
                    sequence=sequence,
                )
            )
        return sources

    def _iter_effective(self, instrument, channel):
        """Yield effective ``PublishedRevision`` items for a channel.

        Withdrawals fold out and the last revision of every identity wins.  The
        merge streams the same immutable files used by ``history`` without
        materializing the channel's full history, and every backing file is
        count- and digest-verified before the merge finishes.
        """
        segments = self._segments()
        state = self._compact_state()
        sources = self._handoff_sources(
            segments, len(segments), state, instrument
        )
        try:
            merged = heapq.merge(
                *sources,
                key=lambda item: item.revision.key,
            )
            current_identity = None
            current = None
            for item in merged:
                revision = item.revision
                if (revision.instrument, revision.channel) != (instrument, channel):
                    continue
                identity = (revision.channel, revision.calibration)
                if current_identity is None or identity != current_identity:
                    if current is not None and current.revision.adjustment_ppm is not None:
                        yield current
                    current_identity = identity
                current = item
            if current is not None and current.revision.adjustment_ppm is not None:
                yield current
        finally:
            for source in sources:
                source.close()

    def accept_handoff(self, stream, instrument, *, tick_ns, routes, checkpoint=None):
        """Admit an offline package into this catalog under local policy.

        Returns ``("accepted", sequence)`` on success, ``("policy", None)``
        when a revision cannot be represented, routed, windowed, or adjusted
        within the local permit, and ``("conflict", None)`` when the batch or
        the existing catalog contains an overlapping or identity-replacing
        revision.  Policy failures take precedence.  Structural problems raise
        ``ValueError``; damaged local catalog data raises ``CorruptCatalog``.
        """
        if not hasattr(stream, "read") or not callable(stream.read):
            raise ValueError("stream must expose a binary read(n) method")
        if type(instrument) is not str or not instrument or len(instrument) > 100:
            raise ValueError("invalid instrument name")
        _handoff_validate_tick(tick_ns)
        route_map = _handoff_validate_routes(routes)
        if checkpoint is not None and not callable(checkpoint):
            raise ValueError("checkpoint must be callable")

        spool = NamedTemporaryFile(
            dir=self.directory,
            prefix=self.handoff_spool_prefix,
            suffix=self.handoff_temp_suffix,
            delete=False,
        )
        spool_path = Path(spool.name)
        # An exclusive flock marks the spool live for its whole lifetime,
        # including while this admission is parked without the writer lock.
        # Recovery in another process can distinguish a live spool (lock
        # contended) from a process-killed leftover (lock acquirable).
        try:
            fcntl.flock(spool.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            spool.close()
            spool_path.unlink(missing_ok=True)
            raise CorruptCatalog("cannot lock handoff spool") from error
        try:
            digest, header, policy_failed, _row_count = _handoff_parse_package(
                stream, instrument, tick_ns, route_map, spool
            )
            spool.flush()
            os.fsync(spool.fileno())
        except BaseException:
            spool.close()
            spool_path.unlink(missing_ok=True)
            raise
        transfer_id = header[0]
        tick_source = header[3]

        # A previously admitted transfer short-circuits only after the complete
        # package has been read and verified, so replay still pays the full
        # parsing cost and the receipt cannot be guessed from a partial stream.
        with self._publishing():
            self._recover_handoff()
            receipt = self._read_receipt(transfer_id)
            if receipt is not None:
                fingerprint = self._handoff_fingerprint(
                    instrument, tick_ns, route_map, tick_source
                )
                if (receipt["digest"] != digest
                        or receipt["fingerprint"] != fingerprint):
                    raise ValueError(
                        "handoff transfer id was already accepted with a "
                        "different package or different receiver parameters"
                    )
                self._discard_handoff_spool(spool, spool_path)
                return "accepted", receipt["sequence"]

        # Policy judgments come from the package content alone and take
        # precedence over every catalog-based conflict.
        if policy_failed:
            self._discard_handoff_spool(spool, spool_path)
            return "policy", None

        try:
            # The complete package is durable and parsed, but nothing is
            # visible in this catalog yet.  The lock is deliberately not held
            # while parked, so other processes may query and publish.
            if checkpoint is not None:
                checkpoint("before_accept")

            with self._publishing():
                self._recover_handoff()

                # Another process may have admitted this transfer while the
                # checkpoint callback was parked.
                receipt = self._read_receipt(transfer_id)
                if receipt is not None:
                    fingerprint = self._handoff_fingerprint(
                        instrument, tick_ns, route_map, tick_source
                    )
                    if (receipt["digest"] != digest
                            or receipt["fingerprint"] != fingerprint):
                        raise ValueError(
                            "handoff transfer id was already accepted with a "
                            "different package or different receiver parameters"
                        )
                    return "accepted", receipt["sequence"]

                # Admission uses the latest local records visible at commit
                # time, including publications made while parked.
                if self._handoff_conflict(spool_path):
                    return "conflict", None

                segment_name = uuid4().hex
                segment_path = self.directory / f"segment-{segment_name}.jsonl"
                segment_digest, count = self._handoff_commit_segment(
                    spool_path, segment_path
                )
                intent = {
                    "version": 1,
                    "transfer_id": transfer_id,
                    "digest": digest,
                    "fingerprint": self._handoff_fingerprint(
                        instrument, tick_ns, route_map, tick_source
                    ),
                    "segment": [segment_name, segment_digest, count],
                }
                intent_path = (
                    self.directory
                    / f"{self.handoff_intent_prefix}{transfer_id}.json"
                )
                self._commit_file(intent_path, [_line(intent)])

                segments = self._segments()
                segments.append(Segment(segment_name, segment_digest, count))
                self._commit_file(
                    self.catalog_path,
                    [_line([1, [astuple(item) for item in segments]])],
                )
                sequence = len(segments)

                receipt_doc = {
                    "version": 1,
                    "transfer_id": transfer_id,
                    "sequence": sequence,
                    "digest": digest,
                    "fingerprint": intent["fingerprint"],
                }
                receipt_path = (
                    self.directory
                    / f"{self.handoff_receipt_prefix}{transfer_id}.json"
                )
                self._commit_file(receipt_path, [_line(receipt_doc)])
                # Both the records and the receipt are durable and visible now.
                try:
                    intent_path.unlink()
                except FileNotFoundError:
                    pass
                self._fsync_directory()
        except BaseException:
            self._discard_handoff_spool(spool, spool_path)
            raise
        else:
            self._discard_handoff_spool(spool, spool_path)

        # The observation point runs after visibility but before returning,
        # without holding the writer lock: another process may open the catalog
        # concurrently and observe exactly the committed state.
        if checkpoint is not None:
            checkpoint("after_accept")
        return "accepted", sequence

    def handoff_receipt(self, transfer_id):
        """Return the local publication sequence of an admitted transfer."""
        _handoff_validate_transfer(transfer_id)
        with self._publishing():
            self._recover_handoff()
            receipt = self._read_receipt(transfer_id)
        return None if receipt is None else receipt["sequence"]

    def _discard_handoff_spool(self, spool, spool_path):
        try:
            spool.close()
        finally:
            spool_path.unlink(missing_ok=True)

    def _handoff_fingerprint(self, instrument, tick_ns, route_map, tick_source):
        routes = sorted(
            (
                source,
                local,
                start,
                stop,
                max_ppm,
            )
            for source, (local, start, stop, max_ppm) in route_map.items()
        )
        return _line([instrument, tick_ns, tick_source, routes]).hex()

    def _read_receipt(self, transfer_id):
        path = (
            self.directory
            / f"{self.handoff_receipt_prefix}{transfer_id}.json"
        )
        try:
            raw = path.read_bytes()
        except FileNotFoundError:
            return None
        except OSError as error:
            raise CorruptCatalog(f"cannot read handoff receipt {transfer_id}") from error
        try:
            doc = json.loads(raw)
            if type(doc) is not dict or doc.get("version") != 1:
                raise ValueError("unsupported handoff receipt")
            if doc.get("transfer_id") != transfer_id:
                raise ValueError("handoff receipt identity mismatch")
            sequence = doc["sequence"]
            digest = doc["digest"]
            fingerprint = doc["fingerprint"]
            if type(sequence) is not int or type(sequence) is bool or sequence < 1:
                raise ValueError("invalid handoff receipt sequence")
            if not _hex(digest, 64) or type(fingerprint) is not str or not fingerprint:
                raise ValueError("invalid handoff receipt fingerprint")
            return doc
        except (ValueError, TypeError) as error:
            raise CorruptCatalog(f"invalid handoff receipt {transfer_id}") from error

    def _recover_handoff(self):
        """Finish or roll back admissions interrupted around their commit.

        A durable intent names the exact segment already staged for the
        manifest.  If the segment is already published only the receipt remains
        to be made durable; otherwise the manifest is extended once.  Either way
        a resend after recovery observes the original receipt and never commits
        a second segment.
        """
        # An admission killed by process exit (skipping ``finally`` blocks) can
        # leave its parsed-row spool or a half-staged segment behind.  A live
        # admission (including one parked without the writer lock in another
        # process) holds an exclusive flock on its spool, so a spool whose lock
        # is acquirable is a process-killed leftover and may be reaped; a
        # contended spool belongs to a still-running admission and is left.
        for spool_path in self.directory.glob(
            f"{self.handoff_spool_prefix}*{self.handoff_temp_suffix}"
        ):
            try:
                probe = spool_path.open("rb")
            except FileNotFoundError:
                continue
            try:
                try:
                    fcntl.flock(probe.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    # Another live admission owns this spool.
                    continue
                spool_path.unlink(missing_ok=True)
            finally:
                probe.close()
        for stage_path in self.directory.glob(".stage-handoff-*"):
            stage_path.unlink(missing_ok=True)

        for intent_path in sorted(
            self.directory.glob(f"{self.handoff_intent_prefix}*.json")
        ):
            try:
                doc = json.loads(intent_path.read_bytes())
                if type(doc) is not dict or doc.get("version") != 1:
                    raise ValueError("unsupported handoff intent")
                transfer_id = doc["transfer_id"]
                segment_name, segment_digest, count = doc["segment"]
                if (not _hex(segment_name, 32) or not _hex(segment_digest, 64)
                        or type(count) is not int or count < 1):
                    raise ValueError("invalid handoff intent segment")
                if not _hex(doc["digest"], 64):
                    raise ValueError("invalid handoff intent digest")
            except (ValueError, TypeError, OSError) as error:
                raise CorruptCatalog("invalid handoff intent state") from error

            existing = self._read_receipt(transfer_id)
            if existing is not None:
                intent_path.unlink(missing_ok=True)
                continue

            segments = self._segments()
            names = {item.name for item in segments}
            if segment_name not in names:
                # The manifest never saw the segment; verify the staged file
                # still matches the intent before publishing it exactly once.
                segment_path = self.directory / f"segment-{segment_name}.jsonl"
                if not segment_path.exists():
                    raise CorruptCatalog(
                        "handoff intent references a missing segment"
                    )
                digest = sha256()
                verified = 0
                with segment_path.open("rb") as handle:
                    for line in handle:
                        digest.update(line)
                        verified += 1
                if digest.hexdigest() != segment_digest or verified != count:
                    raise CorruptCatalog("handoff segment failed recovery verification")
                segments.append(Segment(segment_name, segment_digest, count))
                self._commit_file(
                    self.catalog_path,
                    [_line([1, [astuple(item) for item in segments]])],
                )
                sequence = len(segments)
            else:
                sequence = next(
                    index
                    for index, item in enumerate(segments, 1)
                    if item.name == segment_name
                )

            receipt_doc = {
                "version": 1,
                "transfer_id": transfer_id,
                "sequence": sequence,
                "digest": doc["digest"],
                "fingerprint": doc["fingerprint"],
            }
            receipt_path = (
                self.directory
                / f"{self.handoff_receipt_prefix}{transfer_id}.json"
            )
            self._commit_file(receipt_path, [_line(receipt_doc)])
            intent_path.unlink(missing_ok=True)
            self._fsync_directory()

    def _handoff_commit_segment(self, spool_path, segment_path):
        """Copy converted, validated rows into an ordinary catalog segment."""
        digest = sha256()
        count = 0
        temporary = None
        try:
            with NamedTemporaryFile(
                dir=self.directory,
                prefix=".stage-handoff-",
                delete=False,
            ) as target:
                temporary = Path(target.name)
                with spool_path.open("rb") as source:
                    for line in source:
                        digest.update(line)
                        target.write(line)
                        count += 1
                target.flush()
                os.fsync(target.fileno())
            os.replace(temporary, segment_path)
            temporary = None
            self._fsync_directory()
            return digest.hexdigest(), count
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)

    def _handoff_conflict(self, spool_path):
        """Return True when the accepted batch clashes with local records.

        Spool rows are emitted channel-contiguously, so the file is read in a
        single pass and only one channel's incoming rows are held at a time;
        memory is bounded by the largest single channel, never by the whole
        package.
        """
        instrument = None
        current_channel = None
        group = []

        def check(channel, rows):
            intervals = sorted((row[3], row[4]) for row in rows)
            # Incoming revisions on the same channel must be pairwise
            # non-overlapping (touching half-open boundaries are allowed).
            for (left_start, left_stop), (right_start, _right_stop) in zip(
                intervals, intervals[1:]
            ):
                if right_start < left_stop:
                    return True

            effective = list(self._iter_effective(instrument, channel))

            # A same-name identity that is still effective locally would be
            # replaced; compare the two sorted name lists in linear time.
            new_names = sorted({row[2] for row in rows})
            old_names = sorted(
                item.revision.calibration for item in effective
            )
            left = right = 0
            while left < len(new_names) and right < len(old_names):
                if new_names[left] == old_names[right]:
                    return True
                if new_names[left] < old_names[right]:
                    left += 1
                else:
                    right += 1

            # Incoming interval overlap against every currently effective local
            # revision, including differently named calibrations.  Both lists
            # are start-sorted and internally non-overlapping; scan the local
            # intervals whose start precedes the incoming stop and test the
            # half-open overlap predicate.
            old_intervals = sorted(
                (item.revision.start, item.revision.stop) for item in effective
            )
            for start, stop in intervals:
                for old_start, old_stop in old_intervals:
                    if old_start >= stop:
                        break
                    if start < old_stop:
                        return True
            return False

        with spool_path.open("rb") as handle:
            for line in handle:
                row = json.loads(line)
                # Revision tuple:
                # (instrument, channel, calibration, start, stop, adjustment).
                instrument = row[0]
                channel = row[1]
                if current_channel is None:
                    current_channel = channel
                if channel != current_channel:
                    if check(current_channel, group):
                        return True
                    group = []
                    current_channel = channel
                group.append(row)
        if current_channel is not None and check(current_channel, group):
            return True
        return False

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


# ---------------------------------------------------------------------------
# Offline handoff package helpers
#
# The package is UTF-8 JSON Lines: a four-element header, zero or more six
# element revisions sorted by (channel, calibration), and a closing
# ["sha256", hex] line whose digest covers every preceding original byte.
# Parsing is incremental and the admitted rows are spooled to disk so the
# 120,000-revision acceptance case fits in a 64 MiB address-space process.
# ---------------------------------------------------------------------------

_HANDOFF_MAX_ROUTES = 8
_HANDOFF_MAX_TRANSFER_LENGTH = 24
_HANDOFF_MIN_TICK_NS = 1
_HANDOFF_MAX_TICK_NS = 1_000_000
_HANDOFF_INT64_MIN = -(1 << 63)
_HANDOFF_INT64_MAX = (1 << 63) - 1
_HANDOFF_READ_CHUNK = 1 << 16
_HANDOFF_NAME_LIMIT = 100


def _handoff_validate_transfer(transfer_id):
    if type(transfer_id) is not str or not transfer_id:
        raise ValueError("transfer id must be a nonempty string")
    if len(transfer_id) > _HANDOFF_MAX_TRANSFER_LENGTH:
        raise ValueError(
            f"transfer id may contain at most {_HANDOFF_MAX_TRANSFER_LENGTH} characters"
        )
    try:
        transfer_id.encode("ascii")
    except UnicodeEncodeError as error:
        raise ValueError("transfer id must contain only ASCII characters") from error
    if (transfer_id in (".", "..")
            or "/" in transfer_id or "\\" in transfer_id
            or transfer_id.startswith(".")
            or any(ord(char) < 32 or ord(char) == 127 for char in transfer_id)):
        raise ValueError("transfer id is not a safe catalog identifier")


def _handoff_validate_tick(tick_ns):
    if type(tick_ns) is not int or type(tick_ns) is bool:
        raise ValueError("tick_ns must be an integer")
    if not _HANDOFF_MIN_TICK_NS <= tick_ns <= _HANDOFF_MAX_TICK_NS:
        raise ValueError("tick_ns must be between 1 and 1000000 nanoseconds")


def _handoff_validate_routes(routes):
    if not isinstance(routes, dict) or not len(routes) <= _HANDOFF_MAX_ROUTES:
        raise ValueError(
            f"routes must be a dict of at most {_HANDOFF_MAX_ROUTES} entries"
        )
    normalized = {}
    local_names = set()
    for source, route in routes.items():
        if type(source) is not str or not source or len(source) > _HANDOFF_NAME_LIMIT:
            raise ValueError("invalid source channel name in routes")
        if not isinstance(route, (list, tuple)) or len(route) != 4:
            raise ValueError(
                "each route must be (local channel, start, stop, max_ppm)"
            )
        local, start, stop, max_ppm = route
        if type(local) is not str or not local or len(local) > _HANDOFF_NAME_LIMIT:
            raise ValueError("invalid local channel name in routes")
        if type(start) is not int or type(stop) is not int or not 0 <= start < stop:
            raise ValueError("route window must follow 0 <= start < stop")
        if type(max_ppm) is not int or type(max_ppm) is bool or max_ppm < 0:
            raise ValueError("route max_ppm must be a nonnegative integer")
        if local in local_names:
            raise ValueError("local channels in routes must be distinct")
        local_names.add(local)
        normalized[source] = (local, start, stop, max_ppm)
    return normalized


def _handoff_convert(source_time, tick_source, tick_local):
    """Convert a source-unit time to local units with exact physical instants."""
    physical = source_time * tick_source
    if not _HANDOFF_INT64_MIN <= physical <= _HANDOFF_INT64_MAX:
        return None
    if physical % tick_local != 0:
        return None
    local_time = physical // tick_local
    if not _HANDOFF_INT64_MIN <= local_time <= _HANDOFF_INT64_MAX:
        return None
    return local_time


class _HandoffSource:
    """A verified, instrument-filtered iterator over one backing JSONL file.

    The file descriptor is opened eagerly so that retiring (deleting) the
    backing segment after the package opened cannot remove the pinned inode
    while the package is still being read.
    """

    def __init__(self, path, digest, count, instrument, *, snapshot, sequence=None):
        self.path = path
        self.expected_digest = digest
        self.expected_count = count
        self.instrument = instrument
        self.snapshot = snapshot
        self.fixed_sequence = sequence
        try:
            self.handle = self.path.open("rb")
        except OSError as error:
            raise CorruptCatalog(
                f"cannot open handoff source {self.path.name}: {error}"
            ) from error
        self.iterator = None
        self.verified = False

    def __iter__(self):
        if self.iterator is None:
            self.iterator = self._iter()
        return self.iterator

    def _iter(self):
        digest = sha256()
        previous_key = None
        count = 0
        try:
            for line in self.handle:
                digest.update(line)
                if not line.endswith(b"\n"):
                    raise ValueError("incomplete handoff source line")
                envelope = json.loads(line)
                if type(envelope) is not list:
                    raise ValueError("expected a record array in handoff source")
                if self.snapshot:
                    if len(envelope) != 2 or type(envelope[0]) is not int:
                        raise ValueError("invalid snapshot envelope")
                    sequence, record_data = envelope
                else:
                    sequence = self.fixed_sequence
                    record_data = envelope
                record = Revision(*record_data)
                if previous_key is not None and record.key <= previous_key:
                    raise ValueError("handoff source record order")
                previous_key = record.key
                count += 1
                if record.instrument == self.instrument:
                    yield PublishedRevision(sequence, record)
            if count != self.expected_count or digest.hexdigest() != self.expected_digest:
                raise ValueError("handoff source length or digest mismatch")
            self.verified = True
        except (ValueError, TypeError, OSError) as error:
            raise CorruptCatalog(
                f"invalid handoff source {self.path.name}: {error}"
            ) from error

    def close(self):
        if self.handle is not None:
            self.handle.close()
            self.handle = None


class _HandoffReader:
    """Binary ``read(n)`` view over one deterministically rendered package."""

    def __init__(self, transfer_id, instrument, view, tick_ns, sources):
        self.transfer_id = transfer_id
        self.instrument = instrument
        self.view = view
        self.tick_ns = tick_ns
        self.sources = sources
        self._buffer = bytearray()
        self._generator = None
        self._closed = False

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        self.close()
        return False

    def _package_lines(self):
        hasher = sha256()
        merged = heapq.merge(
            *self.sources,
            key=lambda item: item.revision.key,
        )
        header = _line([self.transfer_id, self.instrument, self.view, self.tick_ns])
        hasher.update(header)
        yield header

        current_identity = None
        current = None

        def emit(item):
            revision = item.revision
            if revision.adjustment_ppm is None:
                return b""
            row = [
                item.sequence,
                revision.channel,
                revision.calibration,
                revision.start,
                revision.stop,
                revision.adjustment_ppm,
            ]
            line = _line(row)
            hasher.update(line)
            return line

        for item in merged:
            identity = (item.revision.channel, item.revision.calibration)
            if current_identity is None or identity != current_identity:
                if current is not None:
                    line = emit(current)
                    if line:
                        yield line
                current_identity = identity
            current = item
        if current is not None:
            line = emit(current)
            if line:
                yield line

        # Exhausting every source runs its count/digest verification; the open
        # descriptors stay valid until here even if the view was retired.
        for source in self.sources:
            source.close()
        yield _line(["sha256", hasher.hexdigest()])

    def read(self, size=-1):
        if self._closed:
            raise ValueError("cannot read from a closed handoff package")
        if size is None or size == -1:
            size = _HANDOFF_READ_CHUNK
        if type(size) is not int or size < 0:
            raise ValueError("read size must be a nonnegative integer")
        if size == 0:
            return b""
        if self._generator is None:
            self._generator = self._package_lines()
        while len(self._buffer) < size:
            try:
                line = next(self._generator)
            except StopIteration:
                break
            self._buffer.extend(line)
        if not self._buffer:
            return b""
        piece = bytes(self._buffer[:size])
        del self._buffer[:size]
        return piece

    def close(self):
        if self._closed:
            return
        self._closed = True
        for source in self.sources:
            if source.handle is not None:
                source.handle.close()


class _HandoffLineStream:
    """Incremental newline-delimited reader for a short-read binary stream."""

    def __init__(self, stream):
        self.stream = stream
        self.buffer = bytearray()
        self.eof = False

    def read_line(self):
        while b"\n" not in self.buffer:
            if self.eof:
                if self.buffer:
                    raise ValueError("handoff package ends without a newline")
                return None
            chunk = self.stream.read(_HANDOFF_READ_CHUNK)
            if not chunk:
                self.eof = True
                continue
            if not isinstance(chunk, (bytes, bytearray)):
                raise ValueError("handoff stream read returned non-binary data")
            self.buffer.extend(chunk)
        index = self.buffer.index(b"\n") + 1
        line = bytes(self.buffer[:index])
        del self.buffer[:index]
        if not self.buffer and self.eof:
            self.buffer = bytearray()
        return line


def _handoff_parse_package(stream, instrument, tick_local, route_map, spool):
    """Read, verify, and policy-check one complete handoff package.

    Converted, structurally valid rows are streamed straight into ``spool`` as
    ordinary ``Revision`` JSON lines so a 120,000-revision package never has to
    fit in memory.  Returns ``(digest, header, policy_failed, row_count)``.
    Any structural problem raises ``ValueError``.
    """
    line_stream = _HandoffLineStream(stream)
    hasher = sha256()

    header_line = line_stream.read_line()
    if header_line is None:
        raise ValueError("empty handoff package")
    hasher.update(header_line)
    try:
        header = json.loads(header_line)
    except ValueError as error:
        raise ValueError("invalid handoff package header") from error
    if (type(header) is not list or len(header) != 4
            or any(type(part) is not int for part in (header[2], header[3]))):
        raise ValueError("invalid handoff package header")
    transfer_id, header_instrument, view, tick_source = header
    _handoff_validate_transfer(transfer_id)
    if type(header_instrument) is not str or header_instrument != instrument:
        raise ValueError("handoff package instrument does not match the receiver")
    if type(view) is not int or type(view) is bool or view < 1:
        raise ValueError("handoff package view must be a positive publication sequence")
    _handoff_validate_tick(tick_source)

    previous_key = None
    policy_failed = False
    row_count = 0

    while True:
        line = line_stream.read_line()
        if line is None:
            raise ValueError("truncated handoff package: missing digest line")
        try:
            data = json.loads(line)
        except ValueError as error:
            raise ValueError("invalid handoff package line") from error
        if type(data) is list and len(data) == 2 and data[0] == "sha256":
            if type(data[1]) is not str or not _hex(data[1], 64):
                raise ValueError("invalid handoff digest line")
            trailing = line_stream.read_line()
            if trailing is not None or line_stream.buffer:
                raise ValueError("handoff package contains bytes after the digest")
            # The digest covers the preceding original bytes only; the digest
            # line itself is not part of the hash input.
            if hasher.hexdigest() != data[1]:
                raise ValueError("handoff package digest mismatch")
            break
        hasher.update(line)

        if type(data) is not list or len(data) != 6:
            raise ValueError("each handoff revision must contain six fields")
        sequence, channel, calibration, start, stop, ppm = data
        if (type(sequence) is not int or type(sequence) is bool
                or not 1 <= sequence <= view):
            raise ValueError("handoff revision sequence must be between 1 and view")
        if type(channel) is not str or not channel or len(channel) > _HANDOFF_NAME_LIMIT:
            raise ValueError("invalid channel name in handoff package")
        if (type(calibration) is not str or not calibration
                or len(calibration) > _HANDOFF_NAME_LIMIT):
            raise ValueError("invalid calibration name in handoff package")
        if (type(start) is not int or type(stop) is not int
                or not 0 <= start < stop):
            raise ValueError("invalid source calibration interval")
        if type(ppm) is not int or type(ppm) is bool:
            raise ValueError("handoff adjustment must be an integer ppm")
        key = (channel, calibration)
        if previous_key is not None and key < previous_key:
            raise ValueError("handoff revisions must be sorted by channel and calibration")
        # Rows arrive sorted by (channel, calibration), so a duplicate identity
        # is necessarily adjacent and needs no retained identity set.
        if key == previous_key:
            raise ValueError("handoff package contains a duplicated identity")
        previous_key = key
        row_count += 1

        route = route_map.get(channel)
        if route is None:
            # No local mapping: a policy rejection, and nothing to convert.
            policy_failed = True
            continue

        local_channel, window_start, window_stop, max_ppm = route
        local_start = _handoff_convert(start, tick_source, tick_local)
        local_stop = _handoff_convert(stop, tick_source, tick_local)
        if local_start is None or local_stop is None or local_start >= local_stop:
            policy_failed = True
        elif not (window_start <= local_start and local_stop <= window_stop):
            policy_failed = True
        if abs(ppm) > max_ppm:
            policy_failed = True

        # Structural validity does not depend on the policy outcome.  Converted
        # values are retained for the (later, possibly successful) commit; a
        # policy failure makes the whole transfer return before they are used.
        spool.write(_line([
            instrument,
            local_channel,
            calibration,
            local_start if local_start is not None else 0,
            local_stop if local_stop is not None else 1,
            ppm,
        ]))

    if row_count == 0:
        raise ValueError("empty handoff package: no revisions were transferred")
    return hasher.hexdigest(), header, policy_failed, row_count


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


# ---------------------------------------------------------------------------
# In-service inspection desk scheduling and power-on interlocking.
#
# The desk owns a durable manifest (one JSON document, atomically replaced)
# describing which work orders have been issued and which have finished.
# A POSIX flock serializes power-on state changes across processes while the
# read-only plan takes a shared lock so several planners can observe one
# consistent station state together with one calibration publication view.
# Calibration judgments always go through the supplied CalibrationCatalog, so
# its digest verification, view retirement, and publication rules apply.
# ---------------------------------------------------------------------------

DESK_MANIFEST_NAME = "inspection-desk.json"
DESK_REGISTRY_NAME = "inspection-registry.json"
DESK_LOCK_NAME = "inspection-desk.lock"
DESK_MAX_JOBS = 10
DESK_MAX_OPTIONS = 4
DESK_MAX_TIME = 1_000_000_000
DESK_NAME_LIMIT = 100


def _desk_validate_name(value, label):
    if type(value) is not str or not value or len(value) > DESK_NAME_LIMIT:
        raise ValueError(f"invalid {label} name")


def _desk_validate_jobs(jobs):
    """Validate and normalize the ordered work order list."""
    if not isinstance(jobs, (list, tuple)) or not 1 <= len(jobs) <= DESK_MAX_JOBS:
        raise ValueError(f"jobs must contain 1 to {DESK_MAX_JOBS} work orders")
    normalized = []
    job_names = set()
    for entry in jobs:
        if not isinstance(entry, (list, tuple)) or len(entry) != 3:
            raise ValueError("each work order must be (job, duration, options)")
        job, duration, options = entry
        _desk_validate_name(job, "job")
        if job in job_names:
            raise ValueError("work order names must be distinct")
        job_names.add(job)
        if type(duration) is not int or duration <= 0 or duration > DESK_MAX_TIME:
            raise ValueError("duration must be a positive integer not exceeding 1e9")
        if not isinstance(options, (list, tuple)) or not 1 <= len(options) <= DESK_MAX_OPTIONS:
            raise ValueError(
                f"each work order must offer 1 to {DESK_MAX_OPTIONS} candidates"
            )
        normalized_options = []
        seen_candidates = set()
        for option in options:
            if not isinstance(option, (list, tuple)) or len(option) != 5:
                raise ValueError(
                    "each candidate must be (station, instrument, channel, start, max_ppm)"
                )
            station, instrument, channel, start, max_ppm = option
            _desk_validate_name(station, "station")
            _desk_validate_name(instrument, "instrument")
            _desk_validate_name(channel, "channel")
            if type(start) is not int or not 0 <= start <= DESK_MAX_TIME:
                raise ValueError("candidate start must be an integer in [0, 1e9]")
            if type(max_ppm) is not int or type(max_ppm) is bool or max_ppm < 0:
                raise ValueError("max_ppm must be a nonnegative integer")
            candidate = (station, instrument, channel, start, max_ppm)
            if candidate in seen_candidates:
                raise ValueError("a work order's candidates must be distinct")
            seen_candidates.add(candidate)
            normalized_options.append(list(candidate))
        normalized.append([job, duration, normalized_options])
    return normalized


def _desk_effective_intervals(history):
    """The effective (withdrawal-folded, last-revision-wins) interval set."""
    current = {}
    for published in history:
        current[published.revision.calibration] = published
    intervals = []
    for published in current.values():
        revision = published.revision
        if revision.adjustment_ppm is not None:
            intervals.append(
                (revision.start, revision.stop, revision.adjustment_ppm)
            )
    return intervals


def _desk_window_feasible(catalog, instrument, channel, start, stop,
                          max_ppm, view, cache):
    """True when one unique in-limit effective calibration covers the window.

    Every integer time in the half-open ``[start, stop)`` window must resolve
    to exactly one effective non-withdrawn revision whose adjustment absolute
    value stays within ``max_ppm``.  Ambiguous coverage, an uncovered time, or
    an out-of-limit adjustment makes the candidate unusable.  ``cache``
    memoizes the effective intervals per channel so one plan/begin call reads
    each catalog channel only once.
    """
    key = (instrument, channel)
    intervals = cache.get(key)
    if intervals is None:
        history = catalog.history(instrument, channel, view=view)
        intervals = _desk_effective_intervals(history)
        cache[key] = intervals
    # Only in-limit revisions overlapping the window can cover it.  An
    # overlapping out-of-limit revision is simply unusable, so it is treated
    # as absent rather than counted as a second cover.  Each clipped interval
    # contributes a +1 at its start and a -1 at its half-open end.
    events = {}
    for left, right, adjustment_ppm in intervals:
        if abs(adjustment_ppm) > max_ppm:
            continue
        clipped_left = max(left, start)
        clipped_right = min(right, stop)
        if clipped_left < clipped_right:
            events[clipped_left] = events.get(clipped_left, 0) + 1
            events[clipped_right] = events.get(clipped_right, 0) - 1
    # Walk every nonempty segment in boundary order.  The active-cover count
    # on each segment inside the window must be exactly one: zero means an
    # uncovered time piece and two or more means ambiguous coverage.
    active = 0
    previous = start
    for boundary in sorted(events):
        if boundary > previous and previous < stop:
            if active != 1:
                return False
        active += events[boundary]
        previous = max(previous, boundary)
    return previous >= stop and active == 0


class InspectionDesk:
    """Durable scheduling and power-on interlock for shared inspection desks.

    The same directory may be opened by several processes using the identical
    work order; a mismatching order or an invalid argument raises
    ``ValueError``.  Every desk opened against one catalog coordinates through
    a catalog-global occupancy registry, so a station or gauge can never be
    held by running trials in two different desk directories at once.  Each
    desk directory keeps only its validated work order; the registry (its
    issues and completions) lives next to the catalog under its own file lock.
    ``plan`` takes a shared snapshot while ``begin`` / ``finish`` serialize
    exclusively, and no lock is held across either checkpoint observation.
    """

    def __init__(self, catalog, directory, jobs):
        if not isinstance(catalog, CalibrationCatalog):
            raise ValueError("catalog must be a CalibrationCatalog")
        self.catalog = catalog
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        # The registry key identifies a work order within one desk directory;
        # the resolved absolute path makes the same desk stable across reopen
        # while keeping identically named jobs in different desks distinct.
        self.desk_id = str(self.directory.resolve())
        self.jobs = _desk_validate_jobs(jobs)
        self.job_index = {entry[0]: index for index, entry in enumerate(self.jobs)}
        self.config_path = self.directory / DESK_MANIFEST_NAME
        # Shared, catalog-global coordination state.
        self.registry_path = self.catalog.directory / DESK_REGISTRY_NAME
        self.registry_lock_path = self.catalog.directory / DESK_LOCK_NAME
        with self._registry_lock(fcntl.LOCK_EX):
            if self.config_path.exists():
                config = self._read_config()
                if config.get("jobs") != self.jobs:
                    raise ValueError(
                        "InspectionDesk work order differs from the existing directory"
                    )
            else:
                self._atomic_write(
                    self.config_path,
                    {"version": 1, "jobs": self.jobs},
                    self.directory,
                )
            if not self.registry_path.exists():
                self._atomic_write(
                    self.registry_path,
                    {"version": 1, "issued": {}, "finished": []},
                    self.catalog.directory,
                )

    # -- persistence and locking -----------------------------------------

    @contextmanager
    def _registry_lock(self, operation):
        with self.registry_lock_path.open("ab") as lock_file:
            fcntl.flock(lock_file, operation)
            yield

    @staticmethod
    def _fsync_directory(directory):
        dir_fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)

    def _atomic_write(self, destination, document, directory):
        temporary = None
        try:
            with NamedTemporaryFile(
                dir=directory, prefix=".stage-desk-", delete=False
            ) as file:
                temporary = Path(file.name)
                file.write(_line(document))
                file.flush()
                os.fsync(file.fileno())
            os.replace(temporary, destination)
            temporary = None
            self._fsync_directory(directory)
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)

    def _read_config(self):
        try:
            document = json.loads(self.config_path.read_bytes())
        except OSError as error:
            raise CorruptCatalog("cannot read inspection-desk.json") from error
        except ValueError as error:
            raise CorruptCatalog("invalid inspection-desk.json") from error
        if type(document) is not dict or document.get("version") != 1:
            raise CorruptCatalog("unsupported inspection desk config")
        if not isinstance(document.get("jobs"), list):
            raise CorruptCatalog("invalid inspection desk config structure")
        return document

    def _read_registry(self):
        try:
            document = json.loads(self.registry_path.read_bytes())
        except OSError as error:
            raise CorruptCatalog("cannot read the inspection registry") from error
        except ValueError as error:
            raise CorruptCatalog("invalid inspection registry") from error
        if type(document) is not dict or document.get("version") != 1:
            raise CorruptCatalog("unsupported inspection registry")
        if (not isinstance(document.get("issued"), dict)
                or not isinstance(document.get("finished"), list)):
            raise CorruptCatalog("invalid inspection registry structure")
        return document

    def _write_registry(self, registry):
        self._atomic_write(
            self.registry_path, registry, self.catalog.directory
        )

    def _issue_key(self, job):
        """Registry key for one work order in this desk directory."""
        return f"{self.desk_id}\0{job}"

    def _running(self, registry):
        """Issued records that have not been confirmed finished."""
        finished = set(registry["finished"])
        return {
            key: record
            for key, record in registry["issued"].items()
            if key not in finished
        }

    # -- planning --------------------------------------------------------

    def plan(self, now):
        """Return ``(view, choices)`` for one consistent planning snapshot.

        Only jobs not yet powered on are scheduled.  A candidate is usable
        when it starts no earlier than ``now``, its whole measurement window
        has unique in-limit calibration coverage in the current view, and its
        station/instrument conflicts neither a running trial (in any desk on
        this catalog) nor another selected candidate whose window overlaps.
        The selection first maximizes the number of scheduled jobs and then is
        lexicographically smallest with ``None`` ordered after every index.
        """
        if type(now) is not int or type(now) is bool or not 0 <= now <= DESK_MAX_TIME:
            raise ValueError("now must be an integer in [0, 1e9]")
        with self._registry_lock(fcntl.LOCK_SH):
            registry = self._read_registry()
            # One publication view governs every calibration judgment in this
            # call; current_view() reads the catalog manifest without its
            # writer lock, so concurrent publishers remain safe.
            view = self.catalog.current_view()
            running = self._running(registry)
            occupied_stations = {record["station"] for record in running.values()}
            occupied_instruments = {
                record["instrument"] for record in running.values()
            }

            cache = {}
            nodes = []
            for job_index, (job, duration, options) in enumerate(self.jobs):
                if self._issue_key(job) in registry["issued"]:
                    # Already powered on (running or finished): never rescheduled.
                    nodes.append(None)
                    continue
                feasible = []
                for option_index, candidate in enumerate(options):
                    station, instrument, channel, start, max_ppm = candidate
                    if start < now:
                        continue
                    if station in occupied_stations or instrument in occupied_instruments:
                        # A running trial keeps its desk and gauge until the
                        # actual completion, even past its planned end time.
                        continue
                    if not _desk_window_feasible(
                        self.catalog, instrument, channel, start,
                        start + duration, max_ppm, view, cache,
                    ):
                        continue
                    feasible.append((option_index, candidate))
                nodes.append(feasible)

            offsets, conflict_masks = self._build_conflict_masks(nodes)
            upper_bound = sum(1 for feasible in nodes if feasible is not None and feasible)
            best = {"choices": None, "count": -1}
            self._plan_search(
                nodes, offsets, conflict_masks, 0, 0, 0, [], upper_bound, best
            )
            return view, tuple(best["choices"])

    def _build_conflict_masks(self, nodes):
        """For every candidate global bit, the OR of global bits it blocks.

        Two candidates conflict when their measurement windows overlap and
        they share a station or an instrument (different channels of one
        instrument are still mutually exclusive).  Candidate ``(i, j)`` owns a
        bit indexed by its feasible-list position; with at most 10 jobs and 4
        candidates the whole mask fits in one Python integer.
        """
        offsets = []
        total = 0
        for feasible in nodes:
            offsets.append(total)
            # Only feasible candidates occupy a global bit; None/already-on
            # nodes contribute none, and infeasible option indices leave no
            # gap because the bit space is indexed by feasible-list position.
            if feasible is not None:
                total += len(feasible)
        masks = {}
        for i, feasible_i in enumerate(nodes):
            if feasible_i is None:
                continue
            duration_i = self.jobs[i][1]
            for position_i, (j, option_j) in enumerate(feasible_i):
                station_j, instrument_j, _ch_j, start_j, _ppm_j = option_j
                stop_j = start_j + duration_i
                blocked = 0
                for h, feasible_h in enumerate(nodes):
                    if feasible_h is None:
                        continue
                    duration_h = self.jobs[h][1]
                    for position_h, (k, option_k) in enumerate(feasible_h):
                        station_k, instrument_k, _ch_k, start_k, _ppm_k = option_k
                        stop_k = start_k + duration_h
                        overlaps = start_k < stop_j and start_j < stop_k
                        if overlaps and (
                            station_k == station_j or instrument_k == instrument_j
                        ):
                            blocked |= 1 << (offsets[h] + position_h)
                masks[(i, j)] = blocked
        return offsets, masks

    def _plan_search(self, nodes, offsets, conflict_masks, index,
                     blocked_mask, scheduled, partial, upper_bound, best):
        if best["count"] == upper_bound:
            return
        if index == len(nodes):
            if scheduled > best["count"]:
                best["count"] = scheduled
                best["choices"] = list(partial)
            return
        feasible = nodes[index]
        if feasible is None:
            # Already powered on: reported as None and never rescheduled.
            partial.append(None)
            self._plan_search(
                nodes, offsets, conflict_masks, index + 1, blocked_mask,
                scheduled, partial, upper_bound, best,
            )
            partial.pop()
            return

        base = offsets[index]
        # Candidate indices ascending first so the first optimum found is the
        # lexicographically smallest tuple; None (skip) is explored last.
        for position, (option_index, _candidate) in enumerate(feasible):
            global_bit = base + position
            if blocked_mask & (1 << global_bit):
                continue
            partial.append(option_index)
            self._plan_search(
                nodes, offsets, conflict_masks, index + 1,
                blocked_mask | conflict_masks[(index, option_index)],
                scheduled + 1, partial, upper_bound, best,
            )
            partial.pop()
            if best["count"] == upper_bound:
                return
        partial.append(None)
        self._plan_search(
            nodes, offsets, conflict_masks, index + 1, blocked_mask,
            scheduled, partial, upper_bound, best,
        )
        partial.pop()

    # -- power-on interlock ---------------------------------------------

    def begin(self, job, option, now, *, checkpoint=None):
        """Issue one power-on request or report why it cannot be granted.

        Returns ``("started", view)`` on the first durable issue,
        ``("busy", None)`` when the station or instrument is held by a running
        trial, or ``("calibration", None)`` when the full window is not backed
        by unique in-limit calibration in the latest view.  Occupancy is
        judged before calibration and a rejection reserves nothing.  The same
        request replayed after issue returns the original view without taking
        resources again.  ``ValueError`` covers bad arguments, a time
        mismatch, or changing candidate for an already-started work order.
        """
        if checkpoint is not None and not callable(checkpoint):
            raise ValueError("checkpoint must be callable")
        if type(job) is not str:
            raise ValueError("invalid job name")
        job_index = self.job_index.get(job)
        if job_index is None:
            raise ValueError("unknown work order")
        if type(option) is not int or type(option) is bool or not 0 <= option < DESK_MAX_OPTIONS:
            raise ValueError("option must be a candidate index")
        entry = self.jobs[job_index]
        _job, duration, options = entry
        if option >= len(options):
            raise ValueError("option must be a candidate index")
        candidate = options[option]
        station, instrument, channel, start, max_ppm = candidate
        if type(now) is not int or type(now) is bool or not 0 <= now <= DESK_MAX_TIME:
            raise ValueError("now must be an integer in [0, 1e9]")
        if now != start:
            raise ValueError("the first issue requires now to equal the candidate start")

        # Phase 1: validate under the exclusive registry lock, then release it
        # for the pending observation point so other processes can publish,
        # plan, and issue concurrently while the callback is parked.
        issue_key = self._issue_key(job)
        with self._registry_lock(fcntl.LOCK_EX):
            registry = self._read_registry()
            existing = registry["issued"].get(issue_key)
            if existing is not None:
                if existing["option"] != option:
                    raise ValueError(
                        "an already started work order cannot switch candidates"
                    )
                # Idempotent replay: return the original witnessed view even if
                # the trial finished or that view has since been retired.
                return "started", existing["view"]
            verdict, view = self._guarded_verdict(
                registry, station, instrument, channel, start,
                start + duration, max_ppm,
            )
            if verdict != "ok":
                # Occupancy/calibration rejection reserves no resource.
                return verdict, None

        # The request is still unissued here and no lock is held.  If this
        # process terminates during the callback no power-on right exists.
        if checkpoint is not None:
            checkpoint("pending")

        # Phase 2: re-acquire the lock and re-observe everything.  Another
        # process may have won the resource or a new overlapping calibration
        # may have been published while the callback was parked.
        with self._registry_lock(fcntl.LOCK_EX):
            registry = self._read_registry()
            if issue_key in registry["issued"]:
                record = registry["issued"][issue_key]
                if record["option"] != option:
                    raise ValueError(
                        "an already started work order cannot switch candidates"
                    )
                return "started", record["view"]
            verdict, view = self._guarded_verdict(
                registry, station, instrument, channel, start,
                start + duration, max_ppm,
            )
            if verdict != "ok":
                return verdict, None

            record = {
                "option": option,
                "station": station,
                "instrument": instrument,
                "channel": channel,
                "start": start,
                "stop": start + duration,
                "max_ppm": max_ppm,
                "view": view,
            }
            issued = dict(registry["issued"])
            issued[issue_key] = record
            self._write_registry({
                "version": 1,
                "issued": issued,
                "finished": registry["finished"],
            })

        # The issue is durable and visible to every other desk now, while this
        # call has not returned yet and no lock is held.  Termination here
        # leaves the issue and its occupancy in place for the next reopen.
        if checkpoint is not None:
            checkpoint("issued")
        return "started", view

    def _guarded_verdict(self, registry, station, instrument, channel,
                        start, stop, max_ppm):
        """Judge occupancy first, then full-window calibration at the latest view."""
        for _name, record in self._running(registry).items():
            if record["station"] == station or record["instrument"] == instrument:
                return "busy", None
        view = self.catalog.current_view()
        cache = {}
        if not _desk_window_feasible(
            self.catalog, instrument, channel, start, stop,
            max_ppm, view, cache,
        ):
            return "calibration", None
        return "ok", view

    def finish(self, job):
        """Confirm the actual completion and release the held resources."""
        if type(job) is not str or job not in self.job_index:
            raise ValueError("unknown work order")
        issue_key = self._issue_key(job)
        with self._registry_lock(fcntl.LOCK_EX):
            registry = self._read_registry()
            if issue_key not in registry["issued"]:
                raise ValueError("work order has not been powered on")
            finished = list(registry["finished"])
            if issue_key not in finished:
                finished.append(issue_key)
            self._write_registry({
                "version": 1,
                "issued": registry["issued"],
                "finished": finished,
            })
        return None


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


# ---------------------------------------------------------------------------
# Batch recall review: per-incident evidence failure tracing and disposal.
#
# One directory holds exactly one incident report.  ``assess`` freezes the
# catalog history between the two publication views by pinning the exact
# backing files (open descriptors survive a concurrent ``compact`` that
# unlinks the segment/snapshot inodes), consumes the single-pass ``lots``
# iterable once into compact per-pair query arrays, and replays each queried
# instrument/channel pair's revision stream in publication order.  The final
# per-lot result table is a fixed-width binary file committed behind an
# atomic JSON manifest, so a kill at the ``captured`` checkpoint leaves no
# report while a kill at ``visible`` leaves a fully queryable one that no
# longer needs the catalog views or the batch input.
# ---------------------------------------------------------------------------

RECALL_MANIFEST_NAME = "recall-report.json"
RECALL_DATA_NAME = "recall-data.bin"
RECALL_LOCK_NAME = "recall.lock"
RECALL_TEMP_PREFIX = ".recall-"
RECALL_TEMP_SUFFIX = ".tmp"
RECALL_MAX_LOTS = 120_000
RECALL_MAX_BACKUPS = 4
RECALL_MAX_EVIDENCE = 1 + RECALL_MAX_BACKUPS
RECALL_LOT_MAX = 1_000_000_000
RECALL_NAME_LIMIT = 100
RECALL_HEX_DIGEST_LENGTH = 64

# Record layout (little-endian, no alignment):
#   u32 lot id, u8 evidence count, 5 x u32 first-failure sequence (0 = None),
#   u8 action tag, u8 lab pair i, u8 lab pair j (0xFF = absent).
RECALL_RECORD_STRUCT = struct.Struct("<IB5IBBB")
RECALL_RECORD_SIZE = RECALL_RECORD_STRUCT.size

RECALL_TAG_RETAIN = 0
RECALL_TAG_LAB = 1
RECALL_TAG_QUARANTINE = 2
RECALL_PAIR_ABSENT = 0xFF

# Per-point query spool record: unsigned 64-bit time, u32 flat evidence index.
RECALL_Q_STRUCT = struct.Struct("<QI")
RECALL_Q_RECORD_SIZE = RECALL_Q_STRUCT.size
RECALL_Q_SPOOL_PREFIX = ".recall-q-"
RECALL_Q_SPOOL_SUFFIX = ".bin"


class _RecallPairQueries:
    """Compact aligned query arrays for one ``(instrument, channel)`` pair.

    All pairs' raw points are spooled to disk during the single lot pass; only
    the pair currently being judged is loaded into these arrays, keeping the
    assess process inside its address-space budget at 120,000 lots.
    """

    __slots__ = ("at", "evidence", "base_ppm", "failed")

    def __init__(self):
        # Measurement times are nonnegative catalog times; unsigned 64 keeps
        # every catalog-representable value without boxing Python ints.
        self.at = array("Q")
        # Flat index of the evidence slot owning each point.
        self.evidence = array("I")
        # Unique issued-view correction for each point (filled at baseline).
        self.base_ppm = array("q")
        # Per-point flag: its first failing sequence has already been recorded.
        self.failed = bytearray()

    @classmethod
    def load_spool(cls, path):
        queries = cls()
        chunk_records = 8192
        chunk_size = RECALL_Q_RECORD_SIZE * chunk_records
        with Path(path).open("rb") as handle:
            while True:
                chunk = handle.read(chunk_size)
                if not chunk:
                    break
                for at, evidence_index in RECALL_Q_STRUCT.iter_unpack(chunk):
                    queries.at.append(at)
                    queries.evidence.append(evidence_index)
        queries.base_ppm = array("q", [0]) * len(queries.at)
        queries.failed = bytearray(len(queries.at))
        return queries


class _RecallInput:
    """Validated, compactly stored lot/evidence descriptors for one assessment.

    The per-point query payloads live in per-pair spool files (see
    ``pair_spools``); only the small per-lot/per-evidence descriptor arrays
    stay in memory.
    """

    __slots__ = (
        "lot_count", "lot_ids", "ev_starts", "ev_fail",
        "ev_instruments", "pair_keys", "pair_spools",
    )

    def __init__(self):
        self.lot_count = 0
        self.lot_ids = array("I")
        # ev_starts[l] is the flat evidence index where lot l begins; the
        # final entry is the total evidence count (length lot_count + 1).
        self.ev_starts = array("I")
        # First-failure publication sequence per flat evidence (0 = never).
        self.ev_fail = array("I")
        # Two interned instrument ids per flat evidence, gauge first.
        self.ev_instruments = array("I")
        # pair id -> (instrument, channel); pair_spools[pid] is its query file.
        self.pair_keys = []
        self.pair_spools = []


class _RecallPinnedSource:
    """A backing JSONL file opened eagerly and verified on every pass.

    The open descriptor pins the inode, so a concurrent ``compact`` that
    commits a new bound and unlinks the old segment or orphan snapshot does
    not change the bytes this assessment judges.  Iteration verifies the
    line count and whole-file digest and the key sort order.
    """

    def __init__(self, path, digest, count, *, snapshot, sequence=None):
        self.path = Path(path)
        self.expected_digest = digest
        self.expected_count = count
        self.snapshot = snapshot
        self.sequence = sequence
        try:
            self.handle = self.path.open("rb")
        except OSError as error:
            raise CorruptCatalog(
                f"cannot open recall source {self.path.name}: {error}"
            ) from error

    def records(self):
        """Yield ``(sequence, instrument, channel, calibration, start, stop, ppm)``."""
        digest = sha256()
        previous_key = None
        count = 0
        try:
            self.handle.seek(0)
            for line in self.handle:
                digest.update(line)
                if not line.endswith(b"\n"):
                    raise ValueError("incomplete line")
                envelope = json.loads(line)
                if self.snapshot:
                    if type(envelope) is not list or len(envelope) != 2:
                        raise ValueError("invalid recall snapshot envelope")
                    sequence, record_data = envelope
                    if type(sequence) is not int or type(sequence) is bool or sequence < 1:
                        raise ValueError("invalid recall snapshot sequence")
                else:
                    sequence = self.sequence
                    record_data = envelope
                if type(record_data) is not list or len(record_data) != 6:
                    raise ValueError("invalid recall revision record")
                instrument, channel, calibration, start, stop, ppm = record_data
                key = (instrument, channel, calibration)
                if previous_key is not None and key <= previous_key:
                    raise ValueError("recall source record order")
                previous_key = key
                count += 1
                yield (
                    sequence, instrument, channel, calibration,
                    start, stop, ppm,
                )
            if (count != self.expected_count
                    or digest.hexdigest() != self.expected_digest):
                raise ValueError("recall source length or digest mismatch")
        except (ValueError, TypeError, OSError) as error:
            raise CorruptCatalog(
                f"invalid recall source {self.path.name}: {error}"
            ) from error

    def close(self):
        if self.handle is not None:
            self.handle.close()
            self.handle = None


def _recall_validate_point(point):
    if not isinstance(point, (list, tuple)) or len(point) != 3:
        raise ValueError("each evidence point must be an (instrument, channel, at) triple")
    instrument, channel, at = point
    if (type(instrument) is not str or not instrument
            or len(instrument) > RECALL_NAME_LIMIT):
        raise ValueError("invalid evidence instrument name")
    if (type(channel) is not str or not channel
            or len(channel) > RECALL_NAME_LIMIT):
        raise ValueError("invalid evidence channel name")
    if type(at) is not int or type(at) is bool or at < 0:
        raise ValueError("evidence measurement time must be a nonnegative integer")
    return instrument, channel, at


def _recall_normalize_evidence(evidence):
    """Validate one lot's ordered evidence (issued first, then 0–4 backups)."""
    try:
        entries = list(evidence)
    except TypeError as error:
        raise ValueError("evidence must be a sequence of two-point evidences") from error
    if not 1 <= len(entries) <= RECALL_MAX_EVIDENCE:
        raise ValueError(
            "each lot needs the issued evidence plus zero to four backup evidences"
        )
    normalized = []
    for entry in entries:
        if not isinstance(entry, (list, tuple)) or len(entry) != 2:
            raise ValueError("each evidence must contain exactly two points")
        first = _recall_validate_point(entry[0])
        second = _recall_validate_point(entry[1])
        if first[0] == second[0]:
            raise ValueError("the gauge and standard instrument names must differ")
        normalized.append((first, second))
    return normalized


class RecallReview:
    """One durable incident report in ``directory`` against a ``CalibrationCatalog``.

    Construction opens an already committed report when present; otherwise
    ``impact`` and ``action`` return ``None`` until ``assess`` commits.  The
    catalog is only needed by ``assess``; reopened reports answer queries from
    their own digest-verified table even if every original view has since been
    retired.
    """

    def __init__(self, catalog, directory):
        if not isinstance(catalog, CalibrationCatalog):
            raise ValueError("catalog must be a CalibrationCatalog")
        self.catalog = catalog
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.report_path = self.directory / RECALL_MANIFEST_NAME
        self.data_path = self.directory / RECALL_DATA_NAME
        self.lock_path = self.directory / RECALL_LOCK_NAME
        self._report = None
        self._data_handle = None
        if self.report_path.exists():
            self._load_report()

    def close(self):
        """Release the open data-table handle (idempotent)."""
        if self._data_handle is not None:
            self._data_handle.close()
            self._data_handle = None

    # -- persistence helpers --------------------------------------------

    @contextmanager
    def _lock(self):
        with self.lock_path.open("ab") as lock_file:
            fcntl.flock(lock_file, fcntl.LOCK_EX)
            yield

    @staticmethod
    def _fsync_directory(directory):
        dir_fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)

    def _atomic_json(self, destination, document):
        temporary = None
        try:
            with NamedTemporaryFile(
                    dir=self.directory,
                    prefix=RECALL_TEMP_PREFIX + "manifest-",
                    suffix=RECALL_TEMP_SUFFIX, delete=False) as file:
                temporary = Path(file.name)
                file.write(_line(document))
                file.flush()
                os.fsync(file.fileno())
            os.replace(temporary, destination)
            temporary = None
            self._fsync_directory(self.directory)
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)

    def _discard_staging(self):
        for pattern in (
            f"{RECALL_TEMP_PREFIX}*{RECALL_TEMP_SUFFIX}",
            f"{RECALL_Q_SPOOL_PREFIX}*{RECALL_Q_SPOOL_SUFFIX}",
        ):
            for path in self.directory.glob(pattern):
                try:
                    path.unlink()
                except FileNotFoundError:
                    pass

    def _load_report(self):
        try:
            document = json.loads(self.report_path.read_bytes())
        except (OSError, ValueError) as error:
            raise CorruptCatalog("invalid recall-report.json") from error
        if type(document) is not dict or document.get("version") != 1:
            raise CorruptCatalog("unsupported recall report")
        issued = document.get("issued")
        through = document.get("through")
        lot_count = document.get("lot_count")
        record_size = document.get("record_size")
        data_name = document.get("data")
        digest = document.get("sha256")
        size = document.get("bytes")
        if (type(issued) is not int or type(issued) is bool or issued < 0
                or type(through) is not int or type(through) is bool
                or through < issued
                or type(lot_count) is not int or type(lot_count) is bool
                or not 1 <= lot_count <= RECALL_MAX_LOTS
                or record_size != RECALL_RECORD_SIZE
                or data_name != RECALL_DATA_NAME
                or not _hex(digest, RECALL_HEX_DIGEST_LENGTH)
                or type(size) is not int or type(size) is bool
                or size != lot_count * RECALL_RECORD_SIZE):
            raise CorruptCatalog("invalid recall report manifest")
        data_path = self.directory / data_name
        try:
            hasher = sha256()
            total = 0
            with data_path.open("rb") as handle:
                while True:
                    chunk = handle.read(1 << 20)
                    if not chunk:
                        break
                    hasher.update(chunk)
                    total += len(chunk)
        except OSError as error:
            raise CorruptCatalog("missing or unreadable recall data table") from error
        if total != size or hasher.hexdigest() != digest:
            raise CorruptCatalog("recall data table digest mismatch")
        self._report = document
        self._data_handle = data_path.open("rb")

    # -- assessment ------------------------------------------------------

    def assess(self, lots, *, issued, through, checkpoint=None):
        """Build and durably commit this directory's incident report.

        Returns ``None`` on success.  ``lots`` is a single-traversal iterable
        of ``(lot, evidence)``; the ``captured`` checkpoint runs after the view
        history is frozen and before any lot is consumed, and ``visible`` runs
        after the report is durable and queryable but before return.
        """
        if checkpoint is not None and not callable(checkpoint):
            raise ValueError("checkpoint must be callable")
        if type(issued) is not int or type(issued) is bool:
            raise ValueError("issued must be an integer publication sequence")
        if type(through) is not int or type(through) is bool:
            raise ValueError("through must be an integer publication sequence")
        if not 0 <= issued <= through:
            raise ValueError("require 0 <= issued <= through <= current_view()")

        with self._lock():
            if self.report_path.exists():
                raise ValueError("this recall directory already has a completed report")
            self._discard_staging()

            sources = []
            try:
                sources, bound = self._capture_sources(issued, through)

                # The two views and the history between them are determined and
                # pinned now; the caller has not yet yielded any lot.
                if checkpoint is not None:
                    checkpoint("captured")

                review_input = self._consume_lots(lots)
                self._judge_all(review_input, sources, bound, issued, through)
                digest, size = self._write_data_table(review_input)

                manifest = {
                    "version": 1,
                    "issued": issued,
                    "through": through,
                    "lot_count": review_input.lot_count,
                    "record_size": RECALL_RECORD_SIZE,
                    "data": RECALL_DATA_NAME,
                    "sha256": digest,
                    "bytes": size,
                }
                # Atomic manifest replacement is the visibility commit point;
                # the fixed-width data table is already fsynced and renamed.
                self._atomic_json(self.report_path, manifest)
                self._report = manifest
                if self._data_handle is not None:
                    self._data_handle.close()
                self._data_handle = self.data_path.open("rb")

                # The whole report is durable and queryable while the call has
                # not returned; a kill here must leave the complete report.
                if checkpoint is not None:
                    checkpoint("visible")
            except BaseException:
                self._discard_staging()
                raise
            finally:
                for source in sources:
                    source.close()
        return None

    def _capture_sources(self, issued, through):
        """Validate views and pin every backing file needed for the range."""
        catalog = self.catalog
        # Hold both coordination locks while reading the manifest/state and
        # opening descriptors so a concurrent compact cannot unlink a source
        # between the metadata read and the open (mirrors open_handoff).
        with catalog._publishing(), catalog._compact_lock():
            segments = catalog._segments()
            latest = len(segments)
            if through > latest:
                raise ValueError("through is not a committed publication sequence")
            state = catalog._compact_state()
            bound = state.keep_from if state is not None else 0
            if issued < bound:
                raise ExpiredView(
                    f"publication view {issued} is retired; "
                    f"the readable lower bound is {bound}"
                )

            sources = []
            try:
                if state is not None and bound > 0:
                    snapshot_path = (
                        catalog.directory
                        / f"{catalog.compact_snapshot_prefix}{state.name}"
                        f"{catalog.compact_snapshot_suffix}"
                    )
                    sources.append(_RecallPinnedSource(
                        snapshot_path, state.digest, state.count, snapshot=True,
                    ))
                # Sequences bound+1 .. through live in these segments.  The
                # snapshot supplies the folded state at the bound; views at or
                # below the bound are outside the allowed issued range.
                for sequence, segment in enumerate(
                        segments[bound:through], start=bound + 1):
                    segment_path = catalog.directory / f"segment-{segment.name}.jsonl"
                    sources.append(_RecallPinnedSource(
                        segment_path, segment.digest, segment.count,
                        snapshot=False, sequence=sequence,
                    ))
            except BaseException:
                for source in sources:
                    source.close()
                raise
        return sources, bound

    def _consume_lots(self, lots):
        """Traverse ``lots`` exactly once, validating and spooling its points.

        Lot/evidence descriptors stay in compact arrays; every measurement
        point is appended to a per-``(instrument, channel)`` binary spool so
        the judging phase loads only one pair's queries at a time.
        """
        try:
            iterator = iter(lots)
        except TypeError as error:
            raise ValueError("lots must be an iterable of (lot, evidence) pairs") from error

        data = _RecallInput()
        instrument_ids = {}
        pair_ids = {}
        spool_handles = {}
        previous_lot = 0
        lot_index = 0
        try:
            while True:
                try:
                    item = next(iterator)
                except StopIteration:
                    break
                if not isinstance(item, (list, tuple)) or len(item) != 2:
                    raise ValueError("each lot entry must be a (lot, evidence) pair")
                lot, evidence = item
                if (type(lot) is not int or type(lot) is bool
                        or not 1 <= lot <= RECALL_LOT_MAX):
                    raise ValueError(
                        "lot number must be a positive integer not exceeding 1e9"
                    )
                if lot <= previous_lot:
                    raise ValueError("lot numbers must be strictly increasing")
                previous_lot = lot
                if lot_index >= RECALL_MAX_LOTS:
                    raise ValueError("a report may contain at most 120,000 lots")

                normalized = _recall_normalize_evidence(evidence)

                data.lot_ids.append(lot)
                data.ev_starts.append(len(data.ev_fail))

                for points in normalized:
                    evidence_index = len(data.ev_fail)
                    data.ev_fail.append(0)
                    for instrument, channel, at in points:
                        instrument_id = instrument_ids.get(instrument)
                        if instrument_id is None and instrument not in instrument_ids:
                            instrument_id = len(instrument_ids)
                            instrument_ids[instrument] = instrument_id
                        data.ev_instruments.append(instrument_id)

                        pair_key = (instrument, channel)
                        pair_id = pair_ids.get(pair_key)
                        if pair_id is None and pair_key not in pair_ids:
                            pair_id = len(data.pair_keys)
                            pair_ids[pair_key] = pair_id
                            data.pair_keys.append(pair_key)
                            spool_path = (
                                self.directory
                                / f"{RECALL_Q_SPOOL_PREFIX}{pair_id:08d}"
                                f"{RECALL_Q_SPOOL_SUFFIX}"
                            )
                            data.pair_spools.append(spool_path)
                            spool_handles[pair_id] = spool_path.open("wb")
                        spool_handles[pair_id].write(
                            RECALL_Q_STRUCT.pack(at, evidence_index)
                        )

                lot_index += 1

            if lot_index == 0:
                raise ValueError("lots must contain 1 to 120,000 entries")
            data.lot_count = lot_index
            data.ev_starts.append(len(data.ev_fail))
        finally:
            for handle in spool_handles.values():
                handle.close()
        return data

    # -- history judging -------------------------------------------------

    def _judge_all(self, data, sources, bound, issued, through):
        """Judge every queried pair against the pinned frozen history."""
        for pair_id, (instrument, channel) in enumerate(data.pair_keys):
            spool_path = data.pair_spools[pair_id]
            queries = _RecallPairQueries.load_spool(spool_path)
            try:
                self._judge_pair(
                    queries, instrument, channel,
                    sources, bound, issued, through, data,
                )
            finally:
                # The per-pair query spool is consumed; remove it now so the
                # working volume never holds all point payloads at once.
                try:
                    spool_path.unlink()
                except FileNotFoundError:
                    pass

    def _judge_pair(self, queries, instrument, channel, sources,
                    bound, issued, through, data):
        """Replay one pair's revisions and fill baseline/first-failure data.

        The snapshot (when present) is the folded effective state at ``bound``;
        segment sources are replayed in ascending sequence order.  At the
        ``issued`` boundary every query must have exactly one covering
        non-withdrawn revision; each later boundary through ``through`` is the
        first candidate failure sequence for any point that becomes uncovered,
        ambiguous, or carries a different unique correction.
        """
        state = {}
        snapshot = sources[0] if sources and sources[0].snapshot else None
        segment_sources = [source for source in sources if not source.snapshot]

        if snapshot is not None:
            for _sequence, inst, ch, calibration, start, stop, ppm in snapshot.records():
                if inst == instrument and ch == channel:
                    state[calibration] = (start, stop, ppm)

        if issued == bound:
            # Includes bound == 0 with no snapshot: the empty view at 0.
            self._evaluate_layer(
                queries, state, issued, baseline=True, data=data,
                instrument=instrument, channel=channel,
            )

        for source in segment_sources:
            sequence = source.sequence
            for _seq, inst, ch, calibration, start, stop, ppm in source.records():
                if inst == instrument and ch == channel:
                    # Last revision of this calibration identity replaces the
                    # entire interval and adjustment (ppm None withdraws it).
                    state[calibration] = (start, stop, ppm)
            if sequence == issued:
                self._evaluate_layer(
                    queries, state, sequence, baseline=True, data=data,
                    instrument=instrument, channel=channel,
                )
            elif sequence > issued:
                self._evaluate_layer(
                    queries, state, sequence, baseline=False, data=data,
                    instrument=instrument, channel=channel,
                )

    def _evaluate_layer(self, queries, state, sequence, *, baseline, data,
                        instrument, channel):
        """Evaluate all of one pair's query times at one publication boundary."""
        # Difference events for the currently effective non-withdrawn
        # intervals: +count/+ppm at start, -count/-ppm at the half-open stop.
        events = []
        for start, stop, ppm in state.values():
            if ppm is not None:
                events.append((start, 1, ppm))
                events.append((stop, -1, -ppm))
        events.sort(key=lambda event: event[0])

        coordinates = []
        cumulative_count = array("i")
        cumulative_sum = array("q")
        active_count = 0
        active_sum = 0
        position = 0
        event_count = len(events)
        while position < event_count:
            coordinate = events[position][0]
            delta_count = 0
            delta_sum = 0
            while (position < event_count
                   and events[position][0] == coordinate):
                _x, count_delta, sum_delta = events[position]
                delta_count += count_delta
                delta_sum += sum_delta
                position += 1
            active_count += delta_count
            active_sum += delta_sum
            coordinates.append(coordinate)
            cumulative_count.append(active_count)
            cumulative_sum.append(active_sum)

        for query_index in range(len(queries.at)):
            at = queries.at[query_index]
            boundary = bisect_right(coordinates, at)
            if boundary == 0:
                cover_count = 0
                correction_sum = 0
            else:
                cover_count = cumulative_count[boundary - 1]
                correction_sum = cumulative_sum[boundary - 1]

            if baseline:
                if cover_count != 1:
                    evidence_index = queries.evidence[query_index]
                    lot_index = bisect_right(data.ev_starts, evidence_index) - 1
                    lot_id = data.lot_ids[lot_index] if 0 <= lot_index < data.lot_count else -1
                    raise ValueError((
                        f"issued view {sequence} does not give a unique correction "
                        f"for lot {lot_id} point {instrument}/{channel} at {at} "
                        f"(cover count {cover_count})"
                    ))
                queries.base_ppm[query_index] = correction_sum
            elif not queries.failed[query_index]:
                base_correction = queries.base_ppm[query_index]
                # With exactly one cover the prefix sum is that revision's ppm;
                # identity or sequence changes with the same unique ppm are
                # explicitly not a failure.
                if cover_count != 1 or correction_sum != base_correction:
                    queries.failed[query_index] = 1
                    evidence_index = queries.evidence[query_index]
                    previous = data.ev_fail[evidence_index]
                    if previous == 0 or sequence < previous:
                        data.ev_fail[evidence_index] = sequence

    # -- result table and disposition ------------------------------------

    def _action_for(self, data, lot_index):
        """Return ``(tag, backup_i, backup_j)`` for one lot."""
        start = data.ev_starts[lot_index]
        count = data.ev_starts[lot_index + 1] - start

        # The issued evidence is evidence slot zero.
        if data.ev_fail[start] == 0:
            return RECALL_TAG_RETAIN, RECALL_PAIR_ABSENT, RECALL_PAIR_ABSENT

        backup_count = count - 1
        for i in range(backup_count):
            evidence_i = start + 1 + i
            if data.ev_fail[evidence_i] != 0:
                continue
            instrument_i0 = data.ev_instruments[2 * evidence_i]
            instrument_i1 = data.ev_instruments[2 * evidence_i + 1]
            for j in range(i + 1, backup_count):
                evidence_j = start + 1 + j
                if data.ev_fail[evidence_j] != 0:
                    continue
                instrument_j0 = data.ev_instruments[2 * evidence_j]
                instrument_j1 = data.ev_instruments[2 * evidence_j + 1]
                # The two evidences together must name four distinct gauges.
                if len({instrument_i0, instrument_i1,
                        instrument_j0, instrument_j1}) == 4:
                    # Ascending i then ascending j yields the lexicographically
                    # smallest usable pair with i < j.
                    return RECALL_TAG_LAB, i, j
        return RECALL_TAG_QUARANTINE, RECALL_PAIR_ABSENT, RECALL_PAIR_ABSENT

    def _write_data_table(self, data):
        """Pack every lot's impact tuple and action into the fixed table."""
        temporary = None
        digest = sha256()
        total_bytes = 0
        try:
            with NamedTemporaryFile(
                    dir=self.directory,
                    prefix=RECALL_TEMP_PREFIX + "data-",
                    suffix=RECALL_TEMP_SUFFIX, delete=False) as file:
                temporary = Path(file.name)
                for lot_index in range(data.lot_count):
                    start = data.ev_starts[lot_index]
                    end = data.ev_starts[lot_index + 1]
                    evidence_count = end - start
                    impacts = [0] * RECALL_MAX_EVIDENCE
                    for slot in range(evidence_count):
                        impacts[slot] = data.ev_fail[start + slot]
                    tag, pair_i, pair_j = self._action_for(data, lot_index)
                    record = RECALL_RECORD_STRUCT.pack(
                        data.lot_ids[lot_index], evidence_count,
                        *impacts, tag, pair_i, pair_j,
                    )
                    file.write(record)
                    digest.update(record)
                    total_bytes += len(record)
                file.flush()
                os.fsync(file.fileno())
            os.replace(temporary, self.data_path)
            temporary = None
            self._fsync_directory(self.directory)
            return digest.hexdigest(), total_bytes
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)

    # -- queries ----------------------------------------------------------

    def _lookup(self, lot):
        report = self._report
        handle = self._data_handle
        if report is None or handle is None:
            return None
        if type(lot) is not int or type(lot) is bool or not 1 <= lot <= RECALL_LOT_MAX:
            return None

        count = report["lot_count"]
        record_size = report["record_size"]
        low, high = 0, count
        while low < high:
            middle = (low + high) // 2
            handle.seek(middle * record_size)
            prefix = handle.read(4)
            if len(prefix) != 4:
                raise CorruptCatalog("recall data table truncated")
            middle_lot = struct.unpack("<I", prefix)[0]
            if middle_lot < lot:
                low = middle + 1
            elif middle_lot > lot:
                high = middle
            else:
                handle.seek(middle * record_size)
                record = handle.read(record_size)
                if len(record) != record_size:
                    raise CorruptCatalog("recall data record truncated")
                return RECALL_RECORD_STRUCT.unpack(record)
        return None

    def impact(self, lot):
        """Return the per-evidence first-failure sequence tuple for a lot.

        Each entry is a publication sequence in ``(issued, through]`` or
        ``None`` when that evidence never failed.  Returns ``None`` when the
        report is not committed or the lot number is unknown.
        """
        record = self._lookup(lot)
        if record is None:
            return None
        evidence_count = record[1]
        slots = record[2:2 + RECALL_MAX_EVIDENCE]
        return tuple(None if sequence == 0 else sequence
                     for sequence in slots[:evidence_count])

    def action(self, lot):
        """Return the warehouse disposition for a lot, or ``None``."""
        record = self._lookup(lot)
        if record is None:
            return None
        tag = record[7]
        if tag == RECALL_TAG_RETAIN:
            return ("retain", ())
        if tag == RECALL_TAG_LAB:
            return ("lab", (record[8], record[9]))
        return ("quarantine", ())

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


def _hex(value, length):
    return (type(value) is str and len(value) == length
            and all(char in "0123456789abcdef" for char in value))


def _line(value):
    return json.dumps(value, separators=(",", ":"), ensure_ascii=True).encode("ascii") + b"\n"


class CalibrationCatalog:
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
            dir_fd = os.open(self.directory, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)
        return digest.hexdigest()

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
        if view is None:
            view = len(segments)
        if type(view) is not int or not 0 <= view <= len(segments):
            raise ValueError("unknown publication sequence")
        return [
            PublishedRevision(sequence, record)
            for sequence, segment in enumerate(segments[:view], 1)
            for record in self._records(segment)
            if (record.instrument, record.channel) == (instrument, channel)
        ]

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

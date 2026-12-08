"""Resource probe: run the full acceptance scenario with a real 3,000,000
record legal frame and an over-limit frame inside a 64 MiB address space.

Run directly:

    ulimit -v 65536 && python3 -B mem_probe.py

The heavy frames are compressed incrementally (the 72 MB plaintext is never
materialized); the plan itself streams and only retains candidate ids.
"""

import gzip
import os
import resource
import struct
import tempfile
import zlib
from pathlib import Path

from calibration import CalibrationCatalog, Revision

MAGIC = b"CAL1"
RECORD = struct.Struct(">QQq")
UINT64 = struct.Struct(">Q")
TV = struct.Struct(">Qq")
PLAIN_LIMIT = 72_000_000
MAX_RECORDS = 3_000_000


def vmsize_kb():
    for line in open(f"/proc/{os.getpid()}/status", encoding="ascii"):
        if line.startswith("VmSize:"):
            return int(line.split()[1])
    return -1


def frame_from_gz(gz):
    return MAGIC + struct.pack(">I", len(gz)) + gz


def small_frame(records, *, corrupt_tail=False):
    plain = b"".join(RECORD.pack(*record) for record in records)
    gz = gzip.compress(plain, compresslevel=9, mtime=0)
    if corrupt_tail:
        mutated = bytearray(gz)
        mutated[-1] ^= 0xFF
        gz = bytes(mutated)
    return frame_from_gz(gz)


def build_max_good_frame():
    """3,000,000 increasing records in the acceptance id layout.

    The first two records are the candidate points 10 and 20 with their
    fixture contents; the remaining 2,999,998 records use ids 1000 upward so
    that candidate ids 5 and 30 exist only in the small other frames.
    """
    compressor = zlib.compressobj(9, zlib.DEFLATED, 16 + zlib.MAX_WBITS)
    compressed = bytearray()
    chunk_records = 50_000
    chunk = bytearray(chunk_records * 24)
    written = 0
    for index in range(MAX_RECORDS):
        if index == 0:
            point_id, measured_at, value = 10, 600, 201
        elif index == 1:
            point_id, measured_at, value = 20, 700, 300
        else:
            point_id = 1000 + (index - 2)
            measured_at, value = 1000, 0
        RECORD.pack_into(chunk, written * 24, point_id, measured_at, value)
        written += 1
        if written == chunk_records:
            compressed.extend(compressor.compress(chunk))
            written = 0
    if written:
        compressed.extend(compressor.compress(chunk[:written * 24]))
    compressed.extend(compressor.flush())
    gz = bytes(compressed)
    assert 1 <= len(gz) <= 8_388_608, len(gz)
    return frame_from_gz(gz), len(gz)


def build_over_limit_frame():
    compressor = zlib.compressobj(9, zlib.DEFLATED, 16 + zlib.MAX_WBITS)
    compressed = bytearray()
    remaining = PLAIN_LIMIT + 24
    block_size = 1 << 20
    while remaining > 0:
        block = b"\x00" * min(block_size, remaining)
        compressed.extend(compressor.compress(block))
        remaining -= len(block)
    compressed.extend(compressor.flush())
    return frame_from_gz(bytes(compressed))


class FrameListStream:
    """Concatenated-frame blocking stream with deliberately short reads."""

    def __init__(self, frames, read_chunk=4096):
        self.frames = frames
        self.read_chunk = read_chunk
        self.frame_index = 0
        self.position = 0
        self.reads = 0

    def read(self, n):
        self.reads += 1
        while self.frame_index < len(self.frames):
            frame = self.frames[self.frame_index]
            available = len(frame) - self.position
            if available <= 0:
                self.frame_index += 1
                self.position = 0
                continue
            size = max(1, min(n, self.read_chunk, available))
            piece = bytes(frame[self.position:self.position + size])
            self.position += size
            if self.position >= len(frame):
                self.frame_index += 1
                self.position = 0
            return piece
        return b""


def requests():
    int64_min = -(1 << 63)
    int64_max = (1 << 63) - 1
    return [
        ((10, 20), 0, 10**12, 100, int64_min, int64_max),
        ((10,), 0, 10**12, 100, int64_min, int64_max),
        ((5,), 0, 10**12, 100, int64_min, int64_max),
        ((30,), 0, 10**12, 100, int64_min, int64_max),
    ]


def main():
    print(f"VmSize start: {vmsize_kb()} kB", flush=True)
    directory = Path(tempfile.mkdtemp(prefix="plan-mem-"))
    catalog = CalibrationCatalog(directory)
    view1 = catalog.publish([
        Revision("ins-1", "ch-1", "cal-a", 0, 10**12, 10),
    ])
    view2 = catalog.publish([
        Revision("ins-1", "ch-1", "cal-a", 0, 10**12, 500),
    ])
    print(f"catalog ready at {directory}; VmSize: {vmsize_kb()} kB", flush=True)

    frame1_bad = small_frame([(5, 500, 100), (10, 600, 200)], corrupt_tail=True)
    frame1_good = small_frame([(5, 500, 100), (10, 600, 200)])
    frame2, gz_len = build_max_good_frame()
    print(f"max good frame built: gzip={gz_len} bytes; VmSize: "
          f"{vmsize_kb()} kB", flush=True)
    frame3 = build_over_limit_frame()
    frame4 = small_frame([(30, 800, 400)])
    print(f"all frames built; VmSize: {vmsize_kb()} kB; "
          f"maxrss={resource.getrusage(resource.RUSAGE_SELF).ru_maxrss} kB",
          flush=True)

    # Main acceptance run: corrupted tail frame + max good + over-limit + tail.
    stream = FrameListStream([frame1_bad, frame2, frame3, frame4])
    assignments, issues = catalog.plan_rechecks(
        "ins-1", "ch-1", stream, requests(), view=view1
    )
    print("main:", assignments, issues, "reads:", stream.reads,
          f"VmSize={vmsize_kb()} kB", flush=True)
    assert assignments == (20, 10, None, 30), assignments
    assert issues == ((1, "bad_gzip"), (3, "plain_limit")), issues

    # Repair the tail: 10 conflicts across the two good frames, 5 becomes.
    stream = FrameListStream([frame1_good, frame2, frame3, frame4])
    assignments, issues = catalog.plan_rechecks(
        "ins-1", "ch-1", stream, requests(), view=view1
    )
    print("repaired:", assignments, issues, f"VmSize={vmsize_kb()} kB",
          flush=True)
    assert assignments == (20, None, 5, 30), assignments
    assert issues == ((3, "plain_limit"),), issues

    # Over-limit adjustment view re-judges the same point numbers.
    stream = FrameListStream([frame1_bad, frame2, frame3, frame4])
    assignments, issues = catalog.plan_rechecks(
        "ins-1", "ch-1", stream, requests(), view=view2
    )
    print("view2:", assignments, issues, f"VmSize={vmsize_kb()} kB", flush=True)
    assert assignments == (None, None, None, None), assignments
    assert issues == ((1, "bad_gzip"), (3, "plain_limit")), issues

    assert catalog.resolve("ins-1", "ch-1", 600, view=view1).revision.adjustment_ppm == 10
    assert catalog.resolve("ins-1", "ch-1", 600, view=view2).revision.adjustment_ppm == 500
    print(f"PROBE_OK final VmSize={vmsize_kb()} kB "
          f"maxrss={resource.getrusage(resource.RUSAGE_SELF).ru_maxrss} kB",
          flush=True)


if __name__ == "__main__":
    main()

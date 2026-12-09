"""64 MiB address-space probe for InspectionDesk planning and interlocking.

The catalog is filled to its full supported size (16 publication batches,
4096 revisions) and a desk carries the largest work order (10 jobs with 4
candidates each).  Planning and a full begin/finish cycle run inside a process
limited to 64 MiB of virtual address space, matching the field stations.

Run directly::

    ulimit -v 65536 && python3 -B desk_mem_probe.py
"""

import os
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from calibration import CalibrationCatalog, InspectionDesk, Revision

INSTRUMENTS = [f"M{i}" for i in range(8)]
CHANNELS = [f"ch{k}" for k in range(4)]
REVISIONS = 4096
BATCHES = 16


def vm_peak_kb():
    for line in open(f"/proc/{os.getpid()}/status", encoding="ascii"):
        if line.startswith("VmPeak"):
            return int(line.split()[1])
    return -1


def main():
    work = Path(tempfile.mkdtemp(prefix="desk-mem-"))
    catalog = CalibrationCatalog(work / "catalog")

    # Most revisions are narrow, non-overlapping records on throwaway channels
    # so the catalog reaches 4096 revisions across 16 batches without creating
    # ambiguity on the channels the work order actually meters.
    filler_total = REVISIONS - len(INSTRUMENTS) * len(CHANNELS)
    filler_per_batch = filler_total // BATCHES
    filler_index = 0
    for batch_index in range(BATCHES):
        batch = []
        for _ in range(filler_per_batch):
            instrument = INSTRUMENTS[filler_index % len(INSTRUMENTS)]
            channel = f"fill-{filler_index % 32}"
            start = (filler_index % 1000) * 1000
            batch.append(
                Revision(
                    instrument, channel, f"fill-{filler_index:06d}",
                    start, start + 500, (filler_index % 11) - 5,
                )
            )
            filler_index += 1
        catalog.publish(batch)

    # One final batch gives every (instrument, channel) the jobs use a single
    # unique, in-limit calibration across the whole planning horizon.
    catalog.publish([
        Revision(instrument, channel, "wide", 0, 10**9, 7)
        for instrument in INSTRUMENTS
        for channel in CHANNELS
    ])
    assert catalog.current_view() == BATCHES + 1
    segment_count = len(list(catalog.directory.glob("segment-*.jsonl")))
    assert segment_count == BATCHES + 1, segment_count

    # The largest legal work order: 10 jobs, each with 4 distinct candidates.
    jobs = []
    for job_index in range(10):
        options = [
            (
                f"S{(job_index + option_index) % 6}",
                INSTRUMENTS[(job_index + option_index) % len(INSTRUMENTS)],
                CHANNELS[option_index % len(CHANNELS)],
                100 + job_index * 5 + option_index,
                50,
            )
            for option_index in range(4)
        ]
        jobs.append((f"J{job_index}", 10, options))

    desk = InspectionDesk(catalog, work / "desk", jobs)
    view, choices = desk.plan(0)
    assert view == catalog.current_view()
    assert len(choices) == 10
    print("plan choices:", choices, flush=True)

    # Exercise the power-on interlock and completion on the first scheduled job.
    first_choice = next(choice for choice in choices if choice is not None)
    first_job = next(
        job_index for job_index, choice in enumerate(choices)
        if choice is not None
    )
    job_name = f"J{first_job}"
    start = 100 + first_job * 5 + first_choice
    status, issued_view = desk.begin(job_name, first_choice, start)
    assert (status, issued_view) == ("started", view), (status, issued_view)
    # Replay is idempotent and does not reserve anything a second time.
    assert desk.begin(job_name, first_choice, start) == ("started", view)
    assert desk.finish(job_name) is None
    assert desk.finish(job_name) is None

    # Reopening reuses the catalog-global registry and keeps the history.
    reopened = InspectionDesk(catalog, work / "desk", jobs)
    assert reopened.begin(job_name, first_choice, start) == ("started", view)
    reopened_view, reopened_choices = reopened.plan(0)
    assert reopened_view == view
    assert reopened_choices[first_job] is None  # already powered on

    peak = vm_peak_kb()
    print(f"VmPeak={peak} kB (limit 65536 kB)", flush=True)
    assert peak < 65536, peak
    print("PROBE_OK", flush=True)


if __name__ == "__main__":
    main()

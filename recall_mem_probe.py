"""64 MiB address-space / 56 MiB volume probe for RecallReview at full scale.

The catalog reaches the supported envelope: 16 publication batches and just
under 600,000 calibration records spread over 64 instrument/channel pairs
with <= 32-ASCII-character names and signed-32-bit times/adjustments.  The
report carries the maximum 120,000 lots, each with the issued evidence and
four backups (1,200,000 measurement points total), fed as a true one-pass
generator; point payloads are spooled to per-pair files so the assess
process stays inside its address-space budget.

The driver splits catalog construction and assessment into two child
processes (both inherit the caller's ``ulimit -v``), matching the field
deployment where a prebuilt catalog is reviewed by a fresh process::

    ulimit -v 65536 && python3 -B -I recall_mem_probe.py

The gated unittest ``MemoryLimitProbeTest`` supplies the 64 MiB limit.
"""

import json
import os
import resource
import subprocess
import sys
import tempfile
import time
from pathlib import Path

PROJECT = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT))

PAIR_COUNT = 64
BATCHES = 16
WIDE_RECORDS = PAIR_COUNT          # one stable wide calibration per pair
FILLER_PER_BATCH = 39_995          # 15 filler batches -> 599,925 records
FILLER_TOTAL = FILLER_PER_BATCH * (BATCHES - 1)
TOTAL_RECORDS = WIDE_RECORDS + FILLER_TOTAL   # 599,989 <= 600,000
LOT_COUNT = 120_000
EVIDENCES_PER_LOT = 5
QUERY_AT = 2_000_000_000           # inside the wide window, past all filler
VM_LIMIT_KB = 65_536
REVIEW_DIR_LIMIT_BYTES = 20 * 1024 * 1024


def vm_peak_kb():
    for line in open(f"/proc/{os.getpid()}/status", encoding="ascii"):
        if line.startswith("VmPeak:"):
            return int(line.split()[1])
    return -1


def build_catalog(work):
    from calibration import CalibrationCatalog, Revision

    catalog = CalibrationCatalog(work / "catalog")
    # Batch 1: one unique, stable, in-range correction per pair across the
    # whole query horizon.  Pair k is instrument M{k:02d} on channel "ch".
    wide_batch = [
        Revision(f"M{k:02d}", "ch", "wide", 0, 2_100_000_000, 7)
        for k in range(PAIR_COUNT)
    ]
    first_view = catalog.publish(wide_batch)

    # Batches 2..16: dense filler with globally unique calibration names and
    # short low-time intervals that never reach QUERY_AT.  They still have to
    # be streamed, digest-verified, and replayed by the assessment.
    index = 0
    for _batch in range(BATCHES - 1):
        batch = []
        for _ in range(FILLER_PER_BATCH):
            k = index % PAIR_COUNT
            base = (index % 100_000) * 10_000
            ppm = (index % 2000) - 1000
            batch.append(Revision(
                f"M{k:02d}", "ch", f"f{index:08d}",
                base, base + 500, ppm,
            ))
            index += 1
        catalog.publish(batch)
    through_view = catalog.current_view()
    assert through_view == BATCHES, through_view
    assert index == FILLER_TOTAL
    meta = {
        "issued": first_view,
        "through": through_view,
        "records": TOTAL_RECORDS,
        "lots": LOT_COUNT,
    }
    (work / "meta.json").write_text(json.dumps(meta))
    print(
        f"BUILD_OK views={through_view} records={TOTAL_RECORDS} "
        f"VmPeak={vm_peak_kb()} kB maxrss="
        f"{resource.getrusage(resource.RUSAGE_SELF).ru_maxrss} kB",
        flush=True,
    )


def lot_stream():
    """One-pass generator of 120,000 lots x 5 evidences x 2 points."""
    for i in range(LOT_COUNT):
        lot_id = i + 1  # strictly increasing positive, well under 1e9
        evidences = []
        for e in range(EVIDENCES_PER_LOT):
            k0 = (i + e) % PAIR_COUNT
            k1 = (k0 + 1 + e) % PAIR_COUNT  # always a different instrument
            evidences.append([
                (f"M{k0:02d}", "ch", QUERY_AT),
                (f"M{k1:02d}", "ch", QUERY_AT),
            ])
        yield (lot_id, evidences)


def run_assess(work):
    from calibration import CalibrationCatalog, RecallReview

    meta = json.loads((work / "meta.json").read_text())
    started = time.time()
    catalog = CalibrationCatalog(work / "catalog")
    review_dir = work / "review"
    review = RecallReview(catalog, review_dir)
    stages = []

    def checkpoint(stage):
        stages.append(stage)

    result = review.assess(
        lot_stream(), issued=meta["issued"], through=meta["through"],
        checkpoint=checkpoint,
    )
    assert result is None
    assert stages == ["captured", "visible"], stages
    print(
        f"ASSESS_DONE in {time.time() - started:.1f}s "
        f"VmPeak={vm_peak_kb()} kB maxrss="
        f"{resource.getrusage(resource.RUSAGE_SELF).ru_maxrss} kB",
        flush=True,
    )

    # Every point sits on the stable wide calibration with the same unique
    # ppm at every view, so every evidence is valid and every lot is retain.
    for lot_id in (1, 2, 60_000, 119_999, 120_000):
        impact = review.impact(lot_id)
        action = review.action(lot_id)
        assert impact == (None,) * EVIDENCES_PER_LOT, (lot_id, impact)
        assert action == ("retain", ()), (lot_id, action)

    # Full table scan through the binary-search query path.
    for lot_id in range(1, LOT_COUNT + 1):
        assert review.impact(lot_id) == (None,) * EVIDENCES_PER_LOT, lot_id
        assert review.action(lot_id) == ("retain", ()), lot_id
    assert review.impact(LOT_COUNT + 1) is None
    assert review.action(LOT_COUNT + 1) is None
    review.close()
    print("FULL_SCAN_OK 120000 lots", flush=True)

    # Persistent footprint of the new report files on the working volume;
    # query spools must have been reclaimed.
    leftover_spools = list(review_dir.glob(".recall-q-*.bin"))
    assert not leftover_spools, leftover_spools[:3]
    review_bytes = sum(
        p.stat().st_size for p in review_dir.rglob("*") if p.is_file()
    )
    print(f"REVIEW_BYTES={review_bytes} ({review_bytes // 1024} KiB)", flush=True)
    assert review_bytes < REVIEW_DIR_LIMIT_BYTES, review_bytes

    # Reopen from disk with no reliance on in-process state.
    reopened = RecallReview(CalibrationCatalog(work / "catalog"), review_dir)
    assert reopened.impact(120_000) == (None,) * EVIDENCES_PER_LOT
    assert reopened.action(120_000) == ("retain", ())
    reopened.close()

    peak = vm_peak_kb()
    print(f"ASSESS_VMPEAK={peak} kB (limit {VM_LIMIT_KB} kB)", flush=True)
    assert peak < VM_LIMIT_KB, peak
    print("ASSESS_OK", flush=True)


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "driver"
    work_arg = sys.argv[2] if len(sys.argv) > 2 else None
    if mode == "build":
        build_catalog(Path(work_arg))
        return
    if mode == "assess":
        run_assess(Path(work_arg))
        return

    work = Path(tempfile.mkdtemp(prefix="recall-mem-"))
    print(f"driver work={work} driver VmPeak={vm_peak_kb()} kB", flush=True)
    probe = Path(__file__).resolve()
    for mode_name in ("build", "assess"):
        print(f"=== child {mode_name} ===", flush=True)
        child = subprocess.run(
            [sys.executable, "-B", "-I", str(probe), mode_name, str(work)],
            timeout=600,
        )
        if child.returncode != 0:
            raise SystemExit(f"probe child {mode_name} failed: {child.returncode}")
    print("PROBE_OK", flush=True)


if __name__ == "__main__":
    main()

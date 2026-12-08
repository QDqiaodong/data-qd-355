# Calibration revision catalog

A calibration lab publishes instrument and channel records for use by measurement reviewers. Reviewers can ask which record covered a measurement time using only the revisions that had been published at a particular audit checkpoint. For example, a lab can correct the end of a calibration interval after discovery of drift. A reviewer can still reconstruct the earlier decision by supplying its original publication sequence.

`CalibrationCatalog.publish()` commits a nonempty batch and returns its sequence. A calibration identity is `(instrument, channel, calibration)`. A later revision of that identity replaces its entire interval and adjustment. An adjustment of `None` withdraws the identity. Time is a nonnegative integer in a consistent caller-selected unit and intervals include `start` and exclude `stop`. `current_view()` returns the latest committed sequence. `resolve()` at that sequence or an older one returns the unique matching published revision, returns `None` for an uncovered time, or raises `AmbiguousCalibration` if multiple identities cover that time. `history()` returns the committed revisions for a channel up to the supplied sequence.

Each publication writes a sorted immutable segment before replacing the manifest. A read uses one manifest and verifies the count, digest, and sort order of every segment included in its view. Writers coordinate through a POSIX file lock. The catalog keeps every referenced segment. An interrupted publish can leave an unreferenced segment, which a reader ignores. The tests cover local process exit and restart. Filesystem and device failures outside that boundary are outside the tested durability contract.

## Retirement with `compact`

`CalibrationCatalog.compact(keep_from, *, checkpoint=None)` raises the readable lower bound to `keep_from` (an integer between the current bound, initially `0`, and `current_view()`, inclusive; anything else raises `ValueError`). Retirement does not publish a segment, so publication sequences never change.

After a successful call, explicit `history(..., view=v)` and `resolve(..., view=v)` calls with `v < keep_from` raise `ExpiredView` (a `ValueError` subclass). Views at or above the bound keep their original resolve results, ambiguity, and `PublishedRevision.sequence` values; reads of damaged retained data still raise `CorruptCatalog`. For a surviving view `v`, `history` returns, for every calibration identity, its last revision at or before the bound (withdrawals included, carrying the original sequence), followed by every revision after the bound through `v`, sorted by original sequence and identity.

The fold is written to a digest-verified snapshot and the bound is committed in `compact-state.json` before old segment files are deleted. `checkpoint("before_retire")` runs while every old view is still readable; `checkpoint("after_retire")` runs after the new bound is durable and at least one retired segment's blocks have been freed, with the remaining reclamation still to finish. A process killed at either point leaves a recoverable state: reopening preserves the corresponding bound, and calling `compact(keep_from)` again (including the same bound) finishes the reclamation. Compaction uses a separate `compact.lock`; queries, `approve`, and `publish` keep working while a checkpoint callback is parked, and concurrent publishes are appended with stable sequences. All compaction files and temporary files live in the catalog directory on the same volume.

## Batch approval with `approve`

`approve(instrument, windows, *, audit_view)` returns `(status, checked_view, proof)`. `windows` is a list or tuple of 1–32 `(channel, start, stop)` windows using the same name, nonnegative-integer, and half-open interval rules as `Revision`; invalid input or an `audit_view` outside `[0, current_view()]` raises `ValueError`. `checked_view` is the latest published view used by the judgment.

If `audit_view` is below the durable lower bound, the result is `("expired", checked_view, ())`. Otherwise the audit view is scanned first and the latest view second, window by window in input order and time ascending; the first time piece with no covering effective revision yields `uncovered`, and the first with multiple covers yields `ambiguous`. When both views are complete and unique, every time piece must be covered by the very same `PublishedRevision` in both views; otherwise the status is `changed`. On `approved`, `proof` is a tuple in window order, each entry a tuple of maximal continuous witness fragments `(start, stop, PublishedRevision)`; every rejection returns `proof == ()`. Catalog corruption propagates as `CorruptCatalog`.

## Run

Python 3.11 standard library on a local POSIX filesystem. All fixtures are synthetic and all writes in the demo and tests use temporary directories.

```sh
python3 -B -m unittest -v
python3 -B demo.py
```

The demo observes `adjustment_ppm=-120` for a historical measurement at time 155, `adjustment_ppm=-95` at time 120 after correction, and `calibration=None` for a current review of the measurement at time 155.

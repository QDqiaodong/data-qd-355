# Calibration revision catalog

A calibration lab publishes instrument and channel records for use by measurement reviewers. Reviewers can ask which record covered a measurement time using only the revisions that had been published at a particular audit checkpoint. For example, a lab can correct the end of a calibration interval after discovery of drift. A reviewer can still reconstruct the earlier decision by supplying its original publication sequence.

`CalibrationCatalog.publish()` commits a nonempty batch and returns its sequence. A calibration identity is `(instrument, channel, calibration)`. A later revision of that identity replaces its entire interval and adjustment. An adjustment of `None` withdraws the identity. Time is a nonnegative integer in a consistent caller-selected unit and intervals include `start` and exclude `stop`. `current_view()` returns the latest committed sequence. `resolve()` at that sequence or an older one returns the unique matching published revision, returns `None` for an uncovered time, or raises `AmbiguousCalibration` if multiple identities cover that time. `history()` returns the committed revisions for a channel up to the supplied sequence.

Each publication writes a sorted immutable segment before replacing the manifest. A read uses one manifest and verifies the count, digest, and sort order of every segment included in its view. Writers coordinate through a POSIX file lock. The catalog keeps every referenced segment. An interrupted publish can leave an unreferenced segment, which a reader ignores. The tests cover local process exit and restart. Filesystem and device failures outside that boundary are outside the tested durability contract.

## Run

Python 3.11 standard library on a local POSIX filesystem. All fixtures are synthetic and all writes in the demo and tests use temporary directories.

```sh
python3 -B -m unittest -v
python3 -B demo.py
```

The demo observes `adjustment_ppm=-120` for a historical measurement at time 155, `adjustment_ppm=-95` at time 120 after correction, and `calibration=None` for a current review of the measurement at time 155.

---
title: Correct horizontal orientation
---

# Correct horizontal orientation

Use `waveform.correct_horizontal_orientation` to correct two SAC channels in
event, continuous, or other waveform directories. Specify the raw channel
codes recorded in the waveform and in the StationXML.

```python
from seispy.waveform import correct_horizontal_orientation

summary = correct_horizontal_orientation(
    "data/waveforms",
    "stations.xml",
    components=("HH1", "HH2"),
    output_dir="data/oriented",
)
```

For nominal north/east sensor axes, pass `components=("HHN", "HHE")`. The
rotation uses the actual azimuths from the inventory and writes geographic
N/E. The two input axes can be nonorthogonal. Each needs a unique metadata
epoch spanning the trace. The default `max_abs_dip=1.0` accepts a Dip within
1 degree of horizontal, including the boundary. You can explicitly pass
`max_abs_dip=5.0`. A pair that exceeds the limit is rejected and logged at
warning level with the input paths, dip values, and threshold.

The solve remains a two-dimensional approximation using azimuths. Dip is
used for validation and increasing the threshold does not correct vertical
leakage. Apply the rotation to waveforms with consistent physical units and
calibration.

The function recursively scans files matching the optional basename glob
`pattern` (default `*.sac`). Both selected channels must match. It uses SAC
headers to select channels and pair traces within the same parent directory,
network, station, and location. The two SAC sample rates must match. Start
times may differ by at most 0.01% of a sampling interval (4 microseconds at
25 Hz). Inventory sample rates may differ. A pair within the start-time
tolerance may also differ by one trailing sample. N/E outputs use the shorter
length, and the omitted sample is logged at INFO level. A difference of two
or more samples is reported as unpaired.
Segments must pair uniquely. The rotation rejects overlapping segments within
one axis and does not crop inputs to shared windows. Both rotated outputs use
the first output axis's input start time. The vertical component does not
participate.

Outputs use the shared input prefix. Supply `output_prefix` when the raw
channel prefixes differ. A unique dot-delimited input channel token in the
basename is replaced by the output code. Otherwise the output code is
appended to the stem. If an output code matches its input code, the function
keeps that basename.

## Preview pair eligibility

Set `preflight=True` to check pairing and Inventory coverage, dip limits, and
whether the azimuths define a usable horizontal basis. The preflight reads
only SAC headers and Inventory and writes no files. It does not check sample
values or destination conflicts.

The summary's `ready_pairs` counts pairs that passed preflight, and
`preflight_tail_adjustment_pairs` counts eligible pairs that would omit one
trailing sample. During an actual rotation, `tail_adjusted_pairs` counts only
pairs successfully written with one trailing sample omitted.

## Output and original files

- With an independent `output_dir`, outputs mirror the relative source
  directories and the raw input files keep their original paths.
- With `output_dir=None`, the function writes beside the sources. When an
  output would use an original input's path, the original is preserved as
  `<filename>.orig`.
- Existing unrelated output files and existing backups for a same-name
  replacement are reported as conflicts.
- The function updates the output channel, `kcmpnm`, `cmpaz`, and `cmpinc`.
  It uses `kuser1=SPORI` to recognize already corrected SAC files.
- A paired, equal-length input already named for its N/E output channels
  needs no correction when Inventory gives exact azimuths of 0° and 90°
  and both dips are 0°. In place, both originals are left untouched.
  With a separate output directory, both files are copied byte for byte.
  The summary counts these pairs in `no_correction_pairs`, including in
  preflight, and excludes them from `rotated_pairs`. Pairs that need a
  channel rename or trailing-sample adjustment still use the rotation path.

Both output files are staged and verified before publication. If an ordinary
publication error occurs, the function removes outputs published by that attempt
and tries to restore the original paths. An interrupted same-name replacement
may leave original backups beside missing or incomplete outputs. Run one writer
per source or destination tree and inspect the reported paths before retrying.
The returned summary and console show up to five diagnostic samples.
Pairing issues distinguish a missing axis, sampling-rate or sample-count
mismatches, start-time offsets beyond tolerance, ambiguous candidates, and
overlaps within one axis. For incompatible grids, the diagnostics list candidates
that overlap in time, or the closest start if there is no overlap. Each
comparison shows both paths, rates, sample counts, and the signed start-time
offset (candidate minus source). For equal rates it also shows the residual
after removing the nearest whole-sample offset.

## API

::: seispy.waveform.horizontal_orientation.correct_horizontal_orientation

::: seispy.waveform.horizontal_orientation.HorizontalOrientationSummary

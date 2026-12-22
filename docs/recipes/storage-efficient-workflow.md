---
title: Storage-efficient waveform processing
description: Recommended low-storage workflow for multi-network event waveform datasets.
---

# Storage-efficient waveform processing

For multi-network, large event-waveform datasets, SeisPy recommends keeping the
actual waveform data only once and building the organization and selection
stages as file-level symbolic-link datasets. Scientific processing then reads
those links and writes independent actual waveform files.

```text
Multiple waveform datasets
    ↓
consolidate_directories(mode="symlink")
    ↓
select_event_waveforms(mode="symlink")
    ↓
decimate_waveforms() / trim_event_waveforms()
    ↓
Scientific analysis / tomography
```

This is the default recommended event-waveform processing workflow. It applies
to multi-source event data; it does not replace specialized workflows whose
inputs are continuous data, MiniSEED, or extracted response files.

## Recommended directory layout

```text
data/
├── net1/
│   └── events_deconvolved/        # original real waveforms
├── net2/
│   └── events_deconvolved/        # original real waveforms
├── net3/
│   └── events_deconvolved/        # original real waveforms
├── events/                         # consolidated file-level links
├── events_selected/                # selected file-level links
├── events_decimated/               # actual decimated waveforms
└── events_trimmed/                 # actual trimmed waveforms
```

- `events/` merges the network roots by relative path. It contains only
  file-level symlinks to the final original real files.
- `events_selected/` applies the event-waveform scientific filters. Its links
  also point directly to the final original files, not through `events/`.
- `events_decimated/` and `events_trimmed/` contain independent actual SAC
  files produced by scientific processing.

## Recommended workflow

Use explicit `mode="symlink"` in documented examples so the storage intent
is clear. `consolidate_directories` and `select_event_waveforms` both default
to this mode.

### 1. Consolidate network directories

```python
from pathlib import Path

from seispy import archive

archive.consolidate_directories(
    src_dirs=Path("data").glob("*/events_deconvolved"),
    output_dir="data/events",
    pattern="*.sac",
    mode="symlink",
)
```

This is generic relative-path organization: no waveform content is copied or
parsed, and source roots keep their own storage.

### 2. Select event waveforms

```python
from seispy import event, waveform

summary = event.select_event_waveforms(
    src="data/events",
    output_dir="data/events_selected",
    pattern="*.sac",
    distance_deg=(30, 90),
    depth_km=(0, 700),
    trace_filter=waveform.TraceFilter(min_duration_seconds=90 * 60),
    mode="symlink",
    max_workers=8,
)
```

Only files passing the existing time, distance, depth, and quality criteria
are selected. `events_selected/` contains file-level links that resolve
directly to the final original waveforms.

### 3. Run scientific processing

Choose the scientific order required by the analysis. The two processing
functions always produce independent actual files; neither has a symlink output
mode.

```python
decimated = waveform.decimate_waveforms(
    src_dir="data/events_selected",
    factors=4,
    backend="scipy",
    pattern="*.sac",
    output_dir="data/events_decimated",
    max_workers=2,
)

trimmed = event.trim_event_waveforms(
    src="data/events_selected",
    output_dir="data/events_trimmed",
    time_window=(0, 90 * 60),
    reference="origin",
    pattern="*.sac",
    max_workers=5,
)
```

The two calls above are independent branches. For a sequential scientific
order, pass the first actual-result directory as the next input:

```python
# Decimate first, then trim using the same origin-relative window.
event.trim_event_waveforms(
    src="data/events_decimated",
    output_dir="data/events_decimated_trimmed",
    time_window=(0, 90 * 60),
    reference="origin",
    pattern="*.sac",
    max_workers=5,
)

# Or trim first, then decimate.
waveform.decimate_waveforms(
    src_dir="data/events_trimmed",
    factors=4,
    backend="scipy",
    pattern="*.sac",
    output_dir="data/events_trimmed_decimated",
    max_workers=2,
)
```

All arguments above use the public signatures of the four functions. The same
workflow can be started with explicit `mode="copy"` at both organization
stages as a storage-form control; scientific parameters and results for the
same processing order should then match.

## Scientific processing order

Decimate and trim are different operations, and their order is a scientific
decision:

- **Trim first** can reduce the amount of data passed to later processing, but
  the SAC decimation FIR filter needs samples near record edges. Check that
  the retained window preserves valid edge behavior for the chosen filter and
  downstream analysis.
- **Decimate first** can be appropriate when all datasets should have a common
  sampling rate and the anti-alias filtering context is more important than
  minimizing intermediate samples.
- The two orders are not required or claimed to produce numerically identical
  waveforms. Anti-alias filtering, sample alignment, and trimming boundaries
  can differ by design.
- Within one processing order, changing only the storage form
  (`copy` versus `symlink`) must not change the scientific result.

## Complete runnable example

Save this script and adjust the data paths. The `__main__` guard is needed
because `decimate_waveforms` uses worker processes on some platforms.

```python
from pathlib import Path

from seispy import archive, event, waveform


def main():
    data = Path("data")

    archive.consolidate_directories(
        src_dirs=data.glob("*/events_deconvolved"),
        output_dir=data / "events",
        pattern="*.sac",
        mode="symlink",
    )

    selected = event.select_event_waveforms(
        src=data / "events",
        output_dir=data / "events_selected",
        pattern="*.sac",
        distance_deg=(30, 90),
        depth_km=(0, 700),
        trace_filter=waveform.TraceFilter(min_duration_seconds=90 * 60),
        mode="symlink",
        max_workers=8,
    )
    if selected.has_issues:
        raise RuntimeError("Inspect the selection report before processing")

    waveform.decimate_waveforms(
        src_dir=data / "events_selected",
        factors=4,
        backend="scipy",
        pattern="*.sac",
        output_dir=data / "events_decimated",
        max_workers=2,
    )

    event.trim_event_waveforms(
        src=data / "events_selected",
        output_dir=data / "events_trimmed",
        time_window=(0, 90 * 60),
        reference="origin",
        pattern="*.sac",
        max_workers=5,
    )


if __name__ == "__main__":
    main()
```

For a scientific sequence, replace the last stage source with
`data / "events_decimated"` (trim after decimate) or use
`data / "events_trimmed"` as `src_dir` for `decimate_waveforms`.

## Data safety

Symbolic links are **not** independent data copies.

- Editing a waveform through a link — for example in-place SAC header edits,
  amplitude changes, instrument-response removal, or component rotation — can
  modify the original source file. Use `mode="copy"` for inputs that will be
  modified in place, or use a downstream function that writes only a new
  independent output tree.
- Deleting a link removes only the link. It does not delete the original
  waveform.
- The selected and consolidated links point directly to the final real files.
  Deleting the intermediate `events/` directory does not invalidate them while
  the originals remain. They are not dynamic pointers to `events/`: if
  `events/` is later re-pointed, existing selected links do not follow it.
- Deleting or moving the final real file breaks the related links. Absolute
  links also break when a data tree or its mount point moves.
- Decimated and trimmed outputs are independent actual files. They remain
  readable after deleting intermediate link directories and after removing the
  original source in an independent copy.
- Use `mode="copy"` for independent delivery, cross-machine transfer, an
  archive that must be self-contained, or any in-place editing workflow.
- A link dataset and an actual-result dataset must not be mixed in one output
  directory without accounting for old files. Different filter definitions
  should use separate `events_selected` directories; selection rejects stale
  leftover waveform files instead of deleting them.
- Decimation overwrites existing matched outputs on each run, while trimming
  rejects an existing output unless `overwrite=True`. Neither function removes
  files outside the current input/pattern set. Use a fresh output directory
  when changing factors, time windows, or input patterns so old results cannot
  be mistaken for the current result.

## Reports and measurements

The organization stages use the shared `BatchRun` report/log lifecycle:

```text
<output>/logs/consolidate-directories-<run_id>.log
<output>/logs/reports/consolidate-directories-<run_id>.json
<output>/logs/select-events-<run_id>.log
<output>/logs/reports/select-events-<run_id>.json
```

`decimate_waveforms` also uses `BatchRun`. `trim_event_waveforms` retains
its compact summary and optional `errors_csv`. Use the returned summaries to
check `files_copied`, `symlinks_created`, `copied_bytes`, `selected_files`,
`failed`, and the scientific fields before continuing.

The symlink organization stages copy no waveform payload: their summaries count
links and file organization, not bytes equal to the linked waveform sizes.
`select_event_waveforms.mode="symlink"` reports zero `copied_bytes`.
Decimation and trimming report their own actual output files and failures.

## Compatibility and update notes

- `select_event_waveforms` defaults to `mode="symlink"`; earlier versions
  copied files. Pass `mode="copy"` for the old independent-copy behavior.
  Its former boolean `overwrite` argument has been removed; use
  `on_conflict="overwrite"`.
- `trim_event_waveforms` now accepts ordinary files and file-level symbolic
  link inputs (previously it rejected symlinked inputs). Its scientific window,
  coverage, reference, header, and output-layout rules are unchanged.
- `decimate_waveforms` and `trim_event_waveforms` now report
  `regular_input_files`, `symlink_input_files`, and `broken_symlinks` in
  addition to their existing counts. Decimation also rejects output symlink
  ancestors that escape the output root instead of writing through them.
- The symlink input support adds no copy step between stages and does not
  change any scientific parameter or algorithm.

## Related interfaces

- [Consolidate directories](consolidate-directories.md)
- [Select existing event waveforms](select-events.md)
- [Reduce the waveform sampling rate](decimate.md)
- [Trim existing event windows](trim-events.md)
- [Batch reports and logs](batch-reports.md)

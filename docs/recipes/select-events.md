---
title: Select existing event waveforms
description: Filter SAC event files and materialize them as direct symlinks or copied files.
---

# Select existing event waveforms

Use `event.select_event_waveforms` to filter single-trace SAC files from an
existing event archive, such as `events_deconvolved`, into a separate output
directory. Samples and SAC headers are read but never rewritten. The default
`mode="symlink"` creates one direct file-level symbolic link per selected
waveform; `mode="copy"` creates independent byte copies.

!!! warning "Default output mode changed"
    Earlier versions always copied waveforms. This version defaults to
    `mode="symlink"`, so an output file is a link to the source waveform.
    Existing callers that need independent files or that modify outputs in
    place must pass `mode="copy"`. The boolean `overwrite` argument has been
    removed; use `on_conflict="overwrite"` instead.

See [Storage-efficient waveform processing](storage-efficient-workflow.md)
for the recommended end-to-end organization, selection, decimation, and
trimming workflow.

## Example

```python
from seispy import event, waveform

summary = event.select_event_waveforms(
    src="data/events_deconvolved",
    output_dir="data/events_selected",
    pattern="*.BHZ.*.sac",
    starttime="2024-01-01",
    endtime="2025-01-01",
    distance_deg=(30, 90),
    depth_km=(0, 70),  # Inclusive source-depth range in kilometres (SAC evdp).
    trace_filter=waveform.TraceFilter(min_duration_seconds=90 * 60),
    mode="symlink",  # default; use "copy" for independent files.
    max_workers=8,
    errors_csv="data/selection_errors.csv",
)
```

`src` also accepts a list of event directories and/or SAC file paths. Directories
are searched recursively; `pattern` is a basename glob applied to explicit files
as well. Inputs follow the existing event layout, with files directly under
their event directory. Output paths preserve
`<event-directory>/<visible-filename>`; the source root name is not included.
Duplicate logical input paths are processed once. Multiple different sources
that map to the same destination follow the conflict policy described below.

## Input files and symbolic links

Ordinary files and file-level symbolic links have identical selection
semantics. The link's visible name and its event directory determine
`pattern` matching and the output path; resolving the link never changes the
event identity or filename.

- A file-level link may point outside the input root and may traverse several
  link levels. Only its final regular-file target is used for output links and
  copies.
- Broken and circular source links are explicit failures
  (`broken_source_symlink`), not valid waveform files.
- Directory-level symbolic links inside an input tree are not traversed. A
  directory link supplied directly as a source root is followed as that root.
- Sockets, FIFOs, devices, and other special files are ignored.
- Regular input and symlink input with the same visible name and headers
  produce the same selection result.

## Scientific selection rules

Time limits refer to the precise UTC event origin (SAC reference time plus
`o`), not the trace start. The start is inclusive and the end is exclusive.
Distance bounds are inclusive and may have one open end, such as
`(30, None)`. Use either `distance_deg=(30, 90)` for SAC `gcarc`, or
`distance_km=(3000, 10000)` for SAC `dist`. They cannot be combined. No
distance conversion or coordinate calculation is performed. Missing or invalid
required headers count as failures; unused headers are not required.

`trace_filter=None` disables quality filtering. Pass a `waveform.TraceFilter`
for duration, sample-count, and sample-quality checks; its duration convention
is `npts / sampling_rate`. Selection does not trim or merge waveforms.
`depth_km=None` disables source-depth filtering. Set `depth_km=(0, 70)` for
shallow events or `(300, None)` for events at least 300 km deep. Bounds are
inclusive, finite, and non-negative. The SAC `evdp` header is interpreted in
kilometres without conversion. When depth filtering is enabled, missing,
undefined, non-finite, or negative `evdp` counts as a failure.

Rejections are counted once, in time, distance, depth, quality order. These
filter rules are unchanged by symlink support or the newer file-output modes.

## Output modes

| Input file | `mode` | Output |
| --- | --- | --- |
| Ordinary file | `"symlink"` | File-level link to the source path |
| File symlink (including a chain) | `"symlink"` | File-level link directly to the final real target |
| Ordinary file | `"copy"` | Independent regular file copied with metadata |
| File symlink | `"copy"` | Independent copy of the real target content |

Output event directories are always real directories. In symlink mode only
individual files are links. The link target is a normalized absolute path;
multi-level input links resolve to one final target, so no unnecessary chain
is created. Symlink creation failures are reported as `symlink_failed` and are
never silently changed into copying.

Copy mode uses `shutil.copy2()` through a temporary file beside the
destination and commits it atomically. The result is an independent ordinary
file with metadata preserved where the platform permits. A failed copy leaves
no partial destination. Copying never follows an existing destination symlink
for writing: overwrite replaces the link itself.

## Conflicts, repeated runs, and completeness

`on_conflict` controls destinations that cannot simply be used:

| Policy | Existing destination | Multiple selected sources for one destination |
| --- | --- | --- |
| `"error"` (default) | Raises `ValueError` before any write | Raises before any write |
| `"skip"` | Preserves the existing file or link | Keeps the first source in input order |
| `"overwrite"` | Replaces the destination file or link itself | Keeps the last source in input order |

The default `error` decision is made during preflight: conflicting paths and
reasons are reported and no selected output is written. `skip` records
conflicts in `conflicts` and under `skipped_by_reason["conflict"]`.
`overwrite` replaces a link without changing the file the link points to and
never removes a directory. File-versus-directory conflicts always raise.

Re-running the same selection is idempotent:

- A destination link that already resolves to the same canonical source file
  is unchanged. A relative existing link to that file is also accepted.
- In copy mode an existing regular file is compared byte for byte only when a
  destination already exists. Equal content is unchanged and is not copied
  again; different content is a conflict.
- New relative paths can be added when new input data are introduced. Existing
  unrelated files are never deleted or rewritten.
- The former boolean `overwrite` argument has been removed. Use
  `on_conflict="overwrite"` for the same behavior.

The complete expected destination set is built before writing. Existing
`output_dir` is inspected for waveform files that are not part of the current
selection (for example after narrowing a distance or depth filter). Those
leftover files make the run raise `ValueError` with a request to choose a new
output directory. Logs, reports, and the configured `errors_csv` are known
management files and are not leftovers. Files are never deleted automatically:
`on_conflict="overwrite"` does not clear or synchronize the directory. Use a
separate output directory for each filter definition.

## Parallel execution

Selection and output use bounded `ThreadPoolExecutor` work, not processes.
`max_workers=None` follows the project default `min(5, cpu_count or 1)`;
`max_workers=1` is serial. At most `2 * max_workers` futures are pending.
Selection reads each candidate once, the scientific result is fixed before any
write, and every destination has one write task. Conflict priority and the
final file set are deterministic for both serial and parallel execution.

## Reports, logs, and counters

The existing scientific counters are retained: `total`, `succeeded`, `skipped`,
`failed`, `skipped_by_reason`, `issue_samples`, `output_dir`, and
`errors_csv`. The summary now also reports `mode`, `on_conflict`,
`regular_input_files`, `symlink_input_files`, `broken_symlinks`,
`selected_files`, `selected_events`, `symlinks_created`, `files_copied`,
`copied_bytes`, `unchanged`, `conflicts`, `error_counts`, and phase timings
`scan_seconds`, `selection_seconds`, and `materialization_seconds`.

`total == succeeded + skipped + failed` counts candidate input files.
`selected_files` and `selected_events` describe files and event directories
that passed the scientific filters before conflict resolution. A file that
passes selection but fails its output operation is `failed`, not
`succeeded`. In symlink mode `copied_bytes` is zero; a link is not treated as
a copied data payload.

Run artifacts use the shared batch layout below the output root:

```text
<output>/logs/select-events-<run_id>.log
<output>/logs/reports/select-events-<run_id>.json
```

`save_report=True` (default) and `save_log=True` (default) control these
artifacts; `save_report=None` retains the report only when the run has issues.
`errors_csv` still lists every failure in `source,error` columns, independent
of the `max_error_samples` summary sample cap. `error_counts` counts every
failure by reason code. See [Batch reports and logs](batch-reports.md).

## Data safety

!!! warning "Symbolic links are not independent data copies"
    Editing file content through an output link can modify the original
    waveform. Pass `mode="copy"` for operations that rewrite data in place:
    SAC header editing, amplitude changes, instrument-response removal,
    component rotation, or any other write through a selected path.

- Deleting a selected symlink removes only the link, not the source waveform.
- When a selection link is created directly to the original real file, deleting
  the intermediate consolidated directory does not invalidate it, as long as
  the original file remains.
- Moving or deleting the final real file breaks the related links. Absolute
  links also break if the data tree is moved or its disk mount changes.
- A symlink dataset is suitable for local scientific analysis but is not a
  portable, independent archive. Use `mode="copy"` for transfer or archival.
- Input and output trees must not overlap, including through symlinks. Output
  symlink ancestors are rejected, structural directory conflicts raise, and
  source files are never modified, moved, or removed by selection itself.

## Combine with consolidate_directories

`archive.consolidate_directories` is the generic relative-path merger; this
function is the event-specific scientific filter. They share file-operation
primitives but can be used independently.

```python
from pathlib import Path

from seispy import archive, event, waveform

archive.consolidate_directories(
    src_dirs=Path("data").glob("*/events_deconvolved"),
    output_dir="data/events",
    pattern="*.sac",
    mode="symlink",
)

summary = event.select_event_waveforms(
    src="data/events",
    output_dir="data/events_selected_tpwt",
    pattern="*.BHZ.*.sac",
    starttime="2024-01-01",
    endtime="2025-01-01",
    distance_deg=(30, 90),
    depth_km=(0, 70),
    trace_filter=waveform.TraceFilter(min_duration_seconds=90 * 60),
    mode="symlink",
    max_workers=8,
)

second = event.select_event_waveforms(
    src="data/events",
    output_dir="data/events_selected_fft",
    pattern="*.BHZ.*.sac",
    starttime="2024-01-01",
    endtime="2025-01-01",
    distance_km=(3000, 10000),
    depth_km=(0, 700),
    mode="symlink",
    max_workers=8,
)
```

```text
data/
├── net1/events_deconvolved/        # original real waveforms
├── net2/events_deconvolved/        # original real waveforms
├── events/                         # consolidated file-level links
├── events_selected_tpwt/           # links directly to original waveforms
└── events_selected_fft/            # links directly to original waveforms
```

Both selected directories link directly to the final original waveform files;
they do not link through `data/events`. The two datasets are independent and
can use different selection criteria without interfering with one another.
Only `data/events` depends on its links: deleting it leaves the selected
symlink datasets intact while the originals remain.

## Compatibility and update notes

- The default output mode changed from always copying to `mode="symlink"`.
  Existing calls that rely on independent files must pass `mode="copy"`.
  The former `overwrite=True` alias was removed; use
  `on_conflict="overwrite"`.
- File-level symlink inputs are now supported instead of rejected. Logical
  input names and event directories determine matching and output paths;
  multiple visible links to one real file remain distinct candidate paths.
- Conflicts now use `on_conflict="error" | "skip" | "overwrite"`. The default
  error policy raises before writes for both existing targets and multiple
  selected sources mapping to one destination. `overwrite` resolves such
  sources by last input order and `skip` by first input order.
- The summary now inherits the shared `BatchSummary` fields. JSON reports and
  text logs are written by default below `<output>/logs`; use
  `save_report=False` and/or `save_log=False` to disable them. The optional
  `errors_csv` remains available and contains every failure.
- `max_workers=None` is the new default and means
  `min(5, cpu_count or 1)`; `max_workers=1` is serial. Scientific filter
  parameters, their precedence, and the existing rejection counters are
  unchanged.

[See the interface reference →](../api/event.md#select-existing-event-waveforms)

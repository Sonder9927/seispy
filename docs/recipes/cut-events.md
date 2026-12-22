---
title: Cut event windows
description: Extract event-centered windows from continuous SAC or MiniSEED archives.
---

# Cut event windows

<a id="interface"></a>

`event.cut_event_waveforms(source_dir, event_csv, output_dir=..., ...)`

**Output:** `output_dir/YYYYmmddHHMMSS/` directories containing losslessly merged SAC
windows. Gaps and conflicting overlaps remain as explicitly named segments.

### Inputs

- Any directory tree containing SAC or MiniSEED files; directory names and layout are ignored
- An event CSV with time, longitude, latitude, depth, and magnitude
- Optionally, a station metadata CSV

## Example

```python
from seispy import event

summary = event.cut_event_waveforms(
    "data/continuous",
    "data/catalog/events.csv",
    output_dir="data/events",
    station_csv="data/metadata/stations.csv",
    time_window=10_800,
    max_workers=16,
    cache_max_bytes=256 * 1024**2,  # waveform cache budget per worker
)

print(f"Tasks: {summary.total}")
print(f"Outputs: {summary.outputs_written}")
print(f"No data: {summary.no_data}")
```

## Cut directly from a MiniSEED archive

MiniSEED output from `waveform.archive_waveforms` can be used directly without
converting the continuous archive to SAC:

```python
from seispy import event, waveform

if __name__ == "__main__":
    waveform.archive_waveforms(
        "data/raw", "data/archive", output_format="mseed",
    )
    summary = event.cut_event_waveforms(
        "data/archive", "data/catalog/events.csv",
        pattern="*.mseed",
        output_dir="data/events",
        station_csv="data/metadata/stations.csv",
        time_window=10_800,
    )
```

The filename pattern still defaults to `"*.sac"` for existing callers. Set
`pattern="*.mseed"` for MiniSEED input. Output is always SAC. Multi-trace files
are indexed by individual trace, including separate channels, stations, and
segments; cross-day traces are selected only once per window. File reads are
shared through the per-worker cache when the file fits its budget. Gaps and
conflicting overlaps remain segmented, just as with SAC input.

MiniSEED has no SAC headers. The cutter creates event and time headers, and
uses the optional station CSV for `latitude`, `longitude`, `elevation`, and
`depth`. Without station coordinates these fields and derived geometry remain
undefined. Supply the station CSV even if StationXML was used to validate the
archive: MiniSEED does not retain those coordinates or SAC picks. Existing SAC
input continues to preserve its station metadata and absolute pick times.

## Window selection

`time_window` is measured from the integer UTC second containing the event
origin (floor, not rounding): an origin at `12:34:56.789` produces a window
from `12:34:56.000` to `12:34:56.000 + time_window`. No interpolation is
performed; sample selection still follows the input waveform grid.
SeisPy reads each waveform file's headers once to build a `(network, station, UTC day)` overlap index. Stations
are processed concurrently, while each worker handles one station's events in
chronological order and reuses a bounded waveform cache. Selection is based on
actual header identity and time coverage rather than paths or filename dates.

`output_dir` defaults to a sibling named `<source_dir.name>_events`. It cannot be
inside `source_dir`, so a later run never indexes its own products. Blank
location codes remain blank and are represented as `--` only in filenames.

If `station_csv` is supplied, it must identify rows by `network,station` when
the source contains multiple networks. With exactly one network, the `network`
column may be omitted. Station coordinates are only replaced when the CSV
actually supplies them.

Reports and logs are enabled by default, track every event-station task, and
flush progress periodically. See [Batch reports and logs](batch-reports.md).

## Time headers and sample boundaries

Each cut keeps the nearest samples to the requested start and end, including
both endpoints. The index includes a half-sample margin, so a nearest sample
is not lost at a file or UTC-day boundary. A complete 3-hour window at 1 Hz
therefore has 10,801 samples. No samples are interpolated or padded.

SAC reference time is the integer-second cut start. `o` stores
the original event's fractional-second offset, while `b` and `e` locate the first
and last samples relative to that reference. Existing `a`, `f`, and `t0`–`t9`
markers are shifted to preserve their absolute times. All segments of an event
share the same reference. Event directories use the UTC event origin formatted
as `%Y%m%d%H%M%S`. Catalogs containing multiple events in the same UTC second
are rejected before writing because their output paths would collide.
Distance and azimuth headers are recalculated for the new event when both event
and station coordinates are available; stale geometry is removed otherwise.

## Output filenames

Every Python output filename includes the event time through UTC integer
seconds, even when the waveform is split into segments:

```text
output_dir/20240102000000/NZ.ABAZ.11.HHZ.20240102000000.sac
output_dir/20240102000000/NZ.ABAZ.11.HHZ.20240102000000.s01.sac
output_dir/20240102000000/NZ.ABAZ.11.HHZ.20240102000000.s02.sac
```

The timestamp is the event time, not the individual segment start. Segment
start times are stored in the SAC headers. Empty location codes use `--`.
Files are placed directly in the event directory, without network or station
subdirectories. Fractional origin times remain in SAC `o`. Existing files are
not renamed automatically.

## Discontinuous data: Python versus external tools

Integer-second alignment specifies the requested window, not gap filling.
Exact integer-second output starts require an input sample grid that contains
that time; otherwise the nearest available sample is retained without
interpolation.

| Input within the requested window | Python cutter | Tested external cutter |
| --- | --- | --- |
| Complete, contiguous records | One merged SAC file | One SAC file; samples match on aligned integer-Hz grids with integer-second windows |
| An internal gap | Separate SAC files for available segments; no zero filling | One SAC file with missing samples filled with zero |
| Partial coverage at window edges | Available data only; coverage is reported as partial | Behavior depends on the supplied tool; equality is not guaranteed |
| Conflicting overlapping records | Separate segments preserving conflicting samples | Behavior depends on the supplied tool; equality is not guaranteed |

For example, if a `00:00:00`–`00:10:00` window contains data only for
`00:00:00`–`00:04:00` and `00:06:00`–`00:10:00`, Python writes two SAC files
with `.s01` and `.s02` suffixes. Both filenames use the same event timestamp;
their different SAC `b` headers identify their actual starts. The external
cutter fills the missing interval with zeros in one file. These results are
intentionally different and must not be treated as equivalent complete data.

## Coverage, progress, and memory

`summary.partial_channels`, `gapped_channels`, and `overlapping_channels` count
event/channel windows with incomplete coverage, internal gaps, and unresolved
overlapping segments. `coverage_samples` contains up to `max_error_samples`
examples of partial or segmented windows. It describes available input coverage,
not a guarantee that every output was successfully written; check `failed` and
`outputs_written` as well. `existing_outputs` counts files preserved on reruns.

Coverage is the union of covered sample intervals on the requested nearest-sample
grid, with overlapping samples counted once. `covered_seconds` and
`requested_seconds` count one sampling interval per sample, including the end
sample; for example, a complete 1 Hz, 5-second window has 6 seconds of sample
support. Partial coverage and unresolved overlaps set `summary.has_issues` even
when writing the available segments succeeds. Missing channels with no indexed
data cannot be inferred from this statistic.

Workers report after at most 16 events or after an event completes and at least
one second has elapsed. A single long-running event is reported when it completes.
The waveform cache remains available across these progress updates.

Each worker retains at most 8 source files and `cache_max_bytes` of sample arrays
(256 MiB by default; zero disables retention). This is not a process-memory cap:
loading a large file and holding output/merge arrays needs additional memory.
For non-overlapping source records, only the event window plus a small boundary
margin is copied. Overlapping records retain full comparisons so conflicts
outside the window do not silently change merge decisions.

## External cutter

Use `event.cut_events_binary` only when the required `mktraceiodb` and
`cutevent` executables are installed. These tools must be supplied separately
by the user: their source code and executables are not included in this
repository or distributed with SeisPy. The optional tests call locally provided
executables through `SEISPY_CUT_BIN_DIR`; they do not contain or build the tools.

`write_event_catalog` retains microsecond precision in its time-only catalog.
Binary and ObsPy outputs use different gap/overlap policies: the 20160209 C
cutter fills missing samples with zero, whereas ObsPy preserves segments.
Both public cutters floor the cut start to the event's integer UTC second.
The binary wrapper creates a temporary integer-second catalog and restores
the precise origin in output SAC `o` headers; the input catalog is unchanged.
For continuous data on an integer-second sample grid, integer-Hz rates and
integer-second windows, the two methods select identical samples, including
the last sample. Arbitrary fractional window lengths or off-grid source times
can still expose the C cutter's one-microsecond endpoint subtraction.
Both wrappers reject catalogs with more than one event in the same integer
second to avoid output path collisions.
For opt-in compiled-cutter regression tests, set `SEISPY_CUT_BIN_DIR` to the
directory containing both executables and run
`pytest tests/test_event_binary_equivalence.py`.

[ObsPy cutting API →](../api/event.md#cut-events-with-obspy)

## Filter short event segments

Pass `trace_filter=waveform.TraceFilter(min_duration_seconds=90 * 60)` to
`event.cut_event_waveforms` to exclude segments shorter than 90 minutes before
writing them. Import `waveform` from `seispy`. Filtering runs after lossless
merging and window trimming, so it measures actual cut data rather than the
requested window or the combined duration of disjoint segments. Duration uses
`npts / sampling_rate`, consistent with other `TraceFilter` interfaces.

The default `trace_filter=None` preserves the existing output selection.
`summary.traces_filtered` counts rejected segments and `summary.skipped` counts
fully filtered event/station tasks. Intentional filtering does not count as a
failure or create an empty event directory; remaining partial or gapped output
still appears in coverage diagnostics.


On reruns, the cutter rebuilds each expected cut and compares the complete SAC
serialization (headers and samples) with the existing file. Matching files are
preserved without an error. Tasks with all outputs already matching count in
`skipped` and `existing_skipped`; tasks that successfully fill missing outputs
count in `succeeded`. Corrupt or differing existing files are preserved and
reported as `output_conflict`, making the task fail. `existing_outputs` counts
all existing destinations encountered, including conflicts. This validation still
reads and cuts source waveforms; it does not bypass input processing. Comparison
is byte-for-byte, so externally rewritten SAC files can be reported as conflicts.

To request three hours but retain continuous segments with at least two hours of
samples, use the shared trace-filter policy:

```python
from seispy import event, waveform

summary = event.cut_event_waveforms(
    source_dir, event_csv, output_dir=output_dir,
    time_window=3 * 3600,
    trace_filter=waveform.TraceFilter(
        min_duration_seconds=2 * 3600,
        min_samples=0,
        reject_unusable_samples=False,
    ),
)
```

`trace_filter=None` preserves available partial segments without a minimum duration.
The minimum applies to each continuous segment after cutting, measured as
`npts / sampling_rate`; equality is accepted and disjoint segments are not added
together. Shorter segments count in `traces_filtered`; a task with only filtered
segments is `skipped`, not `failed`. The former `min_time_window` argument has
been removed; use `trace_filter` instead. The explicit options above apply only
a duration threshold; other `TraceFilter` defaults also reject unusable samples
and impose a minimum sample count.

Accepted partial windows still count as successful tasks when there are no
processing errors. A run with partial coverage emits one WARN summary and records
`partial_channels` plus bounded `coverage_samples`, without adding ERROR samples.
For example, a two-hour accepted segment from a requested three-hour window is
successful but has partial coverage. `has_issues=True` (and `ok=False`) also covers
warnings, not just processing failures. Automatic issue-only reports are retained
for these runs.

Routine missing coverage is counted in `no_data` and `skipped`, not `failed`.
Each run with missing coverage emits one WARN summary; individual no-data tasks
are omitted from `issue_samples` and do not consume `max_error_samples` or trigger
error-sample truncation warnings. The completion message shows the no-data count
within the skipped total. `total = succeeded + failed + skipped` remains valid.
Read/write failures and output conflicts remain failures with ERROR samples.
`has_issues` includes missing coverage as a warning, so `save_report=None` retains
a report for a run with no data even when it has no processing failures.


Reports include `src_path` and `output_path` as resolved absolute directories.
These fields identify the continuous waveform source and the event-output root,
respectively, and are retained in running, interrupted, and completed reports.
The returned summary exposes the same fields as `Path` objects.

## Combine event directories from several networks

When each network has its own preprocessed event tree, merge the trees by
relative path before analysis. The generic
[Consolidate directories](consolidate-directories.md) utility keeps event
directories and filenames unchanged and does not inspect SAC headers or run
event processing:

```python
from seispy import archive

summary = archive.consolidate_directories(
    [
        "data/net1/events_deconvolved",
        "data/net2/events_corrected",
        "data/net3/events",
    ],
    "data/events",
    pattern="*.sac",
)
```

The typical order is event waveform extraction, instrument response removal,
directory consolidation, then waveform analysis or tomography. The
consolidation step is a filesystem operation rather than an event-waveform
algorithm; use `mode="copy"` when later processing will edit the merged
files in place. After consolidation, use
[Select event waveforms](select-events.md) to filter that dataset by event
time, distance, depth, or trace quality and to materialize links or copies.

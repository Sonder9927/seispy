# Event interface

Prepare event catalogs and cut event windows from continuous waveform data.

`select_event_waveforms` filters an existing single-trace SAC event dataset
without rewriting samples. It supports ordinary files and file-level symbolic
links and materializes selected files as direct symlinks (`mode="symlink"`,
the default) or independent copies (`mode="copy"`). Every selected destination
is checked against the complete current selection before writing, and existing
outputs can be reused idempotently. See
[Select existing event waveforms](../recipes/select-events.md).

`trim_event_waveforms` reads ordinary files and file-level symlinks with the
same event-relative trimming behavior and always writes independent actual SAC
files. See the
[storage-efficient waveform workflow](../recipes/storage-efficient-workflow.md)
for the recommended combination with consolidation, selection, and decimation.

Both cutters request windows beginning at the event origin floored to an
integer UTC second, ending at that start plus `time_window`. The precise origin
is retained in SAC `o`; samples are selected on the original grid without
interpolation. Python preserves gaps as separate files rather than padding
missing data with zero. See [time alignment, filenames, and discontinuous-data
behavior](../recipes/cut-events.md) before comparing backends.

The Python cutter accepts SAC or MiniSEED input and always writes SAC. Use
`pattern="*.mseed"` to cut directly from `waveform.archive_waveforms` MiniSEED
output; the default remains `"*.sac"`. Station coordinates for MiniSEED input
can be supplied through `station_csv`.

External cutting tools are supplied separately; their source and binaries are
not distributed with SeisPy.

## Functions

### Select existing event waveforms

::: seispy.event.selection.select_event_waveforms

### Trim existing event windows

::: seispy.event.trimming.trim_event_waveforms

### Filter event catalogs

::: seispy.event.catalog.filter_events

### Write an external-tool catalog

::: seispy.event.catalog.write_event_catalog

### Cut events with ObsPy

::: seispy.event.cutting.cut_event_waveforms

### Cut events with external tools

::: seispy.event.external.cut_events_binary

## Result models

Applications normally do not instantiate these immutable summaries directly.

### Event selection summary

::: seispy.event.selection.EventSelectionSummary

### Event selection issue

::: seispy.event.selection.EventSelectionIssue

### Event trim summary

::: seispy.event.trimming.EventTrimSummary

### Event trim issue

::: seispy.event.trimming.EventTrimIssue

### Event cutting summary

::: seispy.event.cutting.CutEventSummary

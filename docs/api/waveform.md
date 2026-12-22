# Waveform interface

Convert, organize, merge, and annotate waveform files.

For the recommended low-storage event workflow, process a selected link dataset
with [decimate_waveforms](decimate.md) and
[trim_event_waveforms](event.md#trim-existing-event-windows). See
[Storage-efficient waveform processing](../recipes/storage-efficient-workflow.md).

## Functions

### Archive waveform files

::: seispy.waveform.archiving.archive_waveforms

### Convert MiniSEED to SAC

::: seispy.waveform.conversion.convert_mseed_to_sac

### Measure waveform coverage

::: seispy.waveform.coverage.waveform_coverage

The scan, summary, and plot functions are also available separately for custom
workflows.

::: seispy.waveform.coverage.scan_waveform_coverage

::: seispy.waveform.coverage.summarize_waveform_coverage

::: seispy.waveform.coverage.plot_waveform_coverage

### Merge daily waveforms

::: seispy.waveform.merge.merge_waveforms_by_day

### Filter waveform traces

::: seispy.waveform.filtering.filter_waveforms

### Trace quality policy

::: seispy.waveform.integrity.TraceFilter

### Format SAC headers

::: seispy.waveform.headers.format_sac_headers

### Correct clock drift

::: seispy.waveform.clock.correct_clock_drift

### Correct component orientation

::: seispy.waveform.orientation.correct_orientation

## Result models

These immutable summaries are returned by the corresponding batch functions.
Applications normally do not instantiate them directly.

### Waveform archive summary

::: seispy.waveform.archiving.WaveformArchiveSummary

### MiniSEED conversion summary

::: seispy.waveform.conversion.WaveformConversionSummary

### Waveform filter summary

::: seispy.waveform.filtering.WaveformFilterSummary

### Waveform coverage report

::: seispy.waveform.coverage.WaveformCoverageReport

### SAC formatting summary

::: seispy.waveform.headers.SacHeaderSummary

### Waveform correction summary

::: seispy.waveform._correction.CorrectionSummary

::: seispy.waveform._correction.CorrectionIssue

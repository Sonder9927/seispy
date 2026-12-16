# Download interface

Use these functions to acquire metadata, catalogs, and waveform data from FDSN
services.

## Functions

### Download station metadata

::: seispy.download.stations.download_inventory

### Download earthquake events

For a filtered CSV, omit `output_csv` when downloading and pass the returned
data frame to [`filter_earthquake_events`](#filter-earthquake-events).
See the [catalog example](../recipes/download-events.md).

::: seispy.download.catalog.download_earthquake_events

### Filter earthquake events

::: seispy.download.catalog.filter_earthquake_events

### Download waveforms

::: seispy.download.waveforms.download_waveforms

### Mass-download waveforms (experimental)

This interface delegates provider discovery, availability selection, and bulk
requests to ObsPy's `MassDownloader`. It writes one MiniSEED file per channel
and requested time chunk.

::: seispy.download.bulk.mass_download_waveforms

## Result models

Result models are returned by batch functions. Applications normally inspect
their fields or serialize them; they do not need to instantiate them directly.

### Waveform download summary

::: seispy.download.waveforms.WaveformDownloadSummary

### Mass-download result

::: seispy.download.bulk.BulkDownloadSummary

---
title: SeisPy
description: Find a task, copy an example, and process seismic data.
---

# SeisPy

Seismic data processing with ObsPy. Choose your input below to jump straight
to a working example; change the paths and selectors to match your data.

[Install and run your first workflow](quickstart.md){ .md-button .md-button--primary }

For multi-network event waveform datasets, the recommended default is the
[storage-efficient waveform processing workflow](recipes/storage-efficient-workflow.md):
organize and select with file-level symbolic links, then let decimation and
trimming write independent actual waveforms without duplicating source data.

## Find an example

| Input | Task | Copy an example |
| --- | --- | --- |
| Time and region selectors | Earthquake catalog | [Download events](recipes/download-events.md#example) |
| Network and time selectors | StationXML | [Download station metadata](recipes/download-inventory.md#example) |
| StationXML or a known station list | trusted MiniSEED or SAC | [Download and validate known-station waveforms](recipes/download-waveforms.md#download-raw-responses) |
| A geographic region | discovered stations and MiniSEED | [Discover regional waveforms](recipes/mass-download-waveforms.md#recommended-example) |
| Scattered SAC files | a canonical archive | [Organize SAC files](recipes/archive-sac.md#example) |
| Several source directories | one merged relative-path tree | [Consolidate directories](recipes/consolidate-directories.md#example) |
| Multiple network event trees | linked selection and decimated/trimmed actual results | [Storage-efficient waveform workflow](recipes/storage-efficient-workflow.md#recommended-workflow) |
| A waveform tree with short fragments | only usable traces | [Filter waveform traces](recipes/filter-waveforms.md#example) |
| A waveform archive | a coverage table and figure | [Measure network coverage](recipes/waveform-coverage.md#example) |
| MiniSEED | SAC | [Convert MiniSEED to SAC](recipes/convert-miniseed.md#example) |
| Multiple SAC segments per day | one file per channel-day | [Merge continuous SAC files](recipes/merge-sac.md#example) |
| Raw-count waveforms plus StationXML | physical units | [Remove instrument response](recipes/remove-response.md#example) |
| High-rate waveforms | a lower sampling rate | [Decimate waveforms](recipes/decimate.md#scipy-example) |
| Continuous SAC or MiniSEED plus an event CSV | event windows | [Cut event windows](recipes/cut-events.md#example) |
| Existing event SAC files | filtered links or copies by event, distance, depth, and quality | [Select event waveforms](recipes/select-events.md#example) |
| Event SAC plus metadata tables | populated SAC headers | [Format event SAC headers](recipes/format-headers.md#example) |
| SAC plus StationXML clock model | shifted timestamps | [Correct station clock drift](recipes/correct-clock-drift.md#example) |
| Three-component SAC plus StationXML directions | corrected Z/N/E | [Correct sensor orientation](recipes/correct-orientation.md#example) |
| Inversion source datasets | grid inputs and collected results | [Run the MCMC workflow](recipes/mcmc.md#generate-grid-inputs) |

## Complete workflows

Choose the input you have and the product you need:

| Input | Product | Complete example |
| --- | --- | --- |
| Public GeoNet data | Continuous 5 Hz displacement | [GeoNet continuous data](recipes/geonet-one-day-workflow.md) |
| Prepared 50 Hz OBS SAC | Source archive and corrected daily 5 Hz Z/N/E | [OBS continuous data](recipes/obs-processing.md) |
| Continuous 100 Hz MiniSEED archive | Three-hour events, calibrated and decimated to 1 Hz | [Teleseismic events from MiniSEED](recipes/teleseismic-processing.md) |
| 50 Hz OBS source archive | Three-hour events with response, clock and axis corrections at 1 Hz | [OBS teleseismic events](recipes/obs-teleseismic.md) |

The OBS continuous workflow creates a reusable source archive. Branch from
that archive for event processing; no need to repeat archiving or complete the
daily calibration stages first.

## Reference

[All API parameters](api/index.md) · [Archive paths](design/archive-layout.md) ·
[Reports and logs](recipes/batch-reports.md)

---
title: Project structure
description: Package responsibilities, dependency direction, and public seams.
---

# Project structure

SeisPy is organized by workflow domain. Applications normally enter through
`seispy.<domain>` and do not need to know where an implementation file lives.

```text
seispy/
├── archive.py     # waveform identity, naming, archive invariants, directory consolidation
├── _file_operations.py # shared symlink, copy, safety, conflict primitives
├── workflow.py    # safe outputs, reports, logs, and run lifecycle
├── download/      # remote acquisition
├── inventory/     # station metadata analysis and manipulation
├── waveform/      # coverage, conversion, layout, headers, integrity, decimation
├── deconvolution/ # instrument-response removal
├── event/         # event catalogs and waveform cutting
├── correct/       # station timing and orientation corrections
└── mcmc/          # inversion input and result workflows
```

## Dependency direction

`archive` and `workflow` are deep foundation modules and do not depend on a
workflow domain. Domain packages may use them, while higher-level workflows may
compose other domains where the scientific operation requires it. In
particular, deconvolution uses StationXML safety checks and waveform decimation.

StationXML ownership is intentionally split by action rather than caller:

- `download` acquires metadata;
- `inventory` analyzes, selects, combines, adjusts, and writes metadata;
- `deconvolution` consumes metadata while removing an instrument response.

This keeps each rule in one canonical module and prevents download and
deconvolution workflows from accumulating duplicate StationXML utilities.

## Public interfaces

The supported user interface is exported from each domain package. Preferred
workflow names describe the outcome, for example
`waveform.convert_mseed_to_sac()` and `waveform.decimate_waveforms()`.

`seispy.archive` provides the archive identity interface and the generic
`consolidate_directories` filesystem utility. Consolidation uses relative
paths only and delegates its batch-report lifecycle to `seispy.workflow`; it
has no waveform or event knowledge. `seispy.workflow` provides the observable
batch-run interface used consistently by downloads and file-processing
workflows. No compatibility packages or duplicate operation names are
maintained in the 0.1 series.

`archive.consolidate_directories` and `event.select_event_waveforms` share the
private `seispy._file_operations` primitives for symlink source scanning,
destination safety, conflict-aware existing-file checks, atomic symlink/copy
materialization, bounded thread dispatch, and bounded issue sampling.
`waveform.decimate_waveforms` and `event.trim_event_waveforms` share the same
input classification and destination-identity safety helpers while retaining
their own scientific algorithms and parallel strategies. The shared layer
contains no event or waveform semantics.

## Storage-efficient waveform workflow

SeisPy treats data organization and scientific computation as separate
responsibilities:

- Organization: `consolidate_directories` and `select_event_waveforms` never
  change waveform content. Their default `mode="symlink"` uses one file-level
  link per file; `mode="copy"` remains an explicit independent-copy option.
- Computation: `decimate_waveforms` and `trim_event_waveforms` accept ordinary
  files and file-level links transparently, read the real waveform content,
  and always write independent actual waveform files. They have no symlink
  output mode.
- Logical input paths drive filename matching, event directory ownership, and
  relative output paths. Resolved physical paths are used only for reading
  content, direct link targets, and safety checks. A link target may legally
  live outside the input root.
- Input and output trees are resolved and checked for overlap. Existing output
  symlink ancestors that could escape the output root, structural file/directory
  conflicts, and destinations sharing the actual source file identity are
  rejected rather than written through.
- File links are distinct from independent data. The recommended multi-network
  workflow is documented in [Storage-efficient waveform processing](../recipes/storage-efficient-workflow.md);
  copy mode remains recommended for in-place editing, independent delivery,
  cross-machine transfer, or archival.
- There is no new public pipeline function and no mandatory call dependency.
  Applications compose the four public functions explicitly in the scientific
  order they need.
